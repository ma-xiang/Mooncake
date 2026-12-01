/**
 * Copyright (c) 2026 Alibaba Cloud Computing
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// ST case of a full etcd outage of a submaster cluster. With etcd frozen the
// primaries keep serving the last known view, writes are admitted for the
// static write budget only and are fenced once the lease can no longer be
// proven; the cluster recovers by itself when etcd is back.
//
// The outage is a SIGSTOP of the etcd process, the StopWorker of yuanrong.

#include <chrono>
#include <optional>
#include <set>
#include <sstream>
#include <string>

#include <glog/logging.h>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "etcd_helper.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_types.h"
#include "submaster/submaster_test_base.h"

namespace mooncake {
namespace st {
namespace {

class SubmasterEtcdOutageTest : public SubmasterTestBase {
   protected:
    // The write budget alone is 60 s.
    int GetTestCaseTimeoutSecs() const override { return 480; }
};

class SubmasterEtcdQuotaTest : public SubmasterEtcdOutageTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.etcdQuotaBytes = kQuota;
        opts.masterFlags["submaster_etcd_backend_quota_bytes"] =
            std::to_string(kQuota);
    }
    static constexpr uint64_t kQuota = 32ULL * 1024 * 1024;
};

}  // namespace

// TC-D10. Fill only the etcd instance owned by this fixture, remove the
// filler keys, then compact, defragment and clear the real NOSPACE alarm.
TEST_F(SubmasterEtcdQuotaTest, NoSpaceAlarmClearsAndDurableWritesResume) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("before-quota-alarm");
    const auto partition = PartitionOf(key);
    const auto before = LoadPartition(partition);
    ASSERT_TRUE(before);
    ASSERT_EQ(Put(key, "durable-before-quota"), ErrorCode::OK);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    const auto prefix = DurableBatchId(partition);
    ASSERT_TRUE(prefix);

    const auto filler_prefix = "/st/filler/" + cluster().ns() + "/";
    const std::string filler(1024 * 1024, 'q');
    bool alarm = false;
    for (size_t i = 0; i < 64; ++i) {
        const auto name = filler_prefix + std::to_string(i);
        const auto result = EtcdHelper::Put(name.data(), name.size(),
                                            filler.data(), filler.size());
        if (result != ErrorCode::OK && EtcdHelper::HasNoSpaceAlarm(500).value_or(false)) {
            alarm = true;
            break;
        }
        ASSERT_EQ(result, ErrorCode::OK) << name;
    }
    ASSERT_TRUE(alarm) << "backend quota did not raise NOSPACE";
    EXPECT_EQ(Get(key), "durable-before-quota");
    EXPECT_EQ(DurableBatchId(partition), prefix);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
                if (cluster().MasterLogContains(i, "event=cvm_etcd_no_space")) return true;
            }
            return false;
        }, 40000));

    auto end = filler_prefix;
    ++end.back();  // Lexicographic end of the filler prefix.
    ST_ASSERT_OK(EtcdHelper::DeleteRange(filler_prefix.data(), filler_prefix.size(),
                                        end.data(), end.size()));
    std::string raw;
    EtcdRevisionId mod = 0, revision = 0;
    ST_ASSERT_OK(EtcdHelper::GetRevisioned(cvm::RouteTableKey(cluster().ns()),
                                          false, raw, mod, revision));
    const auto endpoints = cluster().EtcdEndpoints();
    const auto port = static_cast<uint16_t>(
        std::stoul(endpoints.substr(endpoints.rfind(':') + 1)));
    const auto compact = HttpPost(port, "/v3/kv/compaction",
        "{\"revision\":\"" + std::to_string(revision) + "\",\"physical\":true}");
    ASSERT_EQ(compact.status, 200) << compact.body;
    const auto defrag = HttpPost(port, "/v3/maintenance/defragment", "{}", 15000);
    ASSERT_EQ(defrag.status, 200) << defrag.body;
    const auto alarms = HttpPost(port, "/v3/maintenance/alarm", "{}");
    ASSERT_EQ(alarms.status, 200) << alarms.body;
    Json::Value response;
    Json::CharReaderBuilder reader;
    std::istringstream body(alarms.body);
    std::string error;
    ASSERT_TRUE(Json::parseFromStream(reader, body, &response, &error)) << error;
    ASSERT_TRUE(response["alarms"].isArray());
    ASSERT_FALSE(response["alarms"].empty());
    for (const auto& item : response["alarms"]) {
        ASSERT_EQ(item["alarm"].asString(), "NOSPACE");
        const auto member_id = item["memberID"].asString();
        ASSERT_FALSE(member_id.empty()) << alarms.body;
        const auto disarm = HttpPost(port, "/v3/maintenance/alarm",
            "{\"action\":\"DEACTIVATE\",\"alarm\":\"NOSPACE\",\"memberID\":\"" +
                member_id + "\"}");
        ASSERT_EQ(disarm.status, 200) << disarm.body;
    }
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return EtcdHelper::HasNoSpaceAlarm(500) == false; }, 15000))
        << HttpPost(port, "/v3/maintenance/alarm", "{}").body;
    const auto fresh = NewKeyOnPartition(partition);
    ASSERT_FALSE(fresh.empty());
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return Put(fresh, "durable-after-quota") == ErrorCode::OK; },
        kDefaultWaitMs));
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(partition) > prefix; }, kDefaultWaitMs));
    EXPECT_EQ(Get(fresh), "durable-after-quota");
    const auto after = LoadPartition(partition);
    ASSERT_TRUE(after);
    EXPECT_EQ(after->primary_id, before->primary_id);
    EXPECT_EQ(after->epoch, before->epoch);
}

TEST_F(SubmasterEtcdOutageTest, WritesAreFencedAfterTheStaticBudgetAndRecover) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const std::string key = NewKey("outage");
    ASSERT_EQ(Put(key, "before"), ErrorCode::OK);
    const uint32_t partition_id = PartitionOf(key);
    const int owner = PrimaryIndexOf(partition_id);
    ASSERT_GE(owner, 0);
    const auto before = LoadPartition(partition_id);
    ASSERT_TRUE(before.has_value());
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(partition_id).value_or(0) > 0; },
        kDefaultWaitMs));
    const auto baseline = DurableBatchId(partition_id);
    ASSERT_TRUE(baseline);
    const auto during_key = NewKeyOnPartition(partition_id);
    const auto after_budget_key = NewKeyOnPartition(partition_id);
    const auto recovered_key = NewKeyOnPartition(partition_id);
    ASSERT_FALSE(during_key.empty());
    ASSERT_FALSE(after_budget_key.empty());
    ASSERT_FALSE(recovered_key.empty());

    const auto outage_started = std::chrono::steady_clock::now();
    cluster().StopEtcd();

    // Confirm a write is accepted while the majority's outage proof is valid.
    // Initial attempts can race with detection.
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return cluster().MasterLogContains(owner,
                                               "static_writes_allowed=1") &&
                   Put(during_key, "during-outage") == ErrorCode::OK;
        },
        30000, 500))
        << cluster().MasterLog(owner);
    EXPECT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return std::chrono::steady_clock::now() - outage_started >=
                       std::chrono::seconds(60) &&
                   Put(after_budget_key, "after-budget") ==
                       ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        },
        100000, 500))
        << cluster().MasterLog(owner);
    EXPECT_TRUE(cluster().MasterLogContains(
        owner, "write rejected: submaster self-fenced"))
        << cluster().MasterLog(owner);

    // Reads keep being served from the cached view.
    EXPECT_EQ(Get(key), std::optional<std::string>("before"));
    EXPECT_EQ(Get(during_key), std::optional<std::string>("during-outage"));

    // etcd is back: the lease is renewed and writes are admitted again.
    cluster().ContEtcd();
    ASSERT_TRUE(cluster().WaitEtcdAlive(30)) << cluster().LastFailure();
    const bool recovered = cluster().WaitForExpectedResult(
        [&] { return Put(recovered_key, "recovered") == ErrorCode::OK; },
        120000);
    EXPECT_TRUE(recovered) << "writes did not recover after etcd came back";
    EXPECT_TRUE(WaitGetEquals(recovered_key, "recovered"));

    const auto source = PartitionOpLogSourceId(partition_id);
    std::set<std::string> published;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            published.clear();
            const auto durable = DurableBatchId(partition_id).value_or(0);
            for (uint64_t id = *baseline + 1; id <= durable; ++id) {
                OpLogBatchRecord batch;
                if (!DecodeOpLogBatchRecord(EtcdGet(BuildBatchRecordKey(
                        cluster().ns(), id, source)), &batch)) return false;
                for (const auto& entry : batch.entries) {
                    if (entry.op_type == OpType::PUT_END) {
                        published.insert(entry.object_key);
                    }
                }
            }
            return published.contains(during_key) && published.contains(recovered_key);
        }, kDefaultWaitMs)) << DescribePartition(partition_id);
    EXPECT_FALSE(published.contains(after_budget_key));
    EXPECT_EQ(Exists(after_budget_key), ErrorCode::OBJECT_NOT_FOUND);

    // Nobody moved the partition while the controller was blind.
    const auto after = LoadPartition(partition_id);
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->primary_id, before->primary_id);
    EXPECT_EQ(after->epoch, before->epoch);
    EXPECT_EQ(after->state, static_cast<int32_t>(cvm::PartitionState::kStable));
}

}  // namespace st
}  // namespace mooncake
