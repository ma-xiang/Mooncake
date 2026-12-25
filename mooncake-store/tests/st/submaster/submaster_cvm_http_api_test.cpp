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

// ST cases of the CVM HTTP API surface that the other submaster suites do
// not reach: GET /health and GET /segment_view against the etcd view, the
// rebalance request sequence, the request validation of /reshard,
// /reshard/batch and /partition/:pid/pin, and the dry-run body of a planned
// move. Only the last case changes the cluster; the others are read-only or
// leave the rebalance control record untouched.

#include <algorithm>
#include <cstdint>
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include <glog/logging.h>
#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "submaster/submaster_test_base.h"

namespace mooncake {
namespace st {
namespace {

class SubmasterCvmHttpApiTest : public SubmasterTestBase {};

bool ParseJson(const std::string& body, Json::Value& root) {
    Json::CharReaderBuilder reader;
    std::string errors;
    std::istringstream stream(body);
    return Json::parseFromStream(reader, stream, &root, &errors);
}

}  // namespace

// Every submaster answers /health and serves a /segment_view that mirrors the
// segment descriptors and the per-master mount records in etcd.
TEST_F(SubmasterCvmHttpApiTest, HealthAndSegmentViewMatchTheEtcdView) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const std::string ns = cluster().ns();
    std::vector<cvm::SegmentDescriptor> descriptors;
    std::vector<std::pair<std::string, cvm::MountEntry>> mounts;
    // The client mounts its segment on every submaster and retries a mount
    // that failed once on the next heartbeat, so wait for the full view.
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            descriptors.clear();
            mounts.clear();
            ViewVersionId version = 0;
            return cvm::EtcdViewStore::LoadAllSegmentDescriptors(
                       ns, descriptors, version) == ErrorCode::OK &&
                   cvm::EtcdViewStore::LoadAllMountEntries(ns, mounts,
                                                           version) ==
                       ErrorCode::OK &&
                   !descriptors.empty() &&
                   mounts.size() ==
                       descriptors.size() * cluster().MasterCount();
        },
        kDefaultWaitMs))
        << "no complete segment view in etcd: " << clientError();

    std::set<std::string> expected_ids;
    for (const auto& descriptor : descriptors) {
        expected_ids.insert(descriptor.segment_id);
    }
    for (const auto& mount : mounts) {
        expected_ids.insert(mount.second.segment_id);
    }

    for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
        SCOPED_TRACE(i);
        const auto health = cluster().CvmGet(i, "/health");
        EXPECT_EQ(health.status, 200) << health.error;
        EXPECT_EQ(health.body, "OK");

        const auto view = cluster().CvmGet(i, "/segment_view");
        ASSERT_EQ(view.status, 200) << view.error << " " << view.body;
        Json::Value root;
        ASSERT_TRUE(ParseJson(view.body, root)) << view.body;
        const auto& segments = root["segments"];
        ASSERT_TRUE(segments.isArray()) << view.body;

        std::vector<std::string> ids;
        for (const auto& segment : segments) {
            const std::string id = segment["segment_id"].asString();
            ids.push_back(id);
            const auto descriptor = std::find_if(
                descriptors.begin(), descriptors.end(),
                [&](const auto& candidate) {
                    return candidate.segment_id == id;
                });
            if (descriptor != descriptors.end()) {
                EXPECT_EQ(segment["segment_name"].asString(),
                          descriptor->segment_name);
                EXPECT_EQ(segment["capacity"].asUInt64(),
                          descriptor->capacity);
                EXPECT_EQ(segment["te_endpoint"].asString(),
                          descriptor->te_endpoint);
                EXPECT_EQ(segment["protocol"].asString(),
                          descriptor->protocol);
                EXPECT_EQ(segment["host_id"].asString(), descriptor->host_id);
                EXPECT_EQ(segment["medium"].asString(), descriptor->medium);
                EXPECT_EQ(segment["io_alignment"].asUInt64(),
                          descriptor->io_alignment);
                EXPECT_EQ(segment["supports_unaligned_io"].asBool(),
                          descriptor->supports_unaligned_io);
                EXPECT_EQ(segment["failure_domain"].asString(),
                          descriptor->failure_domain);
                EXPECT_EQ(segment["vsegment_exclusive"].asBool(),
                          descriptor->vsegment_exclusive);
            }

            std::map<std::string, const cvm::MountEntry*> expected_mounts;
            for (const auto& mount : mounts) {
                if (mount.second.segment_id == id) {
                    expected_mounts[mount.first] = &mount.second;
                }
            }
            const auto& masters = segment["masters"];
            ASSERT_TRUE(masters.isArray()) << view.body;
            ASSERT_EQ(masters.size(), expected_mounts.size()) << id;
            for (const auto& master : masters) {
                const auto found =
                    expected_mounts.find(master["master_id"].asString());
                ASSERT_NE(found, expected_mounts.end()) << id;
                // A remount rewrites the timestamp; only the type is checked.
                EXPECT_TRUE(master["mounted_at_ms"].isInt64());
                EXPECT_EQ(master["partition_slot_starts"].size(),
                          found->second->partition_slot_starts.size());
            }
        }
        // Sorted, unique, and covering every descriptor and mount record.
        EXPECT_TRUE(std::is_sorted(ids.begin(), ids.end())) << view.body;
        EXPECT_EQ(std::set<std::string>(ids.begin(), ids.end()), expected_ids);
    }
}

// POST /rebalance without dry_run only asks the leader to re-evaluate: it
// bumps request_seq in the control record and changes nothing else.
TEST_F(SubmasterCvmHttpApiTest, RebalanceRequestBumpsTheControlSequence) {
    const auto before = LoadRebalanceControl();
    const uint64_t seq = before ? before->request_seq : 0;
    const bool paused = before ? before->paused : false;

    const auto resp = cluster().CvmPost(0, "/rebalance");
    ASSERT_EQ(resp.status, 200) << resp.error << " " << resp.body;
    EXPECT_EQ(resp.body, R"({"status":"OK"})");

    const auto after = LoadRebalanceControl();
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->request_seq, seq + 1);
    EXPECT_EQ(after->paused, paused);
    EXPECT_TRUE(after->manual_queue.empty());
    EXPECT_TRUE(after->pinned.empty());

    const auto second = cluster().CvmPost(0, "/rebalance");
    ASSERT_EQ(second.status, 200) << second.error << " " << second.body;
    const auto final_control = LoadRebalanceControl();
    ASSERT_TRUE(final_control.has_value());
    EXPECT_EQ(final_control->request_seq, seq + 2);
}

// Malformed placement requests are rejected before anything is queued, and a
// reshard to the current primary is accepted without touching the record.
TEST_F(SubmasterCvmHttpApiTest, PlacementRequestsRejectMalformedInput) {
    const std::string member = MasterId(0);
    const auto control_key = cvm::RebalanceControlKey(cluster().ns());
    bool had_control = false;
    const auto before = EtcdGet(control_key, &had_control);

    std::string oversized = "[";
    for (uint32_t i = 0; i < 1025; ++i) {
        if (i != 0) {
            oversized += ",";
        }
        oversized += "{\"partition_id\":" + std::to_string(i) +
                     ",\"target\":\"" + member + "\"}";
    }
    oversized += "]";

    struct Request {
        std::string path;
        std::string body;
        int status;
        const char* needle;
    };
    const Request requests[] = {
        // partition_id parsing: more than ten digits, above UINT32_MAX, a
        // sign, and the fixed partition range.
        {"/reshard?partition_id=12345678901&target=" + member, "", 400,
         "invalid or missing partition_id"},
        {"/reshard?partition_id=4294967296&target=" + member, "", 400,
         "invalid or missing partition_id"},
        {"/reshard?partition_id=-1&target=" + member, "", 400,
         "invalid or missing partition_id"},
        {"/reshard?partition_id=1024&target=" + member, "", 400,
         "invalid or missing partition_id"},
        // QueueMigrations: the partition range and an empty target.
        {"/partition/1024/pin?target=" + member, "", 400, "INVALID_PARAMS"},
        {"/partition/0/pin", "", 400, "INVALID_PARAMS"},
        // /reshard/batch body validation.
        {"/reshard/batch", "", 400, "INVALID_PARAMS"},
        {"/reshard/batch", "{}", 400, "INVALID_PARAMS"},
        {"/reshard/batch", "[]", 400, "INVALID_PARAMS"},
        {"/reshard/batch", "[1,2]", 400, "INVALID_PARAMS"},
        {"/reshard/batch",
         "[{\"partition_id\":\"0\",\"target\":\"" + member + "\"}]", 400,
         "INVALID_PARAMS"},
        {"/reshard/batch", "[{\"partition_id\":-1,\"target\":\"" + member +
                               "\"}]",
         400, "INVALID_PARAMS"},
        {"/reshard/batch", "[{\"partition_id\":0}]", 400, "INVALID_PARAMS"},
        {"/reshard/batch",
         "[{\"partition_id\":0,\"target\":\"" + member +
             "\",\"force\":\"yes\"}]",
         400, "INVALID_PARAMS"},
        {"/reshard/batch", "[{\"partition_id\":1024,\"target\":\"" + member +
                               "\"}]",
         400, "INVALID_PARAMS"},
        {"/reshard/batch",
         "[{\"partition_id\":0,\"target\":\"" + member +
             "\"},{\"partition_id\":0,\"target\":\"" + member + "\"}]",
         400, "INVALID_PARAMS"},
        {"/reshard/batch", "[{\"partition_id\":0,\"target\":\"not-a-master\"}]",
         400, "INVALID_PARAMS"},
        {"/reshard/batch", oversized, 400, "INVALID_PARAMS"},
    };
    for (const auto& request : requests) {
        SCOPED_TRACE(request.path + " " + request.body);
        const auto resp = cluster().CvmPost(0, request.path, request.body);
        EXPECT_EQ(resp.status, request.status)
            << resp.error << " " << resp.body;
        EXPECT_NE(resp.body.find(request.needle), std::string::npos)
            << resp.body;
    }

    // A reshard to the current primary has nothing to queue.
    const auto assign = LoadPartition(0);
    ASSERT_TRUE(assign.has_value());
    const auto noop = cluster().CvmPost(
        0, "/reshard?partition_id=0&target=" + assign->primary_id);
    EXPECT_EQ(noop.status, 200) << noop.error << " " << noop.body;
    EXPECT_EQ(noop.body, R"({"status":"accepted"})");

    bool has_control = false;
    EXPECT_EQ(EtcdGet(control_key, &has_control), before);
    EXPECT_EQ(has_control, had_control);
}

// A member that joins after the bootstrap becomes the receiver of the
// automatic rebalance; the dry run reports that move in its body.
class SubmasterCvmJoinerPreviewTest : public SubmasterTestBase {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.numMasters = 4;
        // Bootstrap with three ring members before allowing the fourth to join.
        opts.expectedSubmasterCount = 4;
        opts.startClusterInSetUp = false;
    }

    int GetTestCaseTimeoutSecs() const override { return 900; }
};

TEST_F(SubmasterCvmJoinerPreviewTest, DryRunReportsThePlannedMoveForALateJoiner) {
    for (uint32_t i = 0; i < 3; ++i) {
        ASSERT_TRUE(cluster().StartMaster(i)) << cluster().LastFailure();
    }
    ASSERT_TRUE(cluster().WaitAllMastersReady(120)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().WaitPartitionsStable(120)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().StartMaster(3)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().WaitMasterRegistered(3, 60))
        << cluster().MasterLog(3);

    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 4u);
    const int leader = MasterIndexOf(members.front().master_id);
    ASSERT_GE(leader, 0);

    uint32_t partition_id = 0;
    std::string source;
    std::string target;
    std::string body;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto preview =
                cluster().CvmPost(leader, "/rebalance?dry_run=true");
            if (preview.status != 200 ||
                preview.Header("X-Mooncake-Rebalance-Status") != "eligible") {
                return false;
            }
            body = preview.body;
            Json::Value moves;
            if (!ParseJson(body, moves) || !moves.isArray() ||
                moves.size() != 1 || !moves[0]["partition_id"].isUInt() ||
                !moves[0]["source"].isString() ||
                !moves[0]["target"].isString()) {
                return false;
            }
            partition_id = moves[0]["partition_id"].asUInt();
            source = moves[0]["source"].asString();
            target = moves[0]["target"].asString();
            // The move is taken from the current assignments, so its source
            // still owns the partition when the preview is served.
            const auto assign = LoadPartition(partition_id);
            return assign.has_value() && assign->primary_id == source &&
                   source != target;
        },
        300000, 200))
        << body << " " << cluster().MasterLog(leader) << " "
        << cluster().LastFailure();

    EXPECT_LT(partition_id, cvm::kPartitionCount);
    EXPECT_NE(source, target);
    EXPECT_GE(MasterIndexOf(target), 0) << target;
}

}  // namespace st
}  // namespace mooncake
