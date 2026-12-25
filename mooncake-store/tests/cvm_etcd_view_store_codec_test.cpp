// Unit tests for the pure parts of EtcdViewStore: the JSON codecs of the
// partition layout, the route table, the assignments and the mount entries,
// and the argument guards that return before any etcd call. No etcd, master
// process or clock is needed.

#include "cvm/etcd_view_store.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <span>
#include <string>
#include <vector>

#include "cvm/cvm_types.h"
#include "etcd_helper.h"

namespace mooncake::test {
namespace {

using cvm::EtcdViewStore;
using mooncake::ErrorCode;

const std::string kNs = "ns";

cvm::CvmWriteFence Fence() {
    cvm::CvmWriteFence fence;
    fence.master_id = "m1";
    fence.term = 1;
    return fence;
}

TEST(CvmEtcdViewStoreCodecTest, LeaderComparesFenceOnTheMemberAndTheLeaderKey) {
    cvm::CvmWriteFence fence;
    fence.master_id = "m1";
    fence.term = 42;
    const auto compares = EtcdViewStore::LeaderCompares(kNs, fence);
    ASSERT_EQ(compares.size(), 2u);
    EXPECT_EQ(compares[0].key, "/cvm/ns/masters/m1");
    EXPECT_EQ(compares[0].kind,
              EtcdHelper::TxnCompareKind::kCreateRevisionEquals);
    EXPECT_TRUE(compares[0].expected_value.empty());
    EXPECT_EQ(compares[0].expected_revision, 42);
    EXPECT_EQ(compares[1].key, "/cvm/ns/leader");
    EXPECT_EQ(compares[1].kind, EtcdHelper::TxnCompareKind::kValueEquals);
    EXPECT_EQ(compares[1].expected_value, "m1|42");

    fence.leader_revision = 7;
    const auto with_revision = EtcdViewStore::LeaderCompares(kNs, fence);
    ASSERT_EQ(with_revision.size(), 3u);
    EXPECT_EQ(with_revision[2].key, "/cvm/ns/leader");
    EXPECT_EQ(with_revision[2].kind,
              EtcdHelper::TxnCompareKind::kModRevisionEquals);
    EXPECT_EQ(with_revision[2].expected_revision, 7);
}

TEST(CvmEtcdViewStoreCodecTest, PartitionLayoutCodecRejectsMalformedRecords) {
    const cvm::PartitionLayout short_fixed{1, 512, 0, 0, 0};
    const cvm::PartitionLayout legacy{0, 0, 2, 4,
                                      cvm::kLegacyHashPartitionCount};
    std::string raw;
    cvm::PartitionLayout layout;

    EXPECT_EQ(EtcdViewStore::SerializePartitionLayout(short_fixed, raw),
              ErrorCode::INVALID_VERSION);
    ASSERT_EQ(EtcdViewStore::SerializePartitionLayout(legacy, raw),
              ErrorCode::OK);
    EXPECT_NE(raw.find("\"submaster_count\":2"), std::string::npos);
    EXPECT_NE(raw.find("\"slot_group_count\":4"), std::string::npos);
    EXPECT_NE(raw.find("\"slot_count\":16384"), std::string::npos);
    ASSERT_EQ(EtcdViewStore::DeserializePartitionLayout(raw, layout, true),
              ErrorCode::OK);
    EXPECT_EQ(layout, legacy);
    EXPECT_EQ(EtcdViewStore::DeserializePartitionLayout(raw, layout),
              ErrorCode::INVALID_VERSION);

    struct Case {
        const char* json;
        bool allow_legacy;
        ErrorCode expected;
    };
    const Case cases[] = {
        {"not json", false, ErrorCode::DESERIALIZE_FAIL},
        {"[1,2]", false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024} x)", false,
         ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":"1","partition_count":1024})", false,
         ErrorCode::INVALID_VERSION},
        {R"({"schema_version":1})", false, ErrorCode::INVALID_VERSION},
        {R"({"schema_version":1,"partition_count":1023})", false,
         ErrorCode::INVALID_VERSION},
        {R"({"submaster_count":2})", false, ErrorCode::INVALID_VERSION},
        {R"({"submaster_count":2})", true, ErrorCode::OK},
        {R"({"submaster_count":"2","slot_group_count":4,"slot_count":16384})",
         true, ErrorCode::INVALID_VERSION},
        {R"({"submaster_count":2,"slot_group_count":4,"slot_count":16384,)"
         R"("partition_count":5})",
         true, ErrorCode::INVALID_VERSION},
        {R"({"submaster_count":2,"slot_group_count":4,"slot_count":16384,)"
         R"("partition_count":0})",
         true, ErrorCode::OK},
        {R"({"submaster_count":2,"slot_group_count":4,"slot_count":3})", true,
         ErrorCode::INVALID_VERSION},
    };
    for (const auto& c : cases) {
        SCOPED_TRACE(c.json);
        EXPECT_EQ(EtcdViewStore::DeserializePartitionLayout(c.json, layout,
                                                            c.allow_legacy),
                  c.expected);
    }

    // A legacy record without group and slot counts falls back to the
    // historic single-group ring.
    ASSERT_EQ(
        EtcdViewStore::DeserializePartitionLayout(R"({"submaster_count":2})",
                                                  layout, true),
        ErrorCode::OK);
    EXPECT_EQ(layout.legacy_primary_count, 2u);
    EXPECT_EQ(layout.legacy_rank_count, 1u);
    EXPECT_EQ(layout.legacy_hash_partition_count,
              cvm::kLegacyHashPartitionCount);
    EXPECT_EQ(layout.assignment_count(), 1u);
}

TEST(CvmEtcdViewStoreCodecTest, RouteTableCodecValidatesTheLayoutAndEntries) {
    cvm::RouteTable table;
    table.version = 1;
    table.entries.push_back({3, "A", "a:1", 1, 0, ""});
    std::string raw;
    cvm::RouteTable decoded;

    ASSERT_EQ(EtcdViewStore::SerializeRouteTable(table, raw), ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::DeserializeRouteTable(raw, decoded), ErrorCode::OK);
    EXPECT_TRUE(cvm::SameRouteContent(table, decoded));
    EXPECT_EQ(decoded.version, 1u);

    auto invalid_layout = table;
    invalid_layout.partition_count = 512;
    EXPECT_EQ(EtcdViewStore::SerializeRouteTable(invalid_layout, raw),
              ErrorCode::INVALID_VERSION);

    auto out_of_range = table;
    out_of_range.entries[0].partition_id = cvm::kPartitionCount;
    EXPECT_EQ(EtcdViewStore::SerializeRouteTable(out_of_range, raw),
              ErrorCode::SERIALIZE_FAIL);

    struct Case {
        const char* json;
        bool allow_legacy;
        ErrorCode expected;
    };
    const Case cases[] = {
        {"not json", false, ErrorCode::DESERIALIZE_FAIL},
        {"[1]", false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024})", false,
         ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":"x","partition_count":1024,"entries":[]})", false,
         ErrorCode::INVALID_VERSION},
        {R"({"schema_version":1})", false, ErrorCode::INVALID_VERSION},
        {R"({"schema_version":1,"partition_count":1024,"entries":[],)"
         R"("slot_count":5})",
         false, ErrorCode::INVALID_VERSION},
        {R"({"schema_version":1,"partition_count":1024,"entries":[],)"
         R"("slot_count":0})",
         false, ErrorCode::OK},
        {R"({"schema_version":1,"partition_count":1024,"entries":[],)"
         R"("legacy_hash_partition_count":16384})",
         false, ErrorCode::INVALID_VERSION},
        {R"({"schema_version":1,"partition_count":1024,"entries":)"
         R"([{"partition_id":3,"rank":4}]})",
         false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024,"entries":)"
         R"([{"partition_id":1024}]})",
         false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024,"entries":)"
         R"([{"partition_id":"3"}]})",
         false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_count":4,"slot_count":16384,"entries":[]})", false,
         ErrorCode::INVALID_VERSION},
        {R"({"partition_count":4,"slot_count":16384,"entries":[]})", true,
         ErrorCode::OK},
    };
    for (const auto& c : cases) {
        SCOPED_TRACE(c.json);
        EXPECT_EQ(
            EtcdViewStore::DeserializeRouteTable(c.json, decoded, c.allow_legacy),
            c.expected);
    }

    // A legacy table stores ranks and the slot count instead of the fixed
    // schema fields, and only decodes with the explicit opt-in.
    const std::string legacy_entry =
        R"({"partition_count":4,"slot_count":16384,"entries":)"
        R"([{"rank":3,"owner_id":"A","owner_address":"a:1","epoch":1,)"
        R"("state":0,"migrating_to_address":""}]})";
    ASSERT_EQ(EtcdViewStore::DeserializeRouteTable(legacy_entry, decoded, true),
              ErrorCode::OK);
    ASSERT_EQ(decoded.entries.size(), 1u);
    EXPECT_EQ(decoded.entries[0].partition_id, 3u);
    EXPECT_EQ(decoded.entries[0].owner_id, "A");
    EXPECT_FALSE(decoded.fixed_partitions());
    EXPECT_EQ(EtcdViewStore::DeserializeRouteTable(legacy_entry, decoded),
              ErrorCode::INVALID_VERSION);

    cvm::RouteTable legacy_table;
    legacy_table.schema_version = 0;
    legacy_table.partition_count = 2;
    legacy_table.legacy_hash_partition_count = cvm::kLegacyHashPartitionCount;
    legacy_table.entries.push_back({1, "A", "a:1", 1, 0, ""});
    ASSERT_EQ(EtcdViewStore::SerializeRouteTable(legacy_table, raw),
              ErrorCode::OK);
    EXPECT_NE(raw.find("\"rank\":1"), std::string::npos);
    EXPECT_EQ(raw.find("\"partition_id\""), std::string::npos);
    EXPECT_EQ(raw.find("\"schema_version\""), std::string::npos);
    EXPECT_NE(raw.find("\"slot_count\":16384"), std::string::npos);
    ASSERT_EQ(EtcdViewStore::DeserializeRouteTable(raw, decoded, true),
              ErrorCode::OK);
    EXPECT_TRUE(cvm::SameRouteContent(legacy_table, decoded));
}

TEST(CvmEtcdViewStoreCodecTest, PartitionAssignCodecChecksThePartitionRange) {
    cvm::PartitionAssign assign;
    std::string raw;
    cvm::PartitionAssign decoded;

    assign.partition_id = cvm::kPartitionCount;
    EXPECT_EQ(EtcdViewStore::SerializePartitionAssign(assign, raw, true),
              ErrorCode::SERIALIZE_FAIL);
    assign.partition_id = cvm::kLegacyHashPartitionCount;
    EXPECT_EQ(EtcdViewStore::SerializePartitionAssign(assign, raw, false),
              ErrorCode::SERIALIZE_FAIL);

    // The legacy wire format carries the id as "rank".
    assign.partition_id = cvm::kLegacyHashPartitionCount - 1;
    assign.primary_id = "A";
    assign.epoch = 1;
    ASSERT_EQ(EtcdViewStore::SerializePartitionAssign(assign, raw, false),
              ErrorCode::OK);
    EXPECT_NE(raw.find("\"rank\":16383"), std::string::npos);
    EXPECT_EQ(raw.find("\"partition_id\""), std::string::npos);
    ASSERT_EQ(EtcdViewStore::DeserializePartitionAssign(raw, decoded, false),
              ErrorCode::OK);
    EXPECT_EQ(decoded.partition_id, 16383u);
    EXPECT_EQ(decoded.primary_id, "A");

    struct Case {
        const char* json;
        bool fixed;
        ErrorCode expected;
    };
    const Case cases[] = {
        {R"({"partition_id":1024})", true, ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_id":-1})", true, ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_id":3,"rank":4})", true, ErrorCode::DESERIALIZE_FAIL},
        {"[1]", true, ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_id":3} x)", true, ErrorCode::DESERIALIZE_FAIL},
        {R"({"rank":3})", false, ErrorCode::OK},
        {R"({"partition_id":3})", false, ErrorCode::DESERIALIZE_FAIL},
    };
    for (const auto& c : cases) {
        SCOPED_TRACE(c.json);
        EXPECT_EQ(EtcdViewStore::DeserializePartitionAssign(c.json, decoded,
                                                           c.fixed),
                  c.expected);
    }

    ASSERT_EQ(EtcdViewStore::DeserializePartitionAssign(R"({"rank":3})",
                                                        decoded, false),
              ErrorCode::OK);
    EXPECT_EQ(decoded.partition_id, 3u);
}

TEST(CvmEtcdViewStoreCodecTest, MountEntryRoundTrips) {
    cvm::MountEntry entry;
    entry.segment_id = "seg-1";
    entry.mounted_at_ms = 42;
    entry.partition_slot_starts = {1, 2, 3};
    std::string raw;
    ASSERT_EQ(EtcdViewStore::SerializeMountEntry(entry, raw), ErrorCode::OK);
    cvm::MountEntry decoded;
    ASSERT_EQ(EtcdViewStore::DeserializeMountEntry(raw, decoded),
              ErrorCode::OK);
    EXPECT_EQ(decoded.segment_id, "seg-1");
    EXPECT_EQ(decoded.mounted_at_ms, 42);
    EXPECT_EQ(decoded.partition_slot_starts, (std::vector<uint16_t>{1, 2, 3}));
}

// Every call below is rejected before the first etcd operation.
TEST(CvmEtcdViewStoreCodecTest, WriteGuardsRejectBadArgumentsBeforeEtcd) {
    const cvm::CvmWriteFence fence = Fence();
    cvm::CvmWriteFence legacy_fence = fence;
    legacy_fence.fixed_partitions = false;
    cvm::CvmWriteFence no_leader;
    no_leader.term = 1;
    cvm::CvmWriteFence no_term;
    no_term.master_id = "m1";

    cvm::PartitionAssign assign;
    assign.partition_id = 0;
    assign.primary_id = "A";
    assign.epoch = 1;

    // CreatePartitionAssign
    auto no_primary = assign;
    no_primary.primary_id.clear();
    EXPECT_EQ(EtcdViewStore::CreatePartitionAssign(kNs, no_primary, fence),
              ErrorCode::INVALID_PARAMS);
    auto no_epoch = assign;
    no_epoch.epoch = 0;
    EXPECT_EQ(EtcdViewStore::CreatePartitionAssign(kNs, no_epoch, fence),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(EtcdViewStore::CreatePartitionAssign(kNs, assign, no_leader),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(EtcdViewStore::CreatePartitionAssign(kNs, assign, no_term),
              ErrorCode::INVALID_PARAMS);

    // CreatePartitionAssignments
    EXPECT_EQ(EtcdViewStore::CreatePartitionAssignments(kNs, {}, fence),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(
        EtcdViewStore::CreatePartitionAssignments(kNs, {assign}, legacy_fence),
        ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(EtcdViewStore::CreatePartitionAssignments(kNs, {assign}, no_term),
              ErrorCode::INVALID_PARAMS);
    const std::vector<cvm::PartitionAssign> too_many(33, assign);
    EXPECT_EQ(EtcdViewStore::CreatePartitionAssignments(kNs, too_many, fence),
              ErrorCode::INVALID_PARAMS);
    auto bad_epoch = assign;
    bad_epoch.epoch = 2;
    EXPECT_EQ(
        EtcdViewStore::CreatePartitionAssignments(kNs, {assign, bad_epoch},
                                                  fence),
        ErrorCode::INVALID_PARAMS);
    auto bad_id = assign;
    bad_id.partition_id = cvm::kPartitionCount;
    EXPECT_EQ(EtcdViewStore::CreatePartitionAssignments(kNs, {bad_id}, fence),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(
        EtcdViewStore::CreatePartitionAssignments(kNs, {no_primary}, fence),
        ErrorCode::INVALID_PARAMS);

    // LoadPartitionAssign
    cvm::PartitionAssign loaded;
    ViewVersionId version = 0;
    EXPECT_EQ(EtcdViewStore::LoadPartitionAssign(kNs, cvm::kPartitionCount,
                                                 loaded, version, true),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(EtcdViewStore::LoadPartitionAssign(
                  kNs, cvm::kLegacyHashPartitionCount, loaded, version, false),
              ErrorCode::INVALID_PARAMS);

    // CASSwitchPartitionOwner
    cvm::PartitionAssign current = assign;
    current.mod_revision = 1;
    cvm::PartitionAssign out;
    EXPECT_EQ(EtcdViewStore::CASSwitchPartitionOwner(
                  kNs, current, "", cvm::PartitionState::kStable, "", out,
                  nullptr, fence),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(EtcdViewStore::CASSwitchPartitionOwner(
                  kNs, assign, "B", cvm::PartitionState::kStable, "", out,
                  nullptr, fence),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(EtcdViewStore::CASSwitchPartitionOwner(
                  kNs, current, "B", cvm::PartitionState::kStable, "", out,
                  nullptr, no_leader),
              ErrorCode::INVALID_PARAMS);

    // CASPartitionRecoveryBatch
    using RecoveryUpdate = EtcdViewStore::PartitionRecoveryUpdate;
    RecoveryUpdate update;
    update.assignment = current;
    const std::vector<RecoveryUpdate> none;
    EXPECT_EQ(EtcdViewStore::CASPartitionRecoveryBatch(kNs, none, fence),
              ErrorCode::INVALID_PARAMS);
    const std::vector<RecoveryUpdate> too_many_updates(
        EtcdViewStore::kPartitionRecoveryBatchSize + 1, update);
    EXPECT_EQ(
        EtcdViewStore::CASPartitionRecoveryBatch(kNs, too_many_updates, fence),
        ErrorCode::INVALID_PARAMS);
    RecoveryUpdate migrating = update;
    migrating.assignment.migrating_to_id = "B";
    const std::vector<RecoveryUpdate> migrating_updates{migrating};
    EXPECT_EQ(
        EtcdViewStore::CASPartitionRecoveryBatch(kNs, migrating_updates, fence),
        ErrorCode::INVALID_PARAMS);
    RecoveryUpdate unstamped = update;
    unstamped.assignment.mod_revision = 0;
    const std::vector<RecoveryUpdate> unstamped_updates{unstamped};
    EXPECT_EQ(
        EtcdViewStore::CASPartitionRecoveryBatch(kNs, unstamped_updates, fence),
        ErrorCode::INVALID_PARAMS);
    RecoveryUpdate out_of_range = update;
    out_of_range.assignment.partition_id = cvm::kPartitionCount;
    const std::vector<RecoveryUpdate> out_of_range_updates{out_of_range};
    EXPECT_EQ(EtcdViewStore::CASPartitionRecoveryBatch(kNs, out_of_range_updates,
                                                       fence),
              ErrorCode::SERIALIZE_FAIL);
    const std::vector<RecoveryUpdate> valid{update};
    EXPECT_EQ(EtcdViewStore::CASPartitionRecoveryBatch(kNs, valid, no_leader),
              ErrorCode::INVALID_PARAMS);

    // Partition snapshot jobs
    cvm::PartitionSnapshotJob job;
    job.leader_id = "m1";
    job.leader_term = 1;
    job.partition_id = cvm::kPartitionCount;
    EXPECT_EQ(EtcdViewStore::UpdatePartitionSnapshotJob(kNs, job, fence, nullptr),
              ErrorCode::SERIALIZE_FAIL);
    job.partition_id = cvm::kLegacyHashPartitionCount;
    EXPECT_EQ(EtcdViewStore::UpdatePartitionSnapshotJob(kNs, job, legacy_fence,
                                                        nullptr),
              ErrorCode::SERIALIZE_FAIL);
    job.partition_id = 0;
    EXPECT_EQ(EtcdViewStore::MarkPartitionSnapshotJobFailed(kNs, job, "{}", 0),
              ErrorCode::INVALID_PARAMS);
    job.leader_term = 0;
    EXPECT_EQ(EtcdViewStore::MarkPartitionSnapshotJobFailed(kNs, job, "{}", 1),
              ErrorCode::INVALID_PARAMS);
    job.leader_term = 1;
    EXPECT_EQ(EtcdViewStore::MarkPartitionSnapshotJobFailed(kNs, job, "[]", 1),
              ErrorCode::DESERIALIZE_FAIL);
    EXPECT_EQ(
        EtcdViewStore::MarkPartitionSnapshotJobFailed(kNs, job, "not json", 1),
        ErrorCode::DESERIALIZE_FAIL);

    // Rebalance control
    cvm::RebalanceControl pinned;
    pinned.pinned.push_back({cvm::kPartitionCount, "x", false});
    EXPECT_EQ(EtcdViewStore::CASRebalanceControl(kNs, pinned, "", true),
              ErrorCode::SERIALIZE_FAIL);
    cvm::RebalanceControl queued;
    queued.manual_queue.push_back({cvm::kLegacyHashPartitionCount, "x", false});
    EXPECT_EQ(
        EtcdViewStore::CASRebalanceControl(kNs, queued, "", true, nullptr, false),
        ErrorCode::SERIALIZE_FAIL);

    // Reshard intents
    cvm::ReshardIntent intent;
    intent.partition_id = 7;
    EXPECT_EQ(EtcdViewStore::CreateReshardIntent(kNs, intent, fence, 1),
              ErrorCode::INVALID_PARAMS);
    intent.source_primary_id = "A";
    EXPECT_EQ(EtcdViewStore::CreateReshardIntent(kNs, intent, fence, 1),
              ErrorCode::INVALID_PARAMS);
    intent.target_primary_id = "B";
    intent.partition_id = cvm::kPartitionCount;
    EXPECT_EQ(EtcdViewStore::CreateReshardIntent(kNs, intent, fence, 1),
              ErrorCode::SERIALIZE_FAIL);
    intent.partition_id = cvm::kLegacyHashPartitionCount;
    EXPECT_EQ(EtcdViewStore::CreateReshardIntent(kNs, intent, legacy_fence, 1),
              ErrorCode::SERIALIZE_FAIL);

    // Cluster meta
    const cvm::PartitionLayout short_fixed{1, 512, 0, 0, 0};
    EXPECT_EQ(EtcdViewStore::SaveClusterMeta(kNs, cvm::PartitionLayout{},
                                             legacy_fence),
              ErrorCode::INVALID_VERSION);
    EXPECT_EQ(EtcdViewStore::SaveClusterMeta(kNs, short_fixed, fence),
              ErrorCode::INVALID_VERSION);

    // Route table publication
    cvm::RouteTable table;
    table.entries.push_back({cvm::kPartitionCount, "A", "a:1", 1, 0, ""});
    EXPECT_EQ(EtcdViewStore::PublishRouteTable(kNs, table, "", true, fence),
              ErrorCode::SERIALIZE_FAIL);

    // Segment descriptors and partition routes
    EXPECT_EQ(EtcdViewStore::SaveSegmentDescriptor(kNs, cvm::SegmentDescriptor{}),
              ErrorCode::INVALID_PARAMS);
    partition::PartitionRoute route;
    EXPECT_EQ(EtcdViewStore::SavePartitionRoute(kNs, route),
              ErrorCode::INVALID_PARAMS);
    route.partition_id.partition_id = "p1";
    EXPECT_EQ(EtcdViewStore::SavePartitionRoute(kNs, route),
              ErrorCode::INVALID_PARAMS);
    route.owner_submaster_id = "A";
    EXPECT_EQ(EtcdViewStore::SavePartitionRoute(kNs, route),
              ErrorCode::INVALID_PARAMS);

    // An empty exact read replaces the output with an empty map.
    const std::vector<std::string> no_keys;
    std::map<std::string, EtcdViewStore::RevisionedValue> values;
    values["stale"] = {"x", 1};
    EXPECT_EQ(EtcdViewStore::LoadExactValues(no_keys, values), ErrorCode::OK);
    EXPECT_TRUE(values.empty());
}

}  // namespace
}  // namespace mooncake::test
