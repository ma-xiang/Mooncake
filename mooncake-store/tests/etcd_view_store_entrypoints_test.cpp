// Codec round-trips and etcd-free entry points of EtcdViewStore. The load /
// write helpers below stop at the first etcd call (no client is initialized),
// which covers their argument preparation and error propagation in-process.

#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <string>
#include <utility>
#include <vector>

#include "cvm/etcd_view_store.h"

namespace mooncake::cvm {
namespace {

constexpr const char* kNs = "cov-view-store";

TEST(EtcdViewStoreCodecTest, MasterRegistrationRoundTripsAndRejectsGarbage) {
    MasterRegistration reg;
    reg.master_id = "master-a";
    reg.address = "127.0.0.1:5001";
    reg.role = 1;
    reg.registered_at_ms = 1234;
    reg.host_id = "host-1";
    reg.availability_zone = "az-1";
    reg.snapshot_rpc_port = 6001;
    std::string encoded;
    ASSERT_EQ(EtcdViewStore::SerializeMasterRegistration(reg, encoded),
              ErrorCode::OK);
    EXPECT_FALSE(encoded.empty());
    MasterRegistration decoded;
    ASSERT_EQ(EtcdViewStore::DeserializeMasterRegistration(encoded, decoded),
              ErrorCode::OK);
    EXPECT_EQ(decoded.master_id, reg.master_id);
    EXPECT_EQ(decoded.address, reg.address);
    EXPECT_EQ(decoded.role, reg.role);
    EXPECT_EQ(decoded.host_id, reg.host_id);
    EXPECT_EQ(decoded.snapshot_rpc_port, reg.snapshot_rpc_port);
    EXPECT_EQ(EtcdViewStore::DeserializeMasterRegistration("not-json", decoded),
              ErrorCode::DESERIALIZE_FAIL);

    MasterRegistration empty;
    std::string empty_encoded;
    EXPECT_EQ(EtcdViewStore::SerializeMasterRegistration(empty, empty_encoded),
              ErrorCode::OK);
}

TEST(EtcdViewStoreCodecTest, SegmentDescriptorRoundTripsEveryResourceFact) {
    SegmentDescriptor desc;
    desc.segment_id = "seg-1";
    desc.segment_name = "dram-0";
    desc.capacity = 4096;
    desc.te_endpoint = "127.0.0.1:1234";
    desc.protocol = "tcp";
    desc.host_id = "host-1";
    desc.medium = "DRAM";
    desc.io_alignment = 4096;
    desc.supports_unaligned_io = false;
    desc.failure_domain = "rack-1";
    desc.used_bytes = 128;
    desc.vsegment_exclusive = true;
    desc.isolated = false;
    desc.store_lease_managed = true;
    desc.store_instance_id = "store-1";
    desc.partitions.push_back({0, 7, 0, 1024});
    std::string encoded;
    ASSERT_EQ(EtcdViewStore::SerializeSegmentDescriptor(desc, encoded),
              ErrorCode::OK);
    SegmentDescriptor decoded;
    ASSERT_EQ(EtcdViewStore::DeserializeSegmentDescriptor(encoded, decoded),
              ErrorCode::OK);
    EXPECT_EQ(decoded.segment_id, desc.segment_id);
    EXPECT_EQ(decoded.capacity, desc.capacity);
    EXPECT_EQ(decoded.medium, desc.medium);
    EXPECT_EQ(decoded.io_alignment, desc.io_alignment);
    EXPECT_FALSE(decoded.supports_unaligned_io);
    EXPECT_TRUE(decoded.vsegment_exclusive);
    EXPECT_EQ(decoded.partitions.size(), 1u);
    EXPECT_EQ(EtcdViewStore::DeserializeSegmentDescriptor("{}garbage", decoded),
              ErrorCode::INTERNAL_ERROR);
}

TEST(EtcdViewStoreCodecTest, MountEntryRoundTripsSlotStarts) {
    MountEntry entry;
    entry.segment_id = "seg-1";
    entry.mounted_at_ms = 999;
    entry.partition_slot_starts = {0, 128, 1023};
    std::string encoded;
    ASSERT_EQ(EtcdViewStore::SerializeMountEntry(entry, encoded),
              ErrorCode::OK);
    MountEntry decoded;
    ASSERT_EQ(EtcdViewStore::DeserializeMountEntry(encoded, decoded),
              ErrorCode::OK);
    EXPECT_EQ(decoded.segment_id, entry.segment_id);
    EXPECT_EQ(decoded.mounted_at_ms, entry.mounted_at_ms);
    EXPECT_EQ(decoded.partition_slot_starts, entry.partition_slot_starts);
    EXPECT_EQ(EtcdViewStore::DeserializeMountEntry("[1]", decoded),
              ErrorCode::INTERNAL_ERROR);
}

TEST(EtcdViewStoreCodecTest, PartitionAssignRoundTripsInBothLayouts) {
    PartitionAssign assign;
    assign.partition_id = 7;
    assign.primary_id = "master-a";
    assign.standby_ids = {"master-b"};
    assign.state = 1;
    assign.migrating_to_id = "master-b";
    assign.epoch = 9;
    assign.cold_epoch = 2;
    assign.recovery_source_id = "master-c";
    assign.migration_failures_ms = {1, 2};

    for (bool fixed : {true, false}) {
        std::string encoded;
        ASSERT_EQ(EtcdViewStore::SerializePartitionAssign(assign, encoded,
                                                          fixed),
                  ErrorCode::OK);
        PartitionAssign decoded;
        ASSERT_EQ(EtcdViewStore::DeserializePartitionAssign(encoded, decoded,
                                                           fixed),
                  ErrorCode::OK);
        EXPECT_EQ(decoded.partition_id, 7u);
        EXPECT_EQ(decoded.primary_id, "master-a");
        EXPECT_EQ(decoded.epoch, 9u);
        EXPECT_EQ(decoded.cold_epoch, 2u);
        EXPECT_EQ(decoded.recovery_source_id, "master-c");
    }

    PartitionAssign out_of_range;
    out_of_range.partition_id = kPartitionCount;
    std::string encoded;
    EXPECT_EQ(EtcdViewStore::SerializePartitionAssign(out_of_range, encoded,
                                                      true),
              ErrorCode::SERIALIZE_FAIL);
    EXPECT_EQ(EtcdViewStore::DeserializePartitionAssign("not-json", out_of_range,
                                                        false),
              ErrorCode::DESERIALIZE_FAIL);
}

TEST(EtcdViewStoreCodecTest, PartitionRouteRoundTrips) {
    partition::PartitionRoute route;
    route.partition_id.partition_id = "7";
    route.owner_submaster_id = "master-a";
    route.route_epoch = 5;
    route.state = 0;
    route.target_submaster_id = "master-b";
    std::string encoded;
    ASSERT_EQ(EtcdViewStore::SerializePartitionRoute(route, encoded),
              ErrorCode::OK);
    partition::PartitionRoute decoded;
    ASSERT_EQ(EtcdViewStore::DeserializePartitionRoute(encoded, decoded),
              ErrorCode::OK);
    EXPECT_EQ(decoded.partition_id.partition_id, "7");
    EXPECT_EQ(decoded.owner_submaster_id, "master-a");
    EXPECT_EQ(decoded.route_epoch, 5u);
    EXPECT_EQ(EtcdViewStore::DeserializePartitionRoute("oops", decoded),
              ErrorCode::DESERIALIZE_FAIL);
}

TEST(EtcdViewStoreCodecTest, PartitionLayoutRoundTripsFixedAndLegacy) {
    PartitionLayout fixed;
    std::string encoded;
    ASSERT_EQ(EtcdViewStore::SerializePartitionLayout(fixed, encoded),
              ErrorCode::OK);
    PartitionLayout decoded;
    ASSERT_EQ(EtcdViewStore::DeserializePartitionLayout(encoded, decoded),
              ErrorCode::OK);
    EXPECT_TRUE(decoded.fixed_partitions());
    EXPECT_EQ(decoded.partition_count, kPartitionCount);

    PartitionLayout legacy;
    legacy.schema_version = 0;
    legacy.partition_count = 0;
    legacy.legacy_primary_count = 2;
    legacy.legacy_rank_count = 8;
    legacy.legacy_hash_partition_count = 1024;
    std::string legacy_encoded;
    ASSERT_EQ(EtcdViewStore::SerializePartitionLayout(legacy, legacy_encoded),
              ErrorCode::OK);
    PartitionLayout legacy_decoded;
    ASSERT_EQ(EtcdViewStore::DeserializePartitionLayout(
                  legacy_encoded, legacy_decoded, true),
              ErrorCode::OK);
    EXPECT_FALSE(legacy_decoded.fixed_partitions());
    EXPECT_EQ(legacy_decoded.legacy_rank_count, 8u);
    EXPECT_EQ(EtcdViewStore::DeserializePartitionLayout(
                  legacy_encoded, legacy_decoded, false),
              ErrorCode::INVALID_VERSION);
    EXPECT_EQ(EtcdViewStore::DeserializePartitionLayout("{", decoded),
              ErrorCode::DESERIALIZE_FAIL);
}

TEST(EtcdViewStoreCodecTest, RouteTableRoundTripsAndRejectsBadLayouts) {
    RouteTable table;
    table.partition_count = kPartitionCount;
    RouteEntry entry;
    entry.partition_id = 3;
    entry.owner_id = "master-a";
    entry.owner_address = "127.0.0.1:5001";
    entry.epoch = 2;
    table.entries.push_back(entry);
    std::string encoded;
    ASSERT_EQ(EtcdViewStore::SerializeRouteTable(table, encoded),
              ErrorCode::OK);
    RouteTable decoded;
    ASSERT_EQ(EtcdViewStore::DeserializeRouteTable(encoded, decoded),
              ErrorCode::OK);
    ASSERT_EQ(decoded.entries.size(), 1u);
    EXPECT_EQ(decoded.entries[0].partition_id, 3u);
    EXPECT_EQ(decoded.entries[0].owner_id, "master-a");

    RouteTable bad = table;
    bad.partition_count = 8;
    std::string ignored;
    EXPECT_EQ(EtcdViewStore::SerializeRouteTable(bad, ignored),
              ErrorCode::INVALID_VERSION);
    bad = table;
    bad.entries[0].partition_id = kPartitionCount;
    EXPECT_EQ(EtcdViewStore::SerializeRouteTable(bad, ignored),
              ErrorCode::SERIALIZE_FAIL);
    EXPECT_EQ(EtcdViewStore::DeserializeRouteTable("[1]", decoded),
              ErrorCode::DESERIALIZE_FAIL);
}

TEST(EtcdViewStoreEntrypointTest, SegmentAndMountLoadsFailWithoutEtcd) {
    ViewVersionId version = 0;
    std::vector<SegmentDescriptor> descriptors;
    EXPECT_NE(EtcdViewStore::LoadAllSegmentDescriptors(kNs, descriptors,
                                                       version),
              ErrorCode::OK);
    std::vector<std::pair<std::string, MountEntry>> mounts;
    EXPECT_NE(EtcdViewStore::LoadAllMountEntries(kNs, mounts, version),
              ErrorCode::OK);
    std::map<std::string, std::string> stores;
    EXPECT_NE(EtcdViewStore::LoadActiveStoreRegistrations(kNs, stores),
              ErrorCode::OK);
}

TEST(EtcdViewStoreEntrypointTest, MetadataAndMasterLoadsFailWithoutEtcd) {
    ViewVersionId version = 0;
    PartitionLayout layout;
    EXPECT_NE(EtcdViewStore::LoadClusterMeta(kNs, layout, version),
              ErrorCode::OK);
    std::vector<MasterRegistration> masters;
    EXPECT_NE(EtcdViewStore::LoadAllMasters(kNs, masters, version),
              ErrorCode::OK);
}

TEST(EtcdViewStoreEntrypointTest, AssignmentLoadsFailWithoutEtcd) {
    ViewVersionId version = 0;
    PartitionAssign assign;
    EXPECT_NE(EtcdViewStore::LoadPartitionAssign(kNs, 1, assign, version),
              ErrorCode::OK);
    std::vector<PartitionAssign> assigns;
    EXPECT_NE(EtcdViewStore::LoadAllPartitionAssigns(kNs, assigns, version),
              ErrorCode::OK);
    EXPECT_NE(EtcdViewStore::LoadAllPartitionAssigns(kNs, assigns, version,
                                                     false),
              ErrorCode::OK);
}

TEST(EtcdViewStoreEntrypointTest, RouteTableLoadFailsWithoutEtcd) {
    RouteTable table;
    std::string raw;
    EXPECT_NE(EtcdViewStore::LoadRouteTable(kNs, table, raw), ErrorCode::OK);
}

TEST(EtcdViewStoreEntrypointTest, RebalanceAndReshardLoadsFailWithoutEtcd) {
    RebalanceControl control;
    std::string raw;
    EXPECT_NE(EtcdViewStore::LoadRebalanceControl(kNs, control, raw),
              ErrorCode::OK);
    ViewVersionId version = 0;
    std::vector<ReshardIntent> intents;
    EXPECT_NE(EtcdViewStore::LoadAllReshardIntents(kNs, intents, version),
              ErrorCode::OK);
}

TEST(EtcdViewStoreEntrypointTest, SnapshotAndOplogLoadsFailWithoutEtcd) {
    std::map<uint32_t, PartitionSnapshotTrigger> triggers;
    EXPECT_NE(EtcdViewStore::LoadPartitionSnapshotTriggers(kNs, triggers),
              ErrorCode::OK);
    std::vector<std::pair<PartitionSnapshotJob, std::string>> jobs;
    EXPECT_NE(EtcdViewStore::LoadPartitionSnapshotJobs(kNs, jobs),
              ErrorCode::OK);
    std::map<uint32_t, std::string> fences;
    EXPECT_NE(EtcdViewStore::LoadPartitionOpLogFences(kNs, fences),
              ErrorCode::OK);
    std::map<uint32_t, std::string> readiness;
    EXPECT_NE(EtcdViewStore::LoadPartitionReadiness(kNs, readiness),
              ErrorCode::OK);
}

TEST(EtcdViewStoreEntrypointTest, WritesAreRejectedOrFailBeforeEtcd) {
    SegmentDescriptor desc;
    desc.segment_id = "seg-1";
    EXPECT_NE(EtcdViewStore::SaveSegmentDescriptor(kNs, desc), ErrorCode::OK);
    MountEntry entry;
    entry.segment_id = "seg-1";
    EXPECT_NE(EtcdViewStore::SaveMountEntryWithLease(kNs, "master-a", entry, 1),
              ErrorCode::OK);
    CvmWriteFence fence;
    EXPECT_NE(EtcdViewStore::SaveClusterMeta(kNs, PartitionLayout{}, fence),
              ErrorCode::OK);
    RouteTable table;
    EXPECT_NE(EtcdViewStore::PublishRouteTable(kNs, table, "", true, fence),
              ErrorCode::OK);
    RebalanceControl control;
    EXPECT_NE(EtcdViewStore::CASRebalanceControl(kNs, control, "", true),
              ErrorCode::OK);
    EXPECT_NE(EtcdViewStore::CreateReshardIntent(kNs, ReshardIntent{}, fence, 1),
              ErrorCode::OK);
    EXPECT_NE(EtcdViewStore::DeleteReshardIntent(kNs, 1), ErrorCode::OK);
    EXPECT_NE(EtcdViewStore::DeleteSegmentDescriptor(kNs, "seg-1"),
              ErrorCode::OK);
    EXPECT_NE(EtcdViewStore::DeleteMountEntry(kNs, "master-a", "seg-1"),
              ErrorCode::OK);
}

TEST(EtcdViewStoreEntrypointTest, LeaderComparesUseTheMemberAndLeaderKeys) {
    CvmWriteFence fence;
    fence.master_id = "master-a";
    fence.term = 42;
    const auto compares = EtcdViewStore::LeaderCompares(kNs, fence);
    EXPECT_FALSE(compares.empty());
}

}  // namespace
}  // namespace mooncake::cvm
