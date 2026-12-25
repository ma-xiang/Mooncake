// Unit tests for the pure partition layout helpers: the etcd key builders and
// parser in cvm/cvm_keys.h, the layout validators in cvm/cvm_types.h, and the
// fixed / legacy hashing in cvm/partition_hash.h and
// cvm/legacy_partition_layout.h. No etcd, master process or clock is needed.

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "crc32c.h"
#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/legacy_partition_layout.h"
#include "cvm/partition_hash.h"
#include "tenant_id.h"

namespace mooncake::test {
namespace {

using cvm::PartitionLayout;

class ScopedEnvVar {
   public:
    explicit ScopedEnvVar(const char* name) : name_(name) {
        if (const char* value = std::getenv(name)) {
            original_ = value;
        }
        ::unsetenv(name);
    }

    ~ScopedEnvVar() {
        if (original_.has_value()) {
            ::setenv(name_.c_str(), original_->c_str(), 1);
        } else {
            ::unsetenv(name_.c_str());
        }
    }

    ScopedEnvVar(const ScopedEnvVar&) = delete;
    ScopedEnvVar& operator=(const ScopedEnvVar&) = delete;

    void Set(const char* value) { ::setenv(name_.c_str(), value, 1); }

   private:
    std::string name_;
    std::optional<std::string> original_;
};

// LegacyPartitionCount() caches MC_STORE_PARTITION_SLOT_COUNT once per
// process and aborts on an invalid value, so the legacy cases only run with
// the default slot count.
bool LegacySlotCountOverridden() {
    const char* value = std::getenv(cvm::kLegacyPartitionCountEnv);
    return value != nullptr && *value != '\0';
}

// ---------------------------------------------------------------------------
// cvm_keys.h
// ---------------------------------------------------------------------------

TEST(CvmPartitionLogicTest, PrefixEndIncrementsTheLastNonMaxByte) {
    EXPECT_EQ(cvm::PrefixEnd("/cvm/ns/"), "/cvm/ns0");
    EXPECT_EQ(cvm::PrefixEnd("a"), "b");
    EXPECT_EQ(cvm::PrefixEnd(std::string("a\xFF")), "b");
    EXPECT_EQ(cvm::PrefixEnd(std::string("\xFF\xFF")), std::string(1, '\0'));
    EXPECT_EQ(cvm::PrefixEnd(""), std::string(1, '\0'));
}

TEST(CvmPartitionLogicTest, NamespaceKeysAreBuiltFromTheRootPrefix) {
    EXPECT_EQ(cvm::CvmNamespaceRoot("ns"), "/cvm/ns/");
    EXPECT_EQ(cvm::CvmLeaderKey("ns"), "/cvm/ns/leader");
    EXPECT_EQ(cvm::CvmLeaderValue("m1", 42), "m1|42");
    EXPECT_EQ(cvm::CvmLeaderValue("m1", -7), "m1|-7");
    EXPECT_EQ(cvm::MasterRegistrationPrefix("ns"), "/cvm/ns/masters/");
    EXPECT_EQ(cvm::MasterRegistrationKey("ns", "m1"), "/cvm/ns/masters/m1");
    EXPECT_EQ(cvm::ClusterMetaKey("ns"), "/cvm/ns/cluster_meta");
    EXPECT_EQ(cvm::SnapshotPrefix("ns"), "/cvm/ns/snapshot/");
    EXPECT_EQ(cvm::KvViewSnapshotKey("ns"), "/cvm/ns/snapshot/kv_view");
    EXPECT_EQ(cvm::SegmentViewSnapshotKey("ns"),
              "/cvm/ns/snapshot/segment_view");
    EXPECT_EQ(cvm::VSegmentPartitionQuotaSnapshotKey("ns"),
              "/cvm/ns/snapshot/vsegment_partition_quota");
    EXPECT_EQ(cvm::VSegmentMountActivityKey("ns"),
              "/cvm/ns/snapshot/vsegment_mount_activity");
    EXPECT_EQ(cvm::SegmentNeutralEntityPrefix("ns"), "/cvm/ns/segments/");
    EXPECT_EQ(cvm::SegmentNeutralEntityKey("ns", "seg-1"),
              "/cvm/ns/segments/seg-1");
    EXPECT_EQ(cvm::StoreRegistrationPrefix("ns"), "/cvm/ns/stores/");
    EXPECT_EQ(cvm::StoreRegistrationKey("ns", "127.0.0.1:9000"),
              "/cvm/ns/stores/127.0.0.1:9000");
    EXPECT_EQ(cvm::SnapshotSegmentsPrefix("ns", "m1"),
              "/cvm/ns/snapshot/m1/segments/");
    EXPECT_EQ(cvm::SnapshotSegmentMountKey("ns", "m1", "seg-1"),
              "/cvm/ns/snapshot/m1/segments/seg-1");
    EXPECT_EQ(cvm::PartitionRoutePrefix("ns"), "/cvm/ns/partition_route/");
    EXPECT_EQ(cvm::PartitionRouteKey("ns", "7"), "/cvm/ns/partition_route/7");
    EXPECT_EQ(cvm::RouteTableKey("ns"), "/cvm/ns/route_table");
    EXPECT_EQ(cvm::RebalanceControlKey("ns"), "/cvm/ns/rebalance_control");
    EXPECT_EQ(cvm::ReshardIntentPrefix("ns"), "/cvm/ns/reshard_intent/");
    EXPECT_EQ(cvm::ReshardIntentKey("ns", 7), "/cvm/ns/reshard_intent/00007");
}

TEST(CvmPartitionLogicTest, PartitionScopedKeysUseTheRightLayoutNames) {
    EXPECT_EQ(cvm::AssignmentPrefix("ns"), "/cvm/ns/partitions/");
    EXPECT_EQ(cvm::AssignmentPrefix("ns", false), "/cvm/ns/ring_slots/");
    EXPECT_EQ(cvm::AssignmentKey("ns", 0), "/cvm/ns/partitions/0000");
    EXPECT_EQ(cvm::AssignmentKey("ns", cvm::kPartitionCount - 1),
              "/cvm/ns/partitions/1023");
    EXPECT_EQ(cvm::AssignmentKey("ns", 5, false), "/cvm/ns/ring_slots/00005");
    EXPECT_EQ(
        cvm::AssignmentKey("ns", cvm::kLegacyHashPartitionCount - 1, false),
        "/cvm/ns/ring_slots/16383");

    EXPECT_EQ(cvm::PartitionOpLogFencePrefix("ns"), "/cvm/ns/oplog_fence/");
    EXPECT_EQ(cvm::PartitionOpLogFenceKey("ns", 7), "/cvm/ns/oplog_fence/7");
    EXPECT_EQ(cvm::PartitionOpLogFenceValue("owner", 5), "owner|5");
    EXPECT_EQ(cvm::PartitionOpLogFenceValue("", 0), "|0");
    EXPECT_EQ(cvm::PartitionStandbyProgressKey("ns", 7, "m1"),
              "/cvm/ns/standby_progress/7/m1");
    EXPECT_EQ(cvm::PartitionStandbyStalledKey("ns", 7, "m1"),
              "/cvm/ns/standby_stalled/7/m1");
    EXPECT_EQ(cvm::PartitionReplayWorkerKey("ns", "m1"),
              "/cvm/ns/replay_workers/m1");
    EXPECT_EQ(cvm::PartitionSnapshotTriggerPrefix("ns"),
              "/cvm/ns/snapshot_triggers/");
    EXPECT_EQ(cvm::PartitionSnapshotByteTriggerKey("ns", 7),
              "/cvm/ns/snapshot_triggers/7/bytes");
    EXPECT_EQ(cvm::PartitionSnapshotGapKey("ns", 7, "m1"),
              "/cvm/ns/snapshot_triggers/7/gap/m1");
    EXPECT_EQ(cvm::PartitionSnapshotJobPrefix("ns"), "/cvm/ns/snapshot_jobs/");
    EXPECT_EQ(cvm::PartitionSnapshotJobKey("ns", 7), "/cvm/ns/snapshot_jobs/7");
    EXPECT_EQ(cvm::PartitionObjectEstimateKey("ns", 7),
              "/cvm/ns/partition_object_estimate/7");
    EXPECT_EQ(cvm::PartitionObjectEstimateKey("ns", 7, false),
              "/cvm/ns/rank_object_estimate/7");
    EXPECT_EQ(cvm::PartitionReadyPrefix("ns"), "/cvm/ns/partition_ready/");
    EXPECT_EQ(cvm::PartitionReadyPrefix("ns", false), "/cvm/ns/rank_ready/");
    EXPECT_EQ(cvm::PartitionReadyKey("ns", 7), "/cvm/ns/partition_ready/7");
    EXPECT_EQ(cvm::PartitionReadyKey("ns", 7, false), "/cvm/ns/rank_ready/7");
}

TEST(CvmPartitionLogicTest, AssignmentKeyParserAcceptsPaddedAndUnpaddedIds) {
    const auto prefix = cvm::AssignmentPrefix("ns");
    uint32_t id = 99;
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey("/cvm/ns/partitions/0000",
                                                 prefix, id));
    EXPECT_EQ(id, 0u);
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey("/cvm/ns/partitions/1023",
                                                 prefix, id));
    EXPECT_EQ(id, 1023u);
    EXPECT_TRUE(
        cvm::ParsePartitionAssignmentKey("/cvm/ns/partitions/7", prefix, id));
    EXPECT_EQ(id, 7u);
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey("/cvm/ns/partitions/00007",
                                                 prefix, id));
    EXPECT_EQ(id, 7u);

    const auto legacy_prefix = cvm::AssignmentPrefix("ns", false);
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey("/cvm/ns/ring_slots/16383",
                                                 legacy_prefix, id, false));
    EXPECT_EQ(id, 16383u);
}

TEST(CvmPartitionLogicTest, AssignmentKeyParserRejectsMalformedKeys) {
    const auto prefix = cvm::AssignmentPrefix("ns");
    uint32_t id = 99;
    for (const char* key :
         {"/cvm/ns/partitions/", "/cvm/ns/partitions/1024",
          "/cvm/ns/partitions/000000", "/cvm/ns/partitions/001a",
          "/cvm/ns/partitions/00 1", "/cvm/ns/partitions/-1",
          "/cvm/other/partitions/0001", "0001",
          "/cvm/ns/partitions/16383"}) {
        SCOPED_TRACE(key);
        EXPECT_FALSE(cvm::ParsePartitionAssignmentKey(key, prefix, id));
    }
    EXPECT_EQ(id, 99u);  // untouched by every rejection

    EXPECT_FALSE(cvm::ParsePartitionAssignmentKey(
        "/cvm/ns/ring_slots/16384", cvm::AssignmentPrefix("ns", false), id,
        false));
    EXPECT_EQ(id, 99u);
}

// ---------------------------------------------------------------------------
// cvm_types.h
// ---------------------------------------------------------------------------

TEST(CvmPartitionLogicTest, LayoutValidityFollowsTheFixedAndLegacySchemas) {
    EXPECT_TRUE(PartitionLayout{}.fixed_partitions());
    EXPECT_TRUE(PartitionLayout{}.valid());
    EXPECT_EQ(PartitionLayout{}.assignment_count(), cvm::kPartitionCount);

    const PartitionLayout unknown_schema{2, 1024, 0, 0, 0};
    EXPECT_FALSE(unknown_schema.fixed_partitions());
    EXPECT_FALSE(unknown_schema.valid());

    const PartitionLayout short_fixed{1, 1023, 0, 0, 0};
    EXPECT_FALSE(short_fixed.valid());
    EXPECT_EQ(short_fixed.assignment_count(), 1023u);

    const PartitionLayout legacy{0, 0, 1, 2, cvm::kLegacyHashPartitionCount};
    EXPECT_FALSE(legacy.fixed_partitions());
    EXPECT_TRUE(legacy.valid());
    EXPECT_EQ(legacy.assignment_count(), 2u);

    for (const auto& invalid :
         {PartitionLayout{0, 1, 1, 2, 16384},    // partition_count must be 0
          PartitionLayout{0, 0, 0, 2, 16384},    // no legacy primaries
          PartitionLayout{0, 0, 1, 0, 16384},    // no legacy ranks
          PartitionLayout{0, 0, 1, 3, 2},        // more ranks than hash slots
          PartitionLayout{0, 0, 1, 2, 32768},    // hash domain too wide
          PartitionLayout{0, 0, 1, 2, 3},        // hash domain not a power of 2
          PartitionLayout{0, 0, 1, 2, 0},        // ranks exceed the empty domain
          PartitionLayout{2, 0, 1, 2, 16384}}) {  // unknown schema version
        SCOPED_TRACE(::testing::Message()
                     << invalid.schema_version << "/"
                     << invalid.partition_count << "/"
                     << invalid.legacy_primary_count << "/"
                     << invalid.legacy_rank_count << "/"
                     << invalid.legacy_hash_partition_count);
        EXPECT_FALSE(invalid.valid());
    }
    EXPECT_TRUE((PartitionLayout{0, 0, 1, 1, 1}).valid());
    EXPECT_TRUE((PartitionLayout{0, 0, 1, 16384, 16384}).valid());

    const PartitionLayout fixed{};
    EXPECT_EQ(fixed, (PartitionLayout{1, 1024, 0, 0, 0}));
    EXPECT_NE(fixed, (PartitionLayout{1, 1024, 0, 0, 1}));
    EXPECT_NE(fixed, (PartitionLayout{1, 1024, 0, 1, 0}));
}

TEST(CvmPartitionLogicTest, RouteTableLayoutValidityMirrorsThePersistedLayout) {
    cvm::RouteTable table;
    EXPECT_TRUE(table.fixed_partitions());
    EXPECT_TRUE(table.valid_layout());

    table.partition_count = 1023;
    EXPECT_FALSE(table.valid_layout());
    table.partition_count = cvm::kPartitionCount;
    table.legacy_hash_partition_count = cvm::kLegacyHashPartitionCount;
    EXPECT_FALSE(table.valid_layout());

    cvm::RouteTable legacy;
    legacy.schema_version = 0;
    legacy.partition_count = 2;
    legacy.legacy_hash_partition_count = cvm::kLegacyHashPartitionCount;
    EXPECT_FALSE(legacy.fixed_partitions());
    EXPECT_TRUE(legacy.valid_layout());

    for (const auto& [count, hash] :
         std::vector<std::pair<uint32_t, uint32_t>>{
             {0, 16384}, {2, 0}, {3, 2}, {2, 3}, {2, 32768}}) {
        SCOPED_TRACE(::testing::Message() << count << "/" << hash);
        legacy.partition_count = count;
        legacy.legacy_hash_partition_count = hash;
        EXPECT_FALSE(legacy.valid_layout());
    }

    legacy.schema_version = 2;
    legacy.partition_count = 2;
    legacy.legacy_hash_partition_count = cvm::kLegacyHashPartitionCount;
    EXPECT_FALSE(legacy.valid_layout());
}

TEST(CvmPartitionLogicTest, RouteContentComparisonIgnoresTheVersionOnly) {
    cvm::RouteTable a;
    a.entries.push_back({1, "owner", "addr", 7, 0, ""});
    cvm::RouteTable b = a;
    EXPECT_TRUE(cvm::SameRouteContent(a, b));

    b.version = 42;  // the publication version is not content
    EXPECT_TRUE(cvm::SameRouteContent(a, b));

    b = a;
    b.partition_count = 2;
    EXPECT_FALSE(cvm::SameRouteContent(a, b));
    b = a;
    b.legacy_hash_partition_count = cvm::kLegacyHashPartitionCount;
    EXPECT_FALSE(cvm::SameRouteContent(a, b));
    b = a;
    b.schema_version = 0;
    EXPECT_FALSE(cvm::SameRouteContent(a, b));

    b = a;
    b.entries[0].partition_id = 2;
    EXPECT_FALSE(cvm::SameRouteContent(a, b));
    b = a;
    b.entries[0].owner_id = "other";
    EXPECT_FALSE(cvm::SameRouteContent(a, b));
    b = a;
    b.entries[0].owner_address = "other:1";
    EXPECT_FALSE(cvm::SameRouteContent(a, b));
    b = a;
    b.entries[0].epoch = 8;
    EXPECT_FALSE(cvm::SameRouteContent(a, b));
    b = a;
    b.entries[0].state = 1;
    EXPECT_FALSE(cvm::SameRouteContent(a, b));
    b = a;
    b.entries[0].migrating_to_address = "m:1";
    EXPECT_FALSE(cvm::SameRouteContent(a, b));
    b = a;
    b.entries.push_back(a.entries[0]);  // order and multiplicity are content
    EXPECT_FALSE(cvm::SameRouteContent(a, b));
}

TEST(CvmPartitionLogicTest, MemberLivenessAndOrderingUseIdAndRevision) {
    cvm::MasterRegistration a;
    a.master_id = "a";
    a.create_revision = 5;
    cvm::MasterRegistration b;
    b.master_id = "b";
    b.create_revision = 5;
    EXPECT_TRUE(cvm::MasterRegistrationLess(a, b));
    EXPECT_FALSE(cvm::MasterRegistrationLess(b, a));
    EXPECT_FALSE(cvm::MasterRegistrationLess(a, a));
    b.create_revision = 6;
    EXPECT_TRUE(cvm::MasterRegistrationLess(a, b));

    const std::vector<cvm::MasterRegistration> members = {a, b};
    EXPECT_TRUE(cvm::IsMemberAlive(members, "a"));
    EXPECT_TRUE(cvm::IsMemberAlive(members, "b"));
    EXPECT_FALSE(cvm::IsMemberAlive(members, "c"));
    EXPECT_FALSE(cvm::IsMemberAlive({}, "a"));
}

TEST(CvmPartitionLogicTest, EnumsAndConstantsAreStableAcrossLanguages) {
    EXPECT_EQ(static_cast<int32_t>(cvm::PartitionState::kStable), 0);
    EXPECT_EQ(static_cast<int32_t>(cvm::PartitionState::kMigrating), 1);
    EXPECT_EQ(static_cast<int32_t>(cvm::MasterRole::kPrimary), 0);
    EXPECT_EQ(static_cast<int32_t>(cvm::MasterRole::kStandby), 1);
    EXPECT_EQ(cvm::kPartitionCount, 1024);
    EXPECT_EQ(cvm::kLegacyHashPartitionCount, 16384);
    EXPECT_EQ(cvm::kPartitionLayoutVersion, 1u);

    const cvm::CvmWriteFence fence{};
    EXPECT_TRUE(fence.master_id.empty());
    EXPECT_EQ(fence.term, 0);
    EXPECT_TRUE(fence.fixed_partitions);
    EXPECT_EQ(fence.leader_revision, 0);
}

// ---------------------------------------------------------------------------
// partition_hash.h
// ---------------------------------------------------------------------------

TEST(CvmPartitionLogicTest, KeyHashScopesNonDefaultTenantsWithANullSeparator) {
    Crc32c plain;
    plain.Extend("alpha", 5);
    EXPECT_EQ(cvm::KeyHash(TenantId::Default(), "alpha"), plain.Final());
    // A TenantId built from the literal "default" is the default tenant.
    EXPECT_EQ(cvm::KeyHash(TenantId("default"), "alpha"), plain.Final());
    EXPECT_EQ(cvm::KeyHash(TenantId(), "alpha"), plain.Final());

    const TenantId tenant("tenant-a");
    std::string scoped = "tenant-a";
    scoped.push_back('\0');
    scoped += "alpha";
    EXPECT_EQ(cvm::KeyHash(tenant, "alpha"),
              Crc32cValue(scoped.data(), scoped.size()));
    // The separator is hashed, so the same bytes under the default tenant
    // hash identically.
    EXPECT_EQ(cvm::KeyHash(TenantId::Default(), scoped),
              cvm::KeyHash(tenant, "alpha"));
    EXPECT_NE(cvm::KeyHash(tenant, "alpha"),
              cvm::KeyHash(TenantId("tenant-b"), "alpha"));
}

TEST(CvmPartitionLogicTest, FixedPartitionIdIsTheLowTenBitsOfTheHash) {
    const TenantId tenant("tenant-a");
    const std::vector<std::string> keys = {"alpha", "", "path/key",
                                           std::string("a\0b", 3)};
    for (const std::string& key : keys) {
        const auto hash = cvm::KeyHash(tenant, key);
        EXPECT_LT(cvm::KeyToPartitionId(tenant, key), cvm::kPartitionCount);
        EXPECT_EQ(cvm::KeyToPartitionId(tenant, key),
                  hash & (cvm::kPartitionCount - 1));
    }
    // CRC-32C of no bytes is zero.
    EXPECT_EQ(cvm::KeyToPartitionId(TenantId::Default(), ""), 0);

    std::set<uint16_t> seen;
    for (int i = 0; i < 4096; ++i) {
        const auto id = cvm::KeyToPartitionId(TenantId::Default(),
                                              "key-" + std::to_string(i));
        ASSERT_LT(id, cvm::kPartitionCount);
        seen.insert(id);
    }
    EXPECT_GT(seen.size(), 900u);  // 4096 keys spread over 1024 partitions
}

// ---------------------------------------------------------------------------
// legacy_partition_layout.h
// ---------------------------------------------------------------------------

TEST(CvmPartitionLogicTest, LegacyLayoutIsOptInThroughTheEnvironment) {
    ScopedEnvVar env(cvm::kLegacySubmasterLayoutEnv);
    EXPECT_FALSE(cvm::LegacySubmasterLayoutEnabled());
    for (const char* value : {"1", "0", "true", "", "01", " 1"}) {
        env.Set(value);
        SCOPED_TRACE(value);
        EXPECT_EQ(cvm::LegacySubmasterLayoutEnabled(),
                  std::string_view(value) == "1");
    }
}

TEST(CvmPartitionLogicTest, LegacySlotCountParserAcceptsOnlyPowersOfTwo) {
    uint16_t parsed = 7;
    EXPECT_FALSE(cvm::ParseLegacyPartitionCount(nullptr, &parsed));
    EXPECT_FALSE(cvm::ParseLegacyPartitionCount("", &parsed));
    EXPECT_FALSE(cvm::ParseLegacyPartitionCount("1024", nullptr));
    for (const char* invalid :
         {"0", "3", "12", "16385", "32768", "65536", "1024x", " 1024",
          "1024 ", "+1024", "-1024", "0x400", "4294967296",
          "99999999999999999999", "1.5", "abc"}) {
        SCOPED_TRACE(invalid);
        EXPECT_FALSE(cvm::ParseLegacyPartitionCount(invalid, &parsed));
    }
    EXPECT_EQ(parsed, 7);  // untouched by every rejection

    for (const auto& [text, expected] :
         std::vector<std::pair<const char*, uint16_t>>{
             {"1", 1}, {"2", 2}, {"1024", 1024}, {"16384", 16384},
             {"0002", 2}}) {
        SCOPED_TRACE(text);
        ASSERT_TRUE(cvm::ParseLegacyPartitionCount(text, &parsed));
        EXPECT_EQ(parsed, expected);
    }
}

TEST(CvmPartitionLogicTest, LegacySlotMappingUsesTheLowBitsOfTheHash) {
    if (LegacySlotCountOverridden()) {
        GTEST_SKIP()
            << "MC_STORE_PARTITION_SLOT_COUNT overrides the slot count";
    }
    const uint32_t total = cvm::LegacyPartitionCount();
    EXPECT_EQ(total, cvm::kLegacyHashPartitionCount);
    EXPECT_EQ(total & (total - 1), 0u);
    EXPECT_EQ(cvm::LegacyPartitionOf(0), 0);
    EXPECT_EQ(cvm::LegacyPartitionOf(total - 1), total - 1);
    EXPECT_EQ(cvm::LegacyPartitionOf(total), 0);
    EXPECT_EQ(cvm::LegacyPartitionOf(total + 5), 5);
    EXPECT_EQ(cvm::LegacyPartitionOf(0xFFFFFFFFu), 0xFFFFFFFFu & (total - 1));

    const TenantId tenant("tenant-a");
    for (const std::string key : {"alpha", "", "path/key"}) {
        EXPECT_EQ(cvm::KeyToLegacyPartitionId(tenant, key),
                  cvm::LegacyPartitionOf(cvm::KeyHash(tenant, key)));
        EXPECT_EQ(cvm::KeyToLegacyPartitionId(TenantId::Default(), key),
                  cvm::LegacyPartitionOf(
                      cvm::KeyHash(TenantId::Default(), key)));
    }
}

TEST(CvmPartitionLogicTest, VNodePositionsAreStableAndLittleEndian) {
    if (LegacySlotCountOverridden()) {
        GTEST_SKIP()
            << "MC_STORE_PARTITION_SLOT_COUNT overrides the slot count";
    }
    const uint32_t total = cvm::LegacyPartitionCount();
    for (const std::string& id : {"m1", "submaster-0"}) {
        for (const uint16_t vnode :
             {uint16_t{0}, uint16_t{1}, uint16_t{255}, uint16_t{256},
              uint16_t{4095}}) {
            Crc32c crc;
            crc.Extend(id.data(), id.size());
            const char bytes[2] = {static_cast<char>(vnode & 0xFFu),
                                   static_cast<char>((vnode >> 8) & 0xFFu)};
            crc.Extend(bytes, sizeof(bytes));
            const auto expected =
                static_cast<uint16_t>(crc.Final() & (total - 1));
            EXPECT_EQ(cvm::VNodePosition(id, vnode), expected)
                << id << "/" << vnode;
            EXPECT_LT(cvm::VNodePosition(id, vnode), total);
        }
    }
}

TEST(CvmPartitionLogicTest, LegacyRingPartitionsEverySlotExactlyOnce) {
    if (LegacySlotCountOverridden()) {
        GTEST_SKIP()
            << "MC_STORE_PARTITION_SLOT_COUNT overrides the slot count";
    }
    const uint32_t total = cvm::LegacyPartitionCount();
    const std::vector<std::string> ids = {"a", "b", "c"};
    std::vector<uint32_t> owner_count(total, 0);
    std::vector<std::string> owner(total);
    for (const auto& id : ids) {
        const auto owned = cvm::ResolveLegacyPartitionsOnRing(ids, id);
        ASSERT_FALSE(owned.empty());
        ASSERT_TRUE(std::is_sorted(owned.begin(), owned.end()));
        for (const auto slot : owned) {
            ASSERT_LT(slot, total);
            ++owner_count[slot];
            owner[slot] = id;
            EXPECT_EQ(cvm::ResolveLegacyPartitionOwnerOnRing(ids, slot), id)
                << slot;
        }
    }
    EXPECT_TRUE(std::all_of(owner_count.begin(), owner_count.end(),
                            [](uint32_t n) { return n == 1; }));

    uint32_t max_position = 0;
    for (const auto& id : ids) {
        for (uint16_t vnode = 0; vnode < cvm::kVnodeCount; ++vnode) {
            max_position = std::max<uint32_t>(max_position,
                                              cvm::VNodePosition(id, vnode));
        }
    }
    if (max_position < total - 1) {
        // Slots above the last virtual node wrap to the first one on the ring.
        const auto last = static_cast<uint16_t>(total - 1);
        EXPECT_EQ(cvm::ResolveLegacyPartitionOwnerOnRing(ids, last), owner[0]);
    }

    EXPECT_TRUE(cvm::ResolveLegacyPartitionsOnRing({}, "a").empty());
    EXPECT_TRUE(cvm::ResolveLegacyPartitionsOnRing(ids, "missing").empty());
    EXPECT_TRUE(cvm::ResolveLegacyPartitionOwnerOnRing({}, 0).empty());
    EXPECT_EQ(cvm::ResolveLegacyPartitionOwnerOnRing({"solo"}, 12345), "solo");
    const auto all = cvm::ResolveLegacyPartitionsOnRing({"solo"}, "solo");
    ASSERT_EQ(all.size(), total);
    EXPECT_EQ(all.front(), 0);
    EXPECT_EQ(all.back(), total - 1);
}

TEST(CvmPartitionLogicTest, LegacyRingMovesOnlySlotsOfTheChangedMember) {
    if (LegacySlotCountOverridden()) {
        GTEST_SKIP()
            << "MC_STORE_PARTITION_SLOT_COUNT overrides the slot count";
    }
    const auto owners = [](const std::vector<std::string>& ids) {
        std::vector<std::string> owner(cvm::LegacyPartitionCount());
        for (uint32_t slot = 0; slot < owner.size(); ++slot) {
            owner[slot] = cvm::ResolveLegacyPartitionOwnerOnRing(
                ids, static_cast<uint16_t>(slot));
        }
        return owner;
    };
    const std::vector<std::string> two = {"a", "b"};
    const std::vector<std::string> three = {"a", "b", "c"};
    const auto owner2 = owners(two);
    const auto owner3 = owners(three);

    size_t moved = 0;
    for (uint32_t slot = 0; slot < owner2.size(); ++slot) {
        if (owner2[slot] == owner3[slot]) continue;
        ++moved;
        // Adding "c" only takes slots away from the existing members.
        EXPECT_EQ(owner3[slot], "c") << slot;
    }
    EXPECT_GT(moved, 0u);
    EXPECT_LT(moved, owner2.size() / 2);

    // Removing "c" leaves every other slot with its previous owner.
    for (uint32_t slot = 0; slot < owner2.size(); ++slot) {
        if (owner3[slot] != "c") {
            EXPECT_EQ(owner2[slot], owner3[slot]) << slot;
        }
    }
}

TEST(CvmPartitionLogicTest, LegacyRankRangesAreContiguousAndDefensive) {
    if (LegacySlotCountOverridden()) {
        GTEST_SKIP()
            << "MC_STORE_PARTITION_SLOT_COUNT overrides the slot count";
    }
    const uint32_t total = cvm::LegacyPartitionCount();
    for (const uint32_t groups : {1u, 2u, 3u, 5u, 1024u, total}) {
        uint32_t next = 0;
        for (uint32_t rank = 0; rank < groups; ++rank) {
            const auto slots = cvm::LegacyPartitionsForRank(rank, groups);
            ASSERT_FALSE(slots.empty()) << groups << "/" << rank;
            for (const auto slot : slots) {
                ASSERT_EQ(slot, next) << groups << "/" << rank;
                ASSERT_EQ(cvm::LegacyPartitionToRank(slot, groups), rank);
                ++next;
            }
        }
        EXPECT_EQ(next, total) << groups;
    }
    EXPECT_TRUE(cvm::LegacyPartitionsForRank(0, 0).empty());
    EXPECT_TRUE(cvm::LegacyPartitionsForRank(3, 3).empty());
    EXPECT_TRUE(cvm::LegacyPartitionsForRank(4, 3).empty());
    EXPECT_EQ(cvm::LegacyPartitionToRank(0, 1), 0u);
    EXPECT_EQ(cvm::LegacyPartitionToRank(total - 1, 1), 0u);
}

TEST(CvmPartitionLogicTest,
     LegacyPrimaryIdsAreEarliestRegisteredUniqueMembers) {
    const auto member = [](const std::string& id, int64_t revision) {
        cvm::MasterRegistration m;
        m.master_id = id;
        m.create_revision = revision;
        return m;
    };
    const std::vector<cvm::MasterRegistration> members = {
        member("b", 2), member("a", 1), member("a", 3), member("", 0),
        member("c", 4)};

    EXPECT_TRUE(cvm::LegacyPrimaryIds({}, 2).empty());
    EXPECT_TRUE(cvm::LegacyPrimaryIds(members, 0).empty());
    EXPECT_EQ(cvm::LegacyPrimaryIds(members, 1),
              (std::vector<std::string>{"a"}));
    EXPECT_EQ(cvm::LegacyPrimaryIds(members, 2),
              (std::vector<std::string>{"a", "b"}));
    EXPECT_EQ(cvm::LegacyPrimaryIds(members, 9),
              (std::vector<std::string>{"a", "b", "c"}));
}

}  // namespace
}  // namespace mooncake::test
