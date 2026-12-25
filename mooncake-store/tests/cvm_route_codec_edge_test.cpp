// Edge-case unit tests for the pure parts of the CVM route table codec and of
// PartitionRouter: layout and entry validation, boundary ids, sparse tables,
// the legacy rank mapping and the deduplicated address set. No etcd, master
// process, Transfer Engine or clock is needed.

#include "partition/partition_router.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <optional>
#include <string>
#include <vector>

#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "cvm/legacy_partition_layout.h"
#include "cvm/partition_hash.h"

namespace mooncake::test {
namespace {

using cvm::EtcdViewStore;
using mooncake::ErrorCode;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

cvm::RouteEntry MakeEntry(uint32_t id, const std::string& owner_id,
                          const std::string& address) {
    return {id, owner_id, address, 1,
            static_cast<int32_t>(cvm::PartitionState::kStable), {}};
}

class ScopedLegacyLayoutEnv {
   public:
    ScopedLegacyLayoutEnv() {
        if (const char* value = std::getenv(cvm::kLegacySubmasterLayoutEnv)) {
            original_ = value;
        }
        Set(nullptr);
    }

    ~ScopedLegacyLayoutEnv() {
        Set(original_.has_value() ? original_->c_str() : nullptr);
    }

    ScopedLegacyLayoutEnv(const ScopedLegacyLayoutEnv&) = delete;
    ScopedLegacyLayoutEnv& operator=(const ScopedLegacyLayoutEnv&) = delete;

    void Set(const char* value) {
        if (value == nullptr) {
            ::unsetenv(cvm::kLegacySubmasterLayoutEnv);
        } else {
            ::setenv(cvm::kLegacySubmasterLayoutEnv, value, 1);
        }
    }

   private:
    std::optional<std::string> original_;
};

// The CRC32C based hash is deterministic, so the search for a key that lands
// on a wanted partition always terminates for a reachable id.
std::string KeyForPartition(const TenantId& tenant, uint16_t wanted) {
    for (uint32_t i = 0; i < (1u << 20); ++i) {
        std::string key = "edge-fixed-" + std::to_string(i);
        if (cvm::KeyToPartitionId(tenant, key) == wanted) {
            return key;
        }
    }
    return {};
}

std::string KeyForLegacySlot(const TenantId& tenant, uint16_t wanted) {
    for (uint32_t i = 0; i < (1u << 20); ++i) {
        std::string key = "edge-legacy-" + std::to_string(i);
        if (cvm::KeyToLegacyPartitionId(tenant, key) == wanted) {
            return key;
        }
    }
    return {};
}

// A byte that is not a valid UTF-8 lead byte: the JSON writer of the
// reflection codec throws on it instead of emitting a record.
std::string InvalidUtf8Id() {
    std::string value = "m";
    value.push_back(static_cast<char>(0xFF));
    return value;
}

// ---------------------------------------------------------------------------
// PartitionRouter
// ---------------------------------------------------------------------------

TEST(CvmRouteCodecEdgeTest, FreshRouterHasNoRoutes) {
    const TenantId tenant("tenant-a");
    partition::PartitionRouter router;
    EXPECT_FALSE(router.UsesLegacyLayout());
    EXPECT_EQ(router.Size(), 0u);
    EXPECT_TRUE(router.GetAllPrimaryAddresses().empty());
    EXPECT_FALSE(router.ResolveSubmaster(0).has_value());
    EXPECT_FALSE(router.ResolveSubmasterQuiet(0).has_value());

    // Route() still reports the routing id of a miss.
    uint16_t routed = 0xFFFF;
    EXPECT_FALSE(router.Route(tenant, "k", &routed).has_value());
    EXPECT_EQ(routed, cvm::KeyToPartitionId(tenant, "k"));
    EXPECT_FALSE(router.Route(tenant, "k").has_value());

    // Clearing an empty router keeps it empty.
    router.Clear();
    EXPECT_EQ(router.Size(), 0u);
    EXPECT_TRUE(router.GetAllPrimaryAddresses().empty());
}

TEST(CvmRouteCodecEdgeTest, EmptyTablesLoadWithoutAnyRoute) {
    partition::PartitionRouter router;
    cvm::RouteTable empty;
    ASSERT_EQ(router.LoadRouteTable(empty), ErrorCode::OK);
    EXPECT_FALSE(router.UsesLegacyLayout());
    EXPECT_EQ(router.Size(), 0u);
    EXPECT_TRUE(router.GetAllPrimaryAddresses().empty());
    EXPECT_FALSE(router.ResolveSubmaster(0).has_value());
    EXPECT_FALSE(
        router.ResolveSubmaster(cvm::kPartitionCount - 1).has_value());

    // A legacy table without entries maps every slot to a rank that has no
    // owner.
    ScopedLegacyLayoutEnv env;
    env.Set("1");
    const uint32_t slots = cvm::LegacyPartitionCount();
    const uint32_t groups = std::min<uint32_t>(2, slots);
    cvm::RouteTable legacy;
    legacy.schema_version = 0;
    legacy.partition_count = groups;
    legacy.legacy_hash_partition_count = slots;
    ASSERT_EQ(router.LoadRouteTable(legacy), ErrorCode::OK);
    EXPECT_TRUE(router.UsesLegacyLayout());
    EXPECT_EQ(router.Size(), 0u);
    const auto last_slot = static_cast<uint16_t>(slots - 1);
    EXPECT_FALSE(router.ResolveSubmaster(0).has_value());
    EXPECT_FALSE(router.ResolveSubmasterQuiet(last_slot).has_value());
    EXPECT_TRUE(router.GetAllPrimaryAddresses().empty());
}

TEST(CvmRouteCodecEdgeTest, SparseFixedTableResolvesOnlyInstalledPartitions) {
    const TenantId tenant("tenant-a");
    cvm::RouteTable table;
    table.entries = {MakeEntry(0, "m0", "a:0"), MakeEntry(511, "m1", "a:1"),
                     MakeEntry(cvm::kPartitionCount - 1, "m2", "a:2")};
    partition::PartitionRouter router;
    ASSERT_EQ(router.LoadRouteTable(table), ErrorCode::OK);
    EXPECT_FALSE(router.UsesLegacyLayout());
    EXPECT_EQ(router.Size(), 3u);

    // Installed ids resolve to the inlined address, not to the owner id.
    EXPECT_EQ(router.ResolveSubmaster(0), "a:0");
    EXPECT_EQ(router.ResolveSubmaster(511), "a:1");
    EXPECT_EQ(router.ResolveSubmaster(cvm::kPartitionCount - 1), "a:2");
    EXPECT_EQ(router.ResolveSubmasterQuiet(0), "a:0");

    // Uninstalled ids and ids outside the layout have no submaster.
    EXPECT_FALSE(router.ResolveSubmaster(1).has_value());
    EXPECT_FALSE(router.ResolveSubmasterQuiet(510).has_value());
    EXPECT_FALSE(router.ResolveSubmasterQuiet(512).has_value());
    EXPECT_FALSE(router.ResolveSubmaster(cvm::kPartitionCount).has_value());
    EXPECT_FALSE(router.ResolveSubmasterQuiet(65535).has_value());
    EXPECT_EQ(router.GetAllPrimaryAddresses(),
              (std::vector<std::string>{"a:0", "a:1", "a:2"}));

    // A key that hashes to an uninstalled partition has no submaster, but
    // the routing id is still reported.
    const std::string miss_key = KeyForPartition(tenant, 1);
    const std::string hit_key = KeyForPartition(tenant, 511);
    ASSERT_FALSE(miss_key.empty());
    ASSERT_FALSE(hit_key.empty());
    uint16_t routed = 0xFFFF;
    EXPECT_FALSE(router.Route(tenant, miss_key, &routed).has_value());
    EXPECT_EQ(routed, 1);
    EXPECT_EQ(router.Route(tenant, hit_key, &routed), "a:1");
    EXPECT_EQ(routed, 511);
}

TEST(CvmRouteCodecEdgeTest, RejectsFixedLayoutsThatAreNotTheFixedLayout) {
    cvm::RouteTable table;
    table.entries = {MakeEntry(0, "m0", "a:0")};
    partition::PartitionRouter router;
    ASSERT_EQ(router.LoadRouteTable(table), ErrorCode::OK);

    cvm::RouteTable too_many = table;
    too_many.partition_count = cvm::kPartitionCount + 1;
    EXPECT_EQ(router.LoadRouteTable(too_many), ErrorCode::INVALID_PARAMS);

    cvm::RouteTable none = table;
    none.partition_count = 0;
    EXPECT_EQ(router.LoadRouteTable(none), ErrorCode::INVALID_PARAMS);

    // A fixed schema cannot carry a legacy slot count.
    cvm::RouteTable with_slot_count = table;
    with_slot_count.legacy_hash_partition_count =
        cvm::kLegacyHashPartitionCount;
    EXPECT_EQ(router.LoadRouteTable(with_slot_count),
              ErrorCode::INVALID_PARAMS);

    cvm::RouteTable unknown_schema = table;
    unknown_schema.schema_version = 2;
    EXPECT_EQ(router.LoadRouteTable(unknown_schema),
              ErrorCode::INVALID_PARAMS);

    // The installed table survives every rejection.
    EXPECT_FALSE(router.UsesLegacyLayout());
    EXPECT_EQ(router.Size(), 1u);
    EXPECT_EQ(router.ResolveSubmaster(0), "a:0");
    EXPECT_EQ(router.GetAllPrimaryAddresses(),
              (std::vector<std::string>{"a:0"}));
}

TEST(CvmRouteCodecEdgeTest, RejectsLegacyLayoutsThatCannotBeInstalled) {
    ScopedLegacyLayoutEnv env;
    env.Set("1");
    const uint32_t slots = cvm::LegacyPartitionCount();
    if (slots < 4) {
        GTEST_SKIP() << "the legacy slot count is too small for two groups";
    }

    partition::PartitionRouter router;
    cvm::RouteTable base;
    base.schema_version = 0;
    base.partition_count = 2;
    base.legacy_hash_partition_count = slots;
    base.entries = {MakeEntry(0, "m0", "a:0")};
    ASSERT_EQ(router.LoadRouteTable(base), ErrorCode::OK);
    EXPECT_TRUE(router.UsesLegacyLayout());

    // Layouts that are invalid on their own, before the process slot count is
    // even compared.
    cvm::RouteTable too_many_ranks = base;
    too_many_ranks.partition_count = slots + 1;
    EXPECT_EQ(router.LoadRouteTable(too_many_ranks),
              ErrorCode::INVALID_PARAMS);

    cvm::RouteTable no_ranks = base;
    no_ranks.partition_count = 0;
    EXPECT_EQ(router.LoadRouteTable(no_ranks), ErrorCode::INVALID_PARAMS);

    cvm::RouteTable too_many_slots = base;
    too_many_slots.legacy_hash_partition_count =
        cvm::kLegacyHashPartitionCount * 2;
    EXPECT_EQ(router.LoadRouteTable(too_many_slots),
              ErrorCode::INVALID_PARAMS);

    cvm::RouteTable unknown_schema = base;
    unknown_schema.schema_version = 2;
    EXPECT_EQ(router.LoadRouteTable(unknown_schema),
              ErrorCode::INVALID_PARAMS);

    // Entry validation in the legacy layout.
    cvm::RouteTable out_of_range = base;
    out_of_range.entries = {MakeEntry(2, "m2", "a:2")};
    EXPECT_EQ(router.LoadRouteTable(out_of_range), ErrorCode::INVALID_PARAMS);

    cvm::RouteTable duplicate = base;
    duplicate.entries = {MakeEntry(1, "m1", "a:1"), MakeEntry(1, "m2", "a:2")};
    EXPECT_EQ(router.LoadRouteTable(duplicate), ErrorCode::INVALID_PARAMS);

    cvm::RouteTable no_owner = base;
    no_owner.entries = {MakeEntry(0, "", "a:0")};
    EXPECT_EQ(router.LoadRouteTable(no_owner), ErrorCode::INVALID_PARAMS);

    cvm::RouteTable no_address = base;
    no_address.entries = {MakeEntry(0, "m0", "")};
    EXPECT_EQ(router.LoadRouteTable(no_address), ErrorCode::INVALID_PARAMS);

    cvm::RouteTable zero_epoch = base;
    zero_epoch.entries[0].epoch = 0;
    EXPECT_EQ(router.LoadRouteTable(zero_epoch), ErrorCode::INVALID_PARAMS);

    cvm::RouteTable bad_state = base;
    bad_state.entries[0].state = -1;
    EXPECT_EQ(router.LoadRouteTable(bad_state), ErrorCode::INVALID_PARAMS);

    // The installed legacy table survives every rejection: rank 0 still has
    // its owner, rank 1 never got one.
    EXPECT_TRUE(router.UsesLegacyLayout());
    EXPECT_EQ(router.Size(), 1u);
    EXPECT_EQ(router.ResolveSubmaster(0), "a:0");
    EXPECT_FALSE(
        router.ResolveSubmaster(static_cast<uint16_t>(slots - 1)).has_value());
}

TEST(CvmRouteCodecEdgeTest, LegacyRanksPartitionTheSlotDomain) {
    ScopedLegacyLayoutEnv env;
    env.Set("1");
    const uint32_t slots = cvm::LegacyPartitionCount();
    if (slots < 8) {
        GTEST_SKIP() << "the legacy slot count is too small for three groups";
    }
    const uint32_t groups = 3;

    cvm::RouteTable table;
    table.schema_version = 0;
    table.partition_count = groups;
    table.legacy_hash_partition_count = slots;
    table.entries = {MakeEntry(0, "m0", "a:0"), MakeEntry(1, "m1", "a:1"),
                     MakeEntry(2, "m2", "a:2")};
    partition::PartitionRouter router;
    ASSERT_EQ(router.LoadRouteTable(table), ErrorCode::OK);
    EXPECT_TRUE(router.UsesLegacyLayout());
    EXPECT_EQ(router.Size(), 3u);

    // Every slot resolves, to the owner of its rank, and the ranks cover the
    // domain exactly once.
    std::vector<uint32_t> counts(groups, 0);
    for (uint32_t slot = 0; slot < slots; ++slot) {
        const auto owner =
            router.ResolveSubmasterQuiet(static_cast<uint16_t>(slot));
        ASSERT_TRUE(owner.has_value()) << "slot " << slot;
        const auto rank =
            cvm::LegacyPartitionToRank(static_cast<uint16_t>(slot), groups);
        ASSERT_LT(rank, groups);
        EXPECT_EQ(*owner, table.entries[rank].owner_address);
        ++counts[rank];
    }
    for (uint32_t rank = 0; rank < groups; ++rank) {
        EXPECT_EQ(counts[rank],
                  cvm::LegacyPartitionsForRank(rank, groups).size());
        EXPECT_GT(counts[rank], 0u);
    }

    // The first and the last slot belong to the first and the last rank.
    EXPECT_EQ(router.ResolveSubmaster(0), "a:0");
    EXPECT_EQ(router.ResolveSubmaster(static_cast<uint16_t>(slots - 1)),
              "a:2");

    // Ids outside the legacy hash domain have no rank at all.
    EXPECT_FALSE(
        router.ResolveSubmaster(static_cast<uint16_t>(slots)).has_value());
    EXPECT_FALSE(router.ResolveSubmasterQuiet(65535).has_value());

    // With the default slot count the rank boundaries are ceil(r * S / G).
    if (slots == cvm::kLegacyHashPartitionCount) {
        EXPECT_EQ(router.ResolveSubmaster(5461), "a:0");
        EXPECT_EQ(router.ResolveSubmaster(5462), "a:1");
        EXPECT_EQ(router.ResolveSubmaster(10922), "a:1");
        EXPECT_EQ(router.ResolveSubmaster(10923), "a:2");
    }
}

TEST(CvmRouteCodecEdgeTest, SparseLegacyTableRoutesSlotsThroughRanks) {
    ScopedLegacyLayoutEnv env;
    env.Set("1");
    const uint32_t slots = cvm::LegacyPartitionCount();
    if (slots < 4) {
        GTEST_SKIP() << "the legacy slot count is too small for two groups";
    }
    const TenantId tenant("tenant-a");

    // Only rank 1 has an owner, and it is migrating.
    cvm::RouteTable legacy;
    legacy.schema_version = 0;
    legacy.partition_count = 2;
    legacy.legacy_hash_partition_count = slots;
    auto rank1 = MakeEntry(1, "m1", "a:1");
    rank1.state = static_cast<int32_t>(cvm::PartitionState::kMigrating);
    rank1.migrating_to_address = "t:9";
    legacy.entries = {rank1};
    partition::PartitionRouter router;
    ASSERT_EQ(router.LoadRouteTable(legacy), ErrorCode::OK);
    EXPECT_TRUE(router.UsesLegacyLayout());
    EXPECT_EQ(router.Size(), 1u);
    EXPECT_EQ(router.GetAllPrimaryAddresses(),
              (std::vector<std::string>{"a:1", "t:9"}));

    // Rank 0 has no owner, rank 1 does.
    EXPECT_FALSE(router.ResolveSubmaster(0).has_value());
    EXPECT_FALSE(router.ResolveSubmasterQuiet(0).has_value());
    EXPECT_EQ(router.ResolveSubmaster(static_cast<uint16_t>(slots - 1)),
              "a:1");

    // Route() hashes with the legacy slot function and reports the slot, not
    // the rank.
    const std::string low = KeyForLegacySlot(tenant, 0);
    const std::string high =
        KeyForLegacySlot(tenant, static_cast<uint16_t>(slots - 1));
    ASSERT_FALSE(low.empty());
    ASSERT_FALSE(high.empty());
    uint16_t routed = 0xFFFF;
    EXPECT_FALSE(router.Route(tenant, low, &routed).has_value());
    EXPECT_EQ(routed, 0);
    EXPECT_EQ(router.Route(tenant, high, &routed), "a:1");
    EXPECT_EQ(routed, static_cast<uint16_t>(slots - 1));

    // A fixed table over the same router stops remapping slots through ranks
    // and drops the legacy migration target.
    cvm::RouteTable fixed;
    fixed.entries = {MakeEntry(0, "f0", "b:0"), MakeEntry(1, "f1", "b:1")};
    ASSERT_EQ(router.LoadRouteTable(fixed), ErrorCode::OK);
    EXPECT_FALSE(router.UsesLegacyLayout());
    EXPECT_EQ(router.ResolveSubmaster(0), "b:0");
    EXPECT_EQ(router.ResolveSubmaster(1), "b:1");
    EXPECT_FALSE(
        router.ResolveSubmaster(static_cast<uint16_t>(slots - 1)).has_value());
    EXPECT_EQ(router.GetAllPrimaryAddresses(),
              (std::vector<std::string>{"b:0", "b:1"}));

    const std::string fixed_key = KeyForPartition(tenant, 1);
    ASSERT_FALSE(fixed_key.empty());
    EXPECT_EQ(router.Route(tenant, fixed_key, &routed), "b:1");
    EXPECT_EQ(routed, 1);
}

TEST(CvmRouteCodecEdgeTest, PrimaryAddressesAreDeduplicated) {
    cvm::RouteTable table;
    auto e0 = MakeEntry(0, "m0", "a:0");
    e0.state = static_cast<int32_t>(cvm::PartitionState::kMigrating);
    e0.migrating_to_address = "b:1";
    // The same owner address again, with the same migration target on a
    // stable entry.
    auto e1 = MakeEntry(1, "m1", "a:0");
    e1.migrating_to_address = "b:1";
    // A target that is already an owner address.
    auto e2 = MakeEntry(2, "m2", "c:2");
    e2.state = static_cast<int32_t>(cvm::PartitionState::kMigrating);
    e2.migrating_to_address = "a:0";
    auto e3 = MakeEntry(3, "m3", "d:3");
    table.entries = {e0, e1, e2, e3};

    partition::PartitionRouter router;
    ASSERT_EQ(router.LoadRouteTable(table), ErrorCode::OK);
    // Size() counts installed partitions, the address set is deduplicated.
    EXPECT_EQ(router.Size(), 4u);
    EXPECT_EQ(router.GetAllPrimaryAddresses(),
              (std::vector<std::string>{"a:0", "c:2", "d:3", "b:1"}));

    // A migration target never changes routing: the owner still serves.
    EXPECT_EQ(router.ResolveSubmaster(0), "a:0");
    EXPECT_EQ(router.ResolveSubmaster(2), "c:2");
    EXPECT_EQ(router.ResolveSubmaster(3), "d:3");

    router.Clear();
    EXPECT_EQ(router.Size(), 0u);
    EXPECT_TRUE(router.GetAllPrimaryAddresses().empty());
    EXPECT_FALSE(router.ResolveSubmaster(0).has_value());
}

TEST(CvmRouteCodecEdgeTest, RejectsEntriesOutsideTheStateEnumAndKeepsTargets) {
    cvm::RouteTable table;
    auto migrating = MakeEntry(5, "m5", "a:5");
    migrating.state = static_cast<int32_t>(cvm::PartitionState::kMigrating);
    migrating.migrating_to_address = "t:5";
    table.entries = {migrating};
    partition::PartitionRouter router;
    ASSERT_EQ(router.LoadRouteTable(table), ErrorCode::OK);
    const std::vector<std::string> expected{"a:5", "t:5"};
    EXPECT_EQ(router.GetAllPrimaryAddresses(), expected);

    const int32_t bad_states[] = {-1, 2, 7};
    for (const int32_t state : bad_states) {
        cvm::RouteTable invalid = table;
        invalid.entries[0].state = state;
        EXPECT_EQ(router.LoadRouteTable(invalid), ErrorCode::INVALID_PARAMS)
            << "state " << state;
    }

    const uint32_t out_of_range_ids[] = {cvm::kPartitionCount, 65535u,
                                         4294967295u};
    for (const uint32_t id : out_of_range_ids) {
        cvm::RouteTable invalid = table;
        invalid.entries[0].partition_id = id;
        EXPECT_EQ(router.LoadRouteTable(invalid), ErrorCode::INVALID_PARAMS)
            << "partition id " << id;
    }

    // The rejected tables left the installed owners and targets untouched.
    EXPECT_EQ(router.GetAllPrimaryAddresses(), expected);
    EXPECT_EQ(router.Size(), 1u);

    // The largest epoch is a valid epoch.
    cvm::RouteTable max_epoch = table;
    max_epoch.entries[0].epoch = std::numeric_limits<uint64_t>::max();
    ASSERT_EQ(router.LoadRouteTable(max_epoch), ErrorCode::OK);
    EXPECT_EQ(router.ResolveSubmaster(5), "a:5");
    EXPECT_EQ(router.GetAllPrimaryAddresses(), expected);
}

TEST(CvmRouteCodecEdgeTest, LegacyRouteFallbackRequiresTheOptIn) {
    ScopedLegacyLayoutEnv env;
    partition::PartitionRouter router;
    // Without the opt-in the fallback returns before it reads anything.
    EXPECT_EQ(router.LoadLegacyRouteFallback("ns"),
              ErrorCode::INVALID_VERSION);
    env.Set("0");
    EXPECT_EQ(router.LoadLegacyRouteFallback("ns"),
              ErrorCode::INVALID_VERSION);
    EXPECT_EQ(router.Size(), 0u);
    EXPECT_FALSE(router.UsesLegacyLayout());
}

// ---------------------------------------------------------------------------
// EtcdViewStore: master registration
// ---------------------------------------------------------------------------

TEST(CvmRouteCodecEdgeTest, MasterRegistrationCodecRoundTripsAndRejects) {
    cvm::MasterRegistration reg;
    reg.master_id = "m1";
    reg.address = "10.0.0.1:9000";
    reg.role = static_cast<int32_t>(cvm::MasterRole::kStandby);
    reg.registered_at_ms = 1234567890123;
    reg.create_revision = 77;  // etcd metadata, never persisted
    reg.host_id = "host-1";
    reg.availability_zone = "az-1";
    reg.snapshot_rpc_port = 9001;

    std::string raw = "stale";
    ASSERT_EQ(EtcdViewStore::SerializeMasterRegistration(reg, raw),
              ErrorCode::OK);
    EXPECT_EQ(raw.find("stale"), std::string::npos);
    EXPECT_NE(raw.find("\"master_id\":\"m1\""), std::string::npos);
    EXPECT_EQ(raw.find("create_revision"), std::string::npos);

    cvm::MasterRegistration decoded;
    ASSERT_EQ(EtcdViewStore::DeserializeMasterRegistration(raw, decoded),
              ErrorCode::OK);
    EXPECT_EQ(decoded.master_id, reg.master_id);
    EXPECT_EQ(decoded.address, reg.address);
    EXPECT_EQ(decoded.role, reg.role);
    EXPECT_EQ(decoded.registered_at_ms, reg.registered_at_ms);
    EXPECT_EQ(decoded.host_id, reg.host_id);
    EXPECT_EQ(decoded.availability_zone, reg.availability_zone);
    EXPECT_EQ(decoded.snapshot_rpc_port, reg.snapshot_rpc_port);
    EXPECT_EQ(decoded.create_revision, 0);

    // The defaults round trip as well.
    cvm::MasterRegistration empty;
    std::string empty_raw;
    ASSERT_EQ(EtcdViewStore::SerializeMasterRegistration(empty, empty_raw),
              ErrorCode::OK);
    cvm::MasterRegistration empty_decoded;
    ASSERT_EQ(EtcdViewStore::DeserializeMasterRegistration(empty_raw,
                                                           empty_decoded),
              ErrorCode::OK);
    EXPECT_TRUE(empty_decoded.master_id.empty());
    EXPECT_EQ(empty_decoded.role, 0);
    EXPECT_EQ(empty_decoded.registered_at_ms, 0);
    EXPECT_EQ(empty_decoded.snapshot_rpc_port, 0u);

    // Old records that only carry the id decode with defaults for the rest,
    // and unknown members are skipped.
    cvm::MasterRegistration partial;
    ASSERT_EQ(EtcdViewStore::DeserializeMasterRegistration(
                  R"({"master_id":"m2","unknown":{"a":[1,2]}})", partial),
              ErrorCode::OK);
    EXPECT_EQ(partial.master_id, "m2");
    EXPECT_TRUE(partial.address.empty());
    EXPECT_EQ(partial.role, 0);
    EXPECT_EQ(partial.snapshot_rpc_port, 0u);

    // The reflection reader stops at the closing brace, so this codec does
    // not reject trailing content (the assignment and route table codecs do,
    // in their JSON pre-check).
    cvm::MasterRegistration trailing;
    EXPECT_EQ(EtcdViewStore::DeserializeMasterRegistration(
                  R"({"master_id":"m3"} trailing)", trailing),
              ErrorCode::OK);
    EXPECT_EQ(trailing.master_id, "m3");

    // Bodies that are not a JSON object, and members of the wrong type, are
    // rejected.
    const char* rejected[] = {
        "not json",
        "",
        "[]",
        "123",
        "\"m1\"",
        R"({"master_id":123})",
        R"({"role":"primary"})",
        R"({"registered_at_ms":true})",
        R"({"registered_at_ms":99999999999999999999})",
        R"({"snapshot_rpc_port":-1})",
        R"({"snapshot_rpc_port":4294967296})",
    };
    for (const char* json : rejected) {
        SCOPED_TRACE(json);
        EXPECT_EQ(EtcdViewStore::DeserializeMasterRegistration(json, decoded),
                  ErrorCode::DESERIALIZE_FAIL);
    }

    // A string the JSON writer cannot encode fails the whole record.
    cvm::MasterRegistration unencodable;
    unencodable.master_id = InvalidUtf8Id();
    EXPECT_EQ(EtcdViewStore::SerializeMasterRegistration(unencodable, raw),
              ErrorCode::SERIALIZE_FAIL);
}

// ---------------------------------------------------------------------------
// EtcdViewStore: cluster layout
// ---------------------------------------------------------------------------

TEST(CvmRouteCodecEdgeTest, PartitionLayoutSerializationRejectsInvalidShapes) {
    // schema, partition_count, legacy primaries, legacy ranks, legacy slots
    const cvm::PartitionLayout invalid[] = {
        {1, 0, 0, 0, 0},           // fixed without partitions
        {1, 1023, 0, 0, 0},        // one partition short
        {1, 1025, 0, 0, 0},        // one partition too many
        {1, 16384, 0, 0, 0},       // the legacy slot count in a fixed schema
        {2, 1024, 0, 0, 0},        // unknown schema
        {0, 4, 2, 4, 16384},       // legacy with a partition count
        {0, 0, 0, 4, 16384},       // no primaries
        {0, 0, 2, 0, 16384},       // no ranks
        {0, 0, 2, 8, 4},           // more ranks than slots
        {0, 0, 2, 4, 0},           // no slots
        {0, 0, 2, 4, 3},           // slots that are not a power of two
        {0, 0, 2, 4, 32768},       // slots above the legacy maximum
    };
    std::string raw = "untouched";
    for (const auto& layout : invalid) {
        EXPECT_EQ(EtcdViewStore::SerializePartitionLayout(layout, raw),
                  ErrorCode::INVALID_VERSION);
        // A rejected layout leaves the output alone.
        EXPECT_EQ(raw, "untouched");
    }

    const cvm::PartitionLayout fixed{};
    ASSERT_EQ(EtcdViewStore::SerializePartitionLayout(fixed, raw),
              ErrorCode::OK);
    EXPECT_NE(raw.find("\"schema_version\":1"), std::string::npos);
    EXPECT_NE(raw.find("\"partition_count\":1024"), std::string::npos);
    EXPECT_EQ(raw.find("submaster_count"), std::string::npos);
    EXPECT_EQ(raw.find("slot_group_count"), std::string::npos);
    EXPECT_EQ(raw.find("slot_count"), std::string::npos);
    cvm::PartitionLayout fixed_decoded;
    ASSERT_EQ(EtcdViewStore::DeserializePartitionLayout(raw, fixed_decoded),
              ErrorCode::OK);
    EXPECT_EQ(fixed_decoded, fixed);
    EXPECT_TRUE(fixed_decoded.fixed_partitions());

    // The legacy boundaries: one rank of one slot, and every slot its own
    // rank.
    const cvm::PartitionLayout legacy_min{0, 0, 1, 1, 1};
    const cvm::PartitionLayout legacy_max{0, 0, 3, 16384, 16384};
    const cvm::PartitionLayout legacy{0, 0, 2, 4,
                                      cvm::kLegacyHashPartitionCount};
    for (const auto& layout : {legacy_min, legacy_max, legacy}) {
        ASSERT_EQ(EtcdViewStore::SerializePartitionLayout(layout, raw),
                  ErrorCode::OK);
        EXPECT_NE(raw.find("\"submaster_count\":"), std::string::npos);
        EXPECT_NE(raw.find("\"slot_group_count\":"), std::string::npos);
        EXPECT_NE(raw.find("\"slot_count\":"), std::string::npos);
        EXPECT_EQ(raw.find("schema_version"), std::string::npos);
        EXPECT_EQ(raw.find("partition_count"), std::string::npos);

        cvm::PartitionLayout decoded;
        ASSERT_EQ(
            EtcdViewStore::DeserializePartitionLayout(raw, decoded, true),
            ErrorCode::OK);
        EXPECT_EQ(decoded, layout);
        EXPECT_FALSE(decoded.fixed_partitions());
        EXPECT_EQ(decoded.assignment_count(), layout.legacy_rank_count);
        EXPECT_EQ(EtcdViewStore::DeserializePartitionLayout(raw, decoded),
                  ErrorCode::INVALID_VERSION);
    }
}

TEST(CvmRouteCodecEdgeTest, PartitionLayoutDeserializationRejectsBadRecords) {
    struct Case {
        const char* json;
        bool allow_legacy;
        ErrorCode expected;
    };
    const Case cases[] = {
        // Not a JSON object.
        {"", false, ErrorCode::DESERIALIZE_FAIL},
        {"null", false, ErrorCode::DESERIALIZE_FAIL},
        {"123", false, ErrorCode::DESERIALIZE_FAIL},
        // No schema version at all: a legacy record, which needs the opt-in
        // and a primary count.
        {"{}", false, ErrorCode::INVALID_VERSION},
        {"{}", true, ErrorCode::INVALID_VERSION},
        {R"({"slot_count":16384})", true, ErrorCode::INVALID_VERSION},
        {R"({"schema_version":0,"submaster_count":2})", true, ErrorCode::OK},
        // An unknown schema is neither the fixed nor the legacy layout.
        {R"({"schema_version":2,"submaster_count":2,"slot_count":16384})", true,
         ErrorCode::INVALID_VERSION},
        {R"({"schema_version":2,"partition_count":1024})", false,
         ErrorCode::INVALID_VERSION},
        {R"({"schema_version":2,"partition_count":1024})", true,
         ErrorCode::INVALID_VERSION},
        // A schema version of the wrong type.
        {R"({"schema_version":-1,"partition_count":1024})", false,
         ErrorCode::INVALID_VERSION},
        {R"({"schema_version":1.5,"partition_count":1024})", false,
         ErrorCode::INVALID_VERSION},
        {R"({"schema_version":true,"partition_count":1024})", false,
         ErrorCode::INVALID_VERSION},
        {R"({"schema_version":99999999999,"partition_count":1024})", false,
         ErrorCode::INVALID_VERSION},
        // A fixed partition count of the wrong type or value.
        {R"({"schema_version":1,"partition_count":"1024"})", false,
         ErrorCode::INVALID_VERSION},
        {R"({"schema_version":1,"partition_count":-1})", false,
         ErrorCode::INVALID_VERSION},
        {R"({"schema_version":1,"partition_count":0})", false,
         ErrorCode::INVALID_VERSION},
        {R"({"schema_version":1,"partition_count":16384})", false,
         ErrorCode::INVALID_VERSION},
        // Legacy members of a fixed record are ignored.
        {R"({"schema_version":1,"partition_count":1024,"submaster_count":2,)"
         R"("slot_group_count":4,"slot_count":16384})",
         false, ErrorCode::OK},
        {R"({"schema_version":1,"partition_count":1024,"unknown":"x"})", false,
         ErrorCode::OK},
        {R"({"schema_version":1,"partition_count":1024,"unknown":"x"})", true,
         ErrorCode::OK},
        // Legacy counts of the wrong type.
        {R"({"submaster_count":-1})", true, ErrorCode::INVALID_VERSION},
        {R"({"submaster_count":2,"slot_group_count":"4"})", true,
         ErrorCode::INVALID_VERSION},
        {R"({"submaster_count":2,"slot_count":"16384"})", true,
         ErrorCode::INVALID_VERSION},
        {R"({"submaster_count":2,"partition_count":"0"})", true,
         ErrorCode::INVALID_VERSION},
        {R"({"submaster_count":2,"partition_count":1})", true,
         ErrorCode::INVALID_VERSION},
        // Legacy counts that do not form a valid ring.
        {R"({"submaster_count":2,"slot_group_count":0,"slot_count":16384})",
         true, ErrorCode::INVALID_VERSION},
        {R"({"submaster_count":0})", true, ErrorCode::INVALID_VERSION},
        {R"({"submaster_count":2,"slot_group_count":8,"slot_count":4})", true,
         ErrorCode::INVALID_VERSION},
        {R"({"submaster_count":2,"slot_group_count":4,"slot_count":0})", true,
         ErrorCode::INVALID_VERSION},
        {R"({"submaster_count":2,"slot_group_count":4,"slot_count":32768})",
         true, ErrorCode::INVALID_VERSION},
        // Valid legacy boundaries, and an unknown member.
        {R"({"submaster_count":1,"slot_group_count":1,"slot_count":1})", true,
         ErrorCode::OK},
        {R"({"submaster_count":3,"slot_group_count":16384,)"
         R"("slot_count":16384})",
         true, ErrorCode::OK},
        {R"({"submaster_count":2,"slot_group_count":4,"slot_count":16384,)"
         R"("unknown":1})",
         true, ErrorCode::OK},
    };

    cvm::PartitionLayout sentinel;
    sentinel.schema_version = 42;
    sentinel.partition_count = 7;
    cvm::PartitionLayout layout;
    for (const auto& c : cases) {
        SCOPED_TRACE(c.json);
        layout = sentinel;
        EXPECT_EQ(EtcdViewStore::DeserializePartitionLayout(c.json, layout,
                                                            c.allow_legacy),
                  c.expected);
        if (c.expected != ErrorCode::OK) {
            // A rejected record never touches the output.
            EXPECT_EQ(layout, sentinel);
        }
    }

    // The legacy members of a fixed record do not leak into the layout.
    ASSERT_EQ(EtcdViewStore::DeserializePartitionLayout(
                  R"({"schema_version":1,"partition_count":1024,)"
                  R"("submaster_count":2,"slot_group_count":4,)"
                  R"("slot_count":16384})",
                  layout),
              ErrorCode::OK);
    EXPECT_TRUE(layout.fixed_partitions());
    EXPECT_EQ(layout.legacy_primary_count, 0u);
    EXPECT_EQ(layout.legacy_rank_count, 0u);
    EXPECT_EQ(layout.legacy_hash_partition_count, 0u);
    EXPECT_EQ(layout.assignment_count(), cvm::kPartitionCount);
}

// ---------------------------------------------------------------------------
// EtcdViewStore: partition assignments
// ---------------------------------------------------------------------------

TEST(CvmRouteCodecEdgeTest, PartitionAssignCodecChecksRangesAndFieldTypes) {
    cvm::PartitionAssign assign;
    assign.partition_id = 5;
    assign.primary_id = "A";
    assign.standby_ids = {"B", "C"};
    assign.state = static_cast<int32_t>(cvm::PartitionState::kMigrating);
    assign.migrating_to_id = "C";
    assign.epoch = 9;
    assign.recovery_source_id = "R";
    assign.mod_revision = 42;  // etcd metadata, never persisted
    assign.cold_epoch = 4;
    assign.migration_failures_ms = {10, 20, 30};

    std::string raw;
    ASSERT_EQ(EtcdViewStore::SerializePartitionAssign(assign, raw),
              ErrorCode::OK);
    EXPECT_NE(raw.find("\"partition_id\":5"), std::string::npos);
    EXPECT_EQ(raw.find("rank"), std::string::npos);
    EXPECT_EQ(raw.find("mod_revision"), std::string::npos);

    cvm::PartitionAssign decoded;
    ASSERT_EQ(EtcdViewStore::DeserializePartitionAssign(raw, decoded),
              ErrorCode::OK);
    EXPECT_EQ(decoded.partition_id, 5u);
    EXPECT_EQ(decoded.primary_id, "A");
    EXPECT_EQ(decoded.standby_ids, assign.standby_ids);
    EXPECT_EQ(decoded.state, assign.state);
    EXPECT_EQ(decoded.migrating_to_id, "C");
    EXPECT_EQ(decoded.epoch, 9u);
    EXPECT_EQ(decoded.recovery_source_id, "R");
    EXPECT_EQ(decoded.cold_epoch, 4u);
    EXPECT_EQ(decoded.migration_failures_ms, assign.migration_failures_ms);
    EXPECT_EQ(decoded.mod_revision, 0);

    // The legacy wire format carries the id as "rank".
    std::string legacy_raw;
    ASSERT_EQ(EtcdViewStore::SerializePartitionAssign(assign, legacy_raw,
                                                      false),
              ErrorCode::OK);
    EXPECT_NE(legacy_raw.find("\"rank\":5"), std::string::npos);
    EXPECT_EQ(legacy_raw.find("partition_id"), std::string::npos);
    EXPECT_EQ(legacy_raw.find("mod_revision"), std::string::npos);

    cvm::PartitionAssign legacy_decoded;
    ASSERT_EQ(EtcdViewStore::DeserializePartitionAssign(legacy_raw,
                                                        legacy_decoded, false),
              ErrorCode::OK);
    EXPECT_EQ(legacy_decoded.partition_id, 5u);
    EXPECT_EQ(legacy_decoded.primary_id, "A");
    EXPECT_EQ(legacy_decoded.standby_ids, assign.standby_ids);
    EXPECT_EQ(legacy_decoded.epoch, 9u);
    EXPECT_EQ(legacy_decoded.migration_failures_ms,
              assign.migration_failures_ms);

    // Neither record is readable in the other layout.
    EXPECT_EQ(EtcdViewStore::DeserializePartitionAssign(legacy_raw, decoded),
              ErrorCode::DESERIALIZE_FAIL);
    EXPECT_EQ(EtcdViewStore::DeserializePartitionAssign(raw, decoded, false),
              ErrorCode::DESERIALIZE_FAIL);

    // Range boundaries in both layouts; a rejected record leaves the output
    // alone.
    cvm::PartitionAssign boundary;
    boundary.primary_id = "A";
    boundary.epoch = 1;
    boundary.partition_id = cvm::kPartitionCount - 1;
    std::string boundary_raw = "previous";
    ASSERT_EQ(EtcdViewStore::SerializePartitionAssign(boundary, boundary_raw),
              ErrorCode::OK);
    boundary.partition_id = cvm::kPartitionCount;
    boundary_raw = "previous";
    EXPECT_EQ(EtcdViewStore::SerializePartitionAssign(boundary, boundary_raw),
              ErrorCode::SERIALIZE_FAIL);
    EXPECT_EQ(boundary_raw, "previous");
    boundary.partition_id = cvm::kLegacyHashPartitionCount - 1;
    ASSERT_EQ(EtcdViewStore::SerializePartitionAssign(boundary, boundary_raw,
                                                      false),
              ErrorCode::OK);
    boundary.partition_id = cvm::kLegacyHashPartitionCount;
    boundary_raw = "previous";
    EXPECT_EQ(EtcdViewStore::SerializePartitionAssign(boundary, boundary_raw,
                                                      false),
              ErrorCode::SERIALIZE_FAIL);
    EXPECT_EQ(boundary_raw, "previous");
    boundary.partition_id = 4294967295u;
    EXPECT_EQ(EtcdViewStore::SerializePartitionAssign(boundary, boundary_raw),
              ErrorCode::SERIALIZE_FAIL);
    EXPECT_EQ(EtcdViewStore::SerializePartitionAssign(boundary, boundary_raw,
                                                      false),
              ErrorCode::SERIALIZE_FAIL);

    struct Case {
        const char* json;
        bool fixed;
        ErrorCode expected;
    };
    const Case cases[] = {
        // The id must be an unsigned integer inside the layout range.
        {R"({"partition_id":0})", true, ErrorCode::OK},
        {R"({"partition_id":1023})", true, ErrorCode::OK},
        {R"({"partition_id":1024})", true, ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_id":4294967295})", true, ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_id":3.0})", true, ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_id":true})", true, ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_id":null})", true, ErrorCode::DESERIALIZE_FAIL},
        {R"({})", true, ErrorCode::DESERIALIZE_FAIL},
        {"null", true, ErrorCode::DESERIALIZE_FAIL},
        {"", true, ErrorCode::DESERIALIZE_FAIL},
        {R"({"rank":0})", false, ErrorCode::OK},
        {R"({"rank":16383})", false, ErrorCode::OK},
        {R"({"rank":16384})", false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"rank":4294967295})", false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"rank":3.5})", false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"rank":"3"})", false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"rank":-1})", false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"rank":3,"partition_id":3})", false, ErrorCode::DESERIALIZE_FAIL},
        {R"({})", false, ErrorCode::DESERIALIZE_FAIL},
        {"[]", false, ErrorCode::DESERIALIZE_FAIL},
        // Members of the wrong type are refused by the record reader.
        {R"({"partition_id":3,"primary_id":5})", true,
         ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_id":3,"primary_id":null})", true,
         ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_id":3,"standby_ids":"x"})", true,
         ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_id":3,"standby_ids":[1]})", true,
         ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_id":3,"state":"0"})", true,
         ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_id":3,"state":1.5})", true,
         ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_id":3,"epoch":-1})", true, ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_id":3,"epoch":true})", true,
         ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_id":3,"migration_failures_ms":[true]})", true,
         ErrorCode::DESERIALIZE_FAIL},
        {R"({"rank":3,"primary_id":5})", false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"rank":3,"standby_ids":{}})", false, ErrorCode::DESERIALIZE_FAIL},
        // Unknown members are skipped.
        {R"({"partition_id":3,"unknown":{"a":[1,2]},"primary_id":"A"})", true,
         ErrorCode::OK},
        {R"({"rank":3,"unknown":"x"})", false, ErrorCode::OK},
    };
    for (const auto& c : cases) {
        SCOPED_TRACE(c.json);
        EXPECT_EQ(EtcdViewStore::DeserializePartitionAssign(c.json, decoded,
                                                           c.fixed),
                  c.expected);
    }

    // A stale failure history never survives a decode, not even a failed one.
    cvm::PartitionAssign stale;
    stale.partition_id = 99;
    stale.migration_failures_ms = {1, 2};
    EXPECT_EQ(
        EtcdViewStore::DeserializePartitionAssign(R"({"partition_id":1024})",
                                                  stale),
        ErrorCode::DESERIALIZE_FAIL);
    EXPECT_TRUE(stale.migration_failures_ms.empty());
    EXPECT_EQ(stale.partition_id, 99u);
    stale.migration_failures_ms = {1, 2};
    ASSERT_EQ(EtcdViewStore::DeserializePartitionAssign(R"({"partition_id":3})",
                                                        stale),
              ErrorCode::OK);
    EXPECT_EQ(stale.partition_id, 3u);
    EXPECT_TRUE(stale.migration_failures_ms.empty());

    // Unknown members are skipped, known ones next to them are decoded.
    cvm::PartitionAssign with_unknown;
    ASSERT_EQ(EtcdViewStore::DeserializePartitionAssign(
                  R"({"partition_id":3,"unknown":{"a":[1,2]},"primary_id":"A"})",
                  with_unknown),
              ErrorCode::OK);
    EXPECT_EQ(with_unknown.partition_id, 3u);
    EXPECT_EQ(with_unknown.primary_id, "A");

    // A string the JSON writer cannot encode fails the whole record.
    cvm::PartitionAssign unencodable = assign;
    unencodable.primary_id = InvalidUtf8Id();
    EXPECT_EQ(EtcdViewStore::SerializePartitionAssign(unencodable, raw),
              ErrorCode::SERIALIZE_FAIL);
    EXPECT_EQ(EtcdViewStore::SerializePartitionAssign(unencodable, raw, false),
              ErrorCode::SERIALIZE_FAIL);
}

// ---------------------------------------------------------------------------
// EtcdViewStore: route table
// ---------------------------------------------------------------------------

TEST(CvmRouteCodecEdgeTest, RouteTableSerializationChecksLayoutAndRange) {
    cvm::RouteTable table;
    table.version = 7;
    table.entries.push_back(
        {3, "A", "a:1", 2,
         static_cast<int32_t>(cvm::PartitionState::kMigrating), "b:2"});
    std::string raw;

    ASSERT_EQ(EtcdViewStore::SerializeRouteTable(table, raw), ErrorCode::OK);
    EXPECT_NE(raw.find("\"partition_id\":3"), std::string::npos);
    EXPECT_NE(raw.find("\"schema_version\":1"), std::string::npos);
    EXPECT_EQ(raw.find("\"rank\""), std::string::npos);
    EXPECT_EQ(raw.find("slot_count"), std::string::npos);
    EXPECT_EQ(raw.find("legacy_hash_partition_count"), std::string::npos);

    cvm::RouteTable decoded;
    ASSERT_EQ(EtcdViewStore::DeserializeRouteTable(raw, decoded),
              ErrorCode::OK);
    EXPECT_TRUE(cvm::SameRouteContent(table, decoded));
    EXPECT_EQ(decoded.version, 7u);
    ASSERT_EQ(decoded.entries.size(), 1u);
    EXPECT_EQ(decoded.entries[0], table.entries[0]);
    EXPECT_EQ(decoded.entries[0].migrating_to_address, "b:2");

    // An empty table is a valid table.
    cvm::RouteTable empty;
    std::string empty_raw;
    ASSERT_EQ(EtcdViewStore::SerializeRouteTable(empty, empty_raw),
              ErrorCode::OK);
    cvm::RouteTable empty_decoded;
    ASSERT_EQ(EtcdViewStore::DeserializeRouteTable(empty_raw, empty_decoded),
              ErrorCode::OK);
    EXPECT_TRUE(empty_decoded.entries.empty());
    EXPECT_TRUE(cvm::SameRouteContent(empty, empty_decoded));

    // Rejected tables leave the output alone.
    const auto rejected = [](const cvm::RouteTable& broken, ErrorCode expected,
                             const char* what) {
        std::string out = "previous";
        EXPECT_EQ(EtcdViewStore::SerializeRouteTable(broken, out), expected)
            << what;
        EXPECT_EQ(out, "previous") << what;
    };

    cvm::RouteTable broken = table;
    broken.partition_count = cvm::kPartitionCount + 1;
    rejected(broken, ErrorCode::INVALID_VERSION, "one partition too many");
    broken = table;
    broken.legacy_hash_partition_count = cvm::kLegacyHashPartitionCount;
    rejected(broken, ErrorCode::INVALID_VERSION,
             "fixed schema with a slot count");
    broken = table;
    broken.schema_version = 2;
    rejected(broken, ErrorCode::INVALID_VERSION, "unknown schema");
    broken = table;
    broken.schema_version = 0;
    broken.partition_count = 0;
    rejected(broken, ErrorCode::INVALID_VERSION, "legacy without ranks");
    broken.partition_count = 8;
    broken.legacy_hash_partition_count = 4;
    rejected(broken, ErrorCode::INVALID_VERSION, "more ranks than slots");
    broken.partition_count = 2;
    broken.legacy_hash_partition_count = 3;
    rejected(broken, ErrorCode::INVALID_VERSION,
             "slots that are not a power of two");
    broken.legacy_hash_partition_count = 32768;
    rejected(broken, ErrorCode::INVALID_VERSION,
             "slots above the legacy maximum");
    broken = table;
    broken.entries[0].partition_id = cvm::kPartitionCount;
    rejected(broken, ErrorCode::SERIALIZE_FAIL,
             "entry outside the fixed range");
    broken.entries[0].partition_id = 4294967295u;
    rejected(broken, ErrorCode::SERIALIZE_FAIL, "entry id overflow");

    // A legacy table stores ranks and the slot count instead of the fixed
    // schema fields.
    cvm::RouteTable legacy;
    legacy.version = 3;
    legacy.schema_version = 0;
    legacy.partition_count = 2;
    legacy.legacy_hash_partition_count = cvm::kLegacyHashPartitionCount;
    legacy.entries.push_back(
        {1, "A", "a:1", 5,
         static_cast<int32_t>(cvm::PartitionState::kMigrating), "b:2"});
    std::string legacy_raw;
    ASSERT_EQ(EtcdViewStore::SerializeRouteTable(legacy, legacy_raw),
              ErrorCode::OK);
    EXPECT_NE(legacy_raw.find("\"rank\":1"), std::string::npos);
    EXPECT_EQ(legacy_raw.find("partition_id"), std::string::npos);
    EXPECT_EQ(legacy_raw.find("schema_version"), std::string::npos);
    EXPECT_NE(legacy_raw.find("\"slot_count\":16384"), std::string::npos);
    EXPECT_EQ(legacy_raw.find("legacy_hash_partition_count"),
              std::string::npos);

    cvm::RouteTable legacy_decoded;
    ASSERT_EQ(EtcdViewStore::DeserializeRouteTable(legacy_raw, legacy_decoded,
                                                   true),
              ErrorCode::OK);
    EXPECT_TRUE(cvm::SameRouteContent(legacy, legacy_decoded));
    EXPECT_EQ(legacy_decoded.entries[0].migrating_to_address, "b:2");
    EXPECT_EQ(EtcdViewStore::DeserializeRouteTable(legacy_raw, legacy_decoded),
              ErrorCode::INVALID_VERSION);

    // The legacy entry range is the rank count.
    cvm::RouteTable legacy_edge = legacy;
    std::string edge_raw;
    legacy_edge.entries[0].partition_id = legacy_edge.partition_count - 1;
    ASSERT_EQ(EtcdViewStore::SerializeRouteTable(legacy_edge, edge_raw),
              ErrorCode::OK);
    legacy_edge.entries[0].partition_id = legacy_edge.partition_count;
    EXPECT_EQ(EtcdViewStore::SerializeRouteTable(legacy_edge, edge_raw),
              ErrorCode::SERIALIZE_FAIL);

    // The largest legacy layout: one rank per slot.
    cvm::RouteTable legacy_max;
    legacy_max.schema_version = 0;
    legacy_max.partition_count = cvm::kLegacyHashPartitionCount;
    legacy_max.legacy_hash_partition_count = cvm::kLegacyHashPartitionCount;
    legacy_max.entries.push_back(
        {cvm::kLegacyHashPartitionCount - 1, "A", "a:1", 1, 0, ""});
    std::string max_raw;
    ASSERT_EQ(EtcdViewStore::SerializeRouteTable(legacy_max, max_raw),
              ErrorCode::OK);
    legacy_max.entries[0].partition_id = cvm::kLegacyHashPartitionCount;
    EXPECT_EQ(EtcdViewStore::SerializeRouteTable(legacy_max, max_raw),
              ErrorCode::SERIALIZE_FAIL);

    // A string the JSON writer cannot encode fails the whole record.
    cvm::RouteTable unencodable = table;
    unencodable.entries[0].owner_address = InvalidUtf8Id();
    EXPECT_EQ(EtcdViewStore::SerializeRouteTable(unencodable, raw),
              ErrorCode::SERIALIZE_FAIL);
}

TEST(CvmRouteCodecEdgeTest, RouteTableDeserializationRejectsBadRecords) {
    struct Case {
        const char* json;
        bool allow_legacy;
        ErrorCode expected;
    };
    const Case cases[] = {
        // Not a JSON object.
        {"", false, ErrorCode::DESERIALIZE_FAIL},
        {"null", false, ErrorCode::DESERIALIZE_FAIL},
        {"123", false, ErrorCode::DESERIALIZE_FAIL},
        {"[]", false, ErrorCode::DESERIALIZE_FAIL},
        // The entries must be an array of objects with an id of the right
        // type and range.
        {R"({"schema_version":1,"partition_count":1024,"entries":{}})", false,
         ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024,"entries":"x"})", false,
         ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024,"entries":[1]})", false,
         ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024,"entries":[null]})",
         false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024,"entries":[{}]})", false,
         ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024,"entries":)"
         R"([{"partition_id":3.0}]})",
         false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024,"entries":)"
         R"([{"partition_id":true}]})",
         false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024,"entries":)"
         R"([{"partition_id":null}]})",
         false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024,"entries":)"
         R"([{"partition_id":4294967295}]})",
         false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024,"entries":)"
         R"([{"partition_id":0}]})",
         false, ErrorCode::OK},
        {R"({"schema_version":1,"partition_count":1024,"entries":)"
         R"([{"partition_id":1023}]})",
         false, ErrorCode::OK},
        // The layout fields must have the right type and value.
        {R"({"schema_version":1,"partition_count":"1024","entries":[]})", false,
         ErrorCode::INVALID_VERSION},
        {R"({"schema_version":1,"partition_count":-1,"entries":[]})", false,
         ErrorCode::INVALID_VERSION},
        {R"({"schema_version":1,"partition_count":512,"entries":[]})", false,
         ErrorCode::INVALID_VERSION},
        {R"({"schema_version":1,"partition_count":1024,"entries":[],)"
         R"("slot_count":"0"})",
         false, ErrorCode::INVALID_VERSION},
        {R"({"schema_version":1,"partition_count":1024,"entries":[],)"
         R"("slot_count":0,"legacy_hash_partition_count":5})",
         false, ErrorCode::INVALID_VERSION},
        {R"({"schema_version":1,"partition_count":1024,"entries":[],)"
         R"("legacy_hash_partition_count":0})",
         false, ErrorCode::OK},
        // An unknown schema is neither the fixed nor the legacy layout.
        {R"({"schema_version":2,"partition_count":1024,"entries":[],)"
         R"("slot_count":16384})",
         false, ErrorCode::INVALID_VERSION},
        {R"({"schema_version":2,"partition_count":1024,"entries":[],)"
         R"("slot_count":16384})",
         true, ErrorCode::INVALID_VERSION},
        // A legacy table needs the opt-in and a slot count of the right
        // type.
        {R"({"partition_count":2,"entries":[]})", true,
         ErrorCode::INVALID_VERSION},
        {R"({"partition_count":2,"slot_count":"16384","entries":[]})", true,
         ErrorCode::INVALID_VERSION},
        {R"({"partition_count":2,"slot_count":16384.5,"entries":[]})", true,
         ErrorCode::INVALID_VERSION},
        // Legacy layouts that do not form a valid ring.
        {R"({"partition_count":0,"slot_count":16384,"entries":[]})", true,
         ErrorCode::INVALID_VERSION},
        {R"({"partition_count":8,"slot_count":4,"entries":[]})", true,
         ErrorCode::INVALID_VERSION},
        {R"({"partition_count":2,"slot_count":3,"entries":[]})", true,
         ErrorCode::INVALID_VERSION},
        {R"({"partition_count":2,"slot_count":32768,"entries":[]})", true,
         ErrorCode::INVALID_VERSION},
        {R"({"partition_count":1,"slot_count":1,"entries":[]})", true,
         ErrorCode::OK},
        {R"({"partition_count":16384,"slot_count":16384,"entries":[]})", true,
         ErrorCode::OK},
        // A legacy entry id is checked against the slot count.
        {R"({"partition_count":2,"slot_count":16384,"entries":)"
         R"([{"rank":16383}]})",
         true, ErrorCode::OK},
        {R"({"partition_count":2,"slot_count":16384,"entries":)"
         R"([{"rank":16384}]})",
         true, ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_count":2,"slot_count":16384,"entries":)"
         R"([{"rank":1,"partition_id":1}]})",
         true, ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_count":2,"slot_count":16384,"entries":)"
         R"([{"rank":"1"}]})",
         true, ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_count":2,"slot_count":16384,"entries":)"
         R"([{"rank":-1}]})",
         true, ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_count":2,"slot_count":16384,"entries":)"
         R"([{"rank":1.0}]})",
         true, ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_count":2,"slot_count":16384,"entries":[7]})", true,
         ErrorCode::DESERIALIZE_FAIL},
        // Members of the wrong type are refused by the record reader.
        {R"({"schema_version":1,"partition_count":1024,"entries":)"
         R"([{"partition_id":3,"owner_id":5}]})",
         false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024,"entries":)"
         R"([{"partition_id":3,"epoch":"x"}]})",
         false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024,"entries":)"
         R"([{"partition_id":3,"epoch":-1}]})",
         false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024,"entries":)"
         R"([{"partition_id":3,"state":"0"}]})",
         false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024,"entries":[],)"
         R"("version":"x"})",
         false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"schema_version":1,"partition_count":1024,"entries":[],)"
         R"("legacy_hash_partition_count":"x"})",
         false, ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_count":2,"slot_count":16384,"entries":)"
         R"([{"rank":1,"owner_id":5}]})",
         true, ErrorCode::DESERIALIZE_FAIL},
        {R"({"partition_count":2,"slot_count":16384,"entries":)"
         R"([{"rank":1,"epoch":1.5}]})",
         true, ErrorCode::DESERIALIZE_FAIL},
        // A state outside the enum decodes; the router is what refuses it.
        {R"({"schema_version":1,"partition_count":1024,"entries":)"
         R"([{"partition_id":3,"state":-1}]})",
         false, ErrorCode::OK},
        // Unknown members are skipped.
        {R"({"schema_version":1,"partition_count":1024,"entries":)"
         R"([{"partition_id":3,"unknown":{"a":1}}],"unknown":[1,2]})",
         false, ErrorCode::OK},
    };

    cvm::RouteTable sentinel;
    sentinel.version = 99;
    sentinel.partition_count = 7;
    cvm::RouteTable decoded;
    for (const auto& c : cases) {
        SCOPED_TRACE(c.json);
        decoded = sentinel;
        EXPECT_EQ(EtcdViewStore::DeserializeRouteTable(c.json, decoded,
                                                       c.allow_legacy),
                  c.expected);
        if (c.expected != ErrorCode::OK) {
            // A rejected record never touches the output.
            EXPECT_EQ(decoded.version, 99u);
            EXPECT_EQ(decoded.partition_count, 7u);
            EXPECT_TRUE(decoded.entries.empty());
        }
    }

    // The fixed decoder drops a zero slot count and keeps the sparse entries.
    cvm::RouteTable fixed;
    ASSERT_EQ(EtcdViewStore::DeserializeRouteTable(
                  R"({"schema_version":1,"partition_count":1024,"entries":)"
                  R"([{"partition_id":7,"owner_id":"A","owner_address":"a:1",)"
                  R"("epoch":3,"state":1,"migrating_to_address":"b:2"}],)"
                  R"("slot_count":0})",
                  fixed),
              ErrorCode::OK);
    EXPECT_TRUE(fixed.fixed_partitions());
    EXPECT_EQ(fixed.legacy_hash_partition_count, 0u);
    ASSERT_EQ(fixed.entries.size(), 1u);
    EXPECT_EQ(fixed.entries[0].partition_id, 7u);
    EXPECT_EQ(fixed.entries[0].owner_id, "A");
    EXPECT_EQ(fixed.entries[0].owner_address, "a:1");
    EXPECT_EQ(fixed.entries[0].epoch, 3u);
    EXPECT_EQ(fixed.entries[0].state, 1);
    EXPECT_EQ(fixed.entries[0].migrating_to_address, "b:2");

    // A legacy entry id is checked against the slot count, not the rank
    // count: such a table decodes but cannot be published again.
    cvm::RouteTable skewed;
    ASSERT_EQ(EtcdViewStore::DeserializeRouteTable(
                  R"({"partition_count":2,"slot_count":16384,"entries":)"
                  R"([{"rank":5,"owner_id":"A","owner_address":"a:1",)"
                  R"("epoch":1,"state":0,"migrating_to_address":""}]})",
                  skewed, true),
              ErrorCode::OK);
    ASSERT_EQ(skewed.entries.size(), 1u);
    EXPECT_EQ(skewed.entries[0].partition_id, 5u);
    EXPECT_FALSE(skewed.fixed_partitions());
    EXPECT_EQ(skewed.schema_version, 0u);
    EXPECT_EQ(skewed.legacy_hash_partition_count,
              cvm::kLegacyHashPartitionCount);
    std::string skewed_raw;
    EXPECT_EQ(EtcdViewStore::SerializeRouteTable(skewed, skewed_raw),
              ErrorCode::SERIALIZE_FAIL);
}

// ---------------------------------------------------------------------------
// EtcdViewStore: key parsers, and the codec/router boundary
// ---------------------------------------------------------------------------

TEST(CvmRouteCodecEdgeTest, AssignmentKeyParserHandlesOtherPrefixes) {
    uint32_t id = 99;

    // Padded reshard intent keys share the parser.
    const auto intent_prefix = cvm::ReshardIntentPrefix("ns");
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey(
        cvm::ReshardIntentKey("ns", 7), intent_prefix, id));
    EXPECT_EQ(id, 7u);
    EXPECT_FALSE(cvm::ParsePartitionAssignmentKey(
        cvm::ReshardIntentKey("ns", cvm::kPartitionCount), intent_prefix, id));
    EXPECT_EQ(id, 7u);

    // Unpadded oplog fence keys are parsed in the legacy range.
    const auto fence_prefix = cvm::PartitionOpLogFencePrefix("ns");
    const uint32_t last_legacy_id = cvm::kLegacyHashPartitionCount - 1;
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey(
        cvm::PartitionOpLogFenceKey("ns", last_legacy_id), fence_prefix, id,
        false));
    EXPECT_EQ(id, last_legacy_id);
    EXPECT_FALSE(cvm::ParsePartitionAssignmentKey(
        cvm::PartitionOpLogFenceKey("ns", cvm::kLegacyHashPartitionCount),
        fence_prefix, id, false));
    EXPECT_EQ(id, last_legacy_id);

    // Unpadded readiness keys are parsed in the fixed range.
    const auto ready_prefix = cvm::PartitionReadyPrefix("ns");
    const uint32_t last_fixed_id = cvm::kPartitionCount - 1;
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey(
        cvm::PartitionReadyKey("ns", last_fixed_id), ready_prefix, id));
    EXPECT_EQ(id, last_fixed_id);
    EXPECT_FALSE(cvm::ParsePartitionAssignmentKey(
        cvm::PartitionReadyKey("ns", cvm::kPartitionCount), ready_prefix, id));
    EXPECT_EQ(id, last_fixed_id);

    // The padded assignment keys round trip in both layouts.
    const uint32_t fixed_ids[] = {0u, 1u, cvm::kPartitionCount - 1};
    for (const uint32_t partition : fixed_ids) {
        EXPECT_TRUE(cvm::ParsePartitionAssignmentKey(
            cvm::AssignmentKey("ns", partition), cvm::AssignmentPrefix("ns"),
            id));
        EXPECT_EQ(id, partition);
    }
    const uint32_t legacy_ids[] = {0u, 1u, cvm::kLegacyHashPartitionCount - 1};
    for (const uint32_t partition : legacy_ids) {
        EXPECT_TRUE(cvm::ParsePartitionAssignmentKey(
            cvm::AssignmentKey("ns", partition, false),
            cvm::AssignmentPrefix("ns", false), id, false));
        EXPECT_EQ(id, partition);
    }

    // The legacy range accepts unpadded ids and rejects the top of the
    // five-digit domain.
    const auto legacy_prefix = cvm::AssignmentPrefix("ns", false);
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey("/cvm/ns/ring_slots/7",
                                                 legacy_prefix, id, false));
    EXPECT_EQ(id, 7u);
    EXPECT_FALSE(cvm::ParsePartitionAssignmentKey("/cvm/ns/ring_slots/99999",
                                                  legacy_prefix, id, false));

    const auto prefix = cvm::AssignmentPrefix("ns");
    const char* rejected[] = {
        "/cvm/ns/partitions/99999",    // above both ranges
        "/cvm/ns/partitions/1/bytes",  // a nested key
        "/cvm/ns/partitions/+1",
        "/cvm/ns/partitions/1 ",
        "/cvm/ns2/partitions/0001",    // another namespace
        "/cvm/ns/partition/0001",      // a different prefix
        "/cvm/ns/partitions",          // shorter than the prefix
        "/cvm/ns/partitions/0000000",  // seven digits
    };
    for (const char* key : rejected) {
        SCOPED_TRACE(key);
        EXPECT_FALSE(cvm::ParsePartitionAssignmentKey(key, prefix, id));
        EXPECT_EQ(id, 7u);  // untouched by every rejection
    }
}

TEST(CvmRouteCodecEdgeTest, CodecAcceptsRecordsTheRouterRefuses) {
    const auto decode = [](const char* json) {
        cvm::RouteTable table;
        const auto error = EtcdViewStore::DeserializeRouteTable(json, table);
        EXPECT_EQ(error, ErrorCode::OK);
        return table;
    };
    partition::PartitionRouter router;

    // A state outside the enum decodes, but the router refuses to install it.
    const auto bad_state = decode(
        R"({"schema_version":1,"partition_count":1024,"entries":)"
        R"([{"partition_id":3,"owner_id":"A","owner_address":"a:1",)"
        R"("epoch":1,"state":-1,"migrating_to_address":""}]})");
    ASSERT_EQ(bad_state.entries.size(), 1u);
    EXPECT_EQ(bad_state.entries[0].state, -1);
    EXPECT_EQ(router.LoadRouteTable(bad_state), ErrorCode::INVALID_PARAMS);

    // So does an epoch of zero.
    const auto zero_epoch = decode(
        R"({"schema_version":1,"partition_count":1024,"entries":)"
        R"([{"partition_id":3,"owner_id":"A","owner_address":"a:1",)"
        R"("epoch":0,"state":0,"migrating_to_address":""}]})");
    EXPECT_EQ(router.LoadRouteTable(zero_epoch), ErrorCode::INVALID_PARAMS);

    // And an owner without an address.
    const auto no_address = decode(
        R"({"schema_version":1,"partition_count":1024,"entries":)"
        R"([{"partition_id":3,"owner_id":"A","owner_address":"",)"
        R"("epoch":1,"state":0,"migrating_to_address":""}]})");
    EXPECT_EQ(router.LoadRouteTable(no_address), ErrorCode::INVALID_PARAMS);

    // And a duplicated partition id.
    const auto duplicate = decode(
        R"({"schema_version":1,"partition_count":1024,"entries":)"
        R"([{"partition_id":3,"owner_id":"A","owner_address":"a:1",)"
        R"("epoch":1,"state":0,"migrating_to_address":""},)"
        R"({"partition_id":3,"owner_id":"B","owner_address":"b:1",)"
        R"("epoch":1,"state":0,"migrating_to_address":""}]})");
    ASSERT_EQ(duplicate.entries.size(), 2u);
    EXPECT_EQ(router.LoadRouteTable(duplicate), ErrorCode::INVALID_PARAMS);

    // Nothing was installed by any of the refused tables.
    EXPECT_EQ(router.Size(), 0u);
    EXPECT_TRUE(router.GetAllPrimaryAddresses().empty());

    // The same record with a valid state installs.
    const auto valid = decode(
        R"({"schema_version":1,"partition_count":1024,"entries":)"
        R"([{"partition_id":3,"owner_id":"A","owner_address":"a:1",)"
        R"("epoch":1,"state":0,"migrating_to_address":""}]})");
    ASSERT_EQ(router.LoadRouteTable(valid), ErrorCode::OK);
    EXPECT_EQ(router.ResolveSubmaster(3), "a:1");
}

}  // namespace
}  // namespace mooncake::test
