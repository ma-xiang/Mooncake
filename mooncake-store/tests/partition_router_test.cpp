#include "partition/partition_router.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <optional>
#include <string>
#include <vector>

#include "cvm/legacy_partition_layout.h"
#include "cvm/partition_hash.h"

namespace mooncake::test {
namespace {

cvm::RouteEntry RouteEntry(uint32_t id, const std::string& owner) {
    return {
        id, owner, owner, 1, static_cast<int32_t>(cvm::PartitionState::kStable),
        {}};
}

class ScopedLegacyLayoutEnv {
   public:
    ScopedLegacyLayoutEnv() {
        if (const char* value =
                std::getenv(cvm::kLegacySubmasterLayoutEnv)) {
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

TEST(PartitionRouterTest, LoadsFixedPartitionsAndRoutesTenantKeys) {
    const TenantId tenant("tenant-a");
    const std::string key = "route-by-key";
    const auto id = cvm::KeyToPartitionId(tenant, key);
    cvm::RouteTable table;
    table.entries = {RouteEntry(id, "owner"), RouteEntry(id ^ 1u, "other")};
    partition::PartitionRouter router;
    ASSERT_EQ(router.LoadRouteTable(table), ErrorCode::OK);
    EXPECT_EQ(router.ResolveSubmaster(id), "owner");
    uint16_t routed_id = 0;
    EXPECT_EQ(router.Route(tenant, key, &routed_id), "owner");
    EXPECT_EQ(routed_id, id);
    EXPECT_FALSE(router.ResolveSubmaster(cvm::kPartitionCount).has_value());
    EXPECT_EQ(router.Size(), 2u);
    router.Clear();
    EXPECT_EQ(router.Size(), 0u);
    EXPECT_FALSE(router.Route(tenant, key).has_value());
}

TEST(PartitionRouterTest, ValidatesLayoutAndPreservesPreviousRoutesOnFailure) {
    cvm::RouteTable table;
    table.entries = {RouteEntry(0, "owner")};
    partition::PartitionRouter router;
    ASSERT_EQ(router.LoadRouteTable(table), ErrorCode::OK);

    auto invalid = table;
    invalid.partition_count = 1;
    EXPECT_EQ(router.LoadRouteTable(invalid), ErrorCode::INVALID_PARAMS);
    invalid = table;
    invalid.schema_version = 0;
    EXPECT_EQ(router.LoadRouteTable(invalid), ErrorCode::INVALID_PARAMS);
    invalid = table;
    invalid.entries.push_back(RouteEntry(0, "other"));
    EXPECT_EQ(router.LoadRouteTable(invalid), ErrorCode::INVALID_PARAMS);
    invalid.entries.back().partition_id = cvm::kPartitionCount;
    EXPECT_EQ(router.LoadRouteTable(invalid), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(router.ResolveSubmaster(0), "owner");
}

TEST(PartitionRouterTest, KeepsRoutingToOwnerDuringMigration) {
    auto migrating = RouteEntry(cvm::kPartitionCount - 1, "owner");
    migrating.state = static_cast<int32_t>(cvm::PartitionState::kMigrating);
    migrating.migrating_to_address = "target";
    cvm::RouteTable table;
    table.entries = {migrating, RouteEntry(0, "owner")};
    partition::PartitionRouter router;
    ASSERT_EQ(router.LoadRouteTable(table), ErrorCode::OK);
    EXPECT_EQ(router.ResolveSubmaster(migrating.partition_id), "owner");
    EXPECT_EQ(router.GetAllPrimaryAddresses(),
              (std::vector<std::string>{"owner", "target"}));

    table.entries.front() = RouteEntry(migrating.partition_id, "target");
    ASSERT_EQ(router.LoadRouteTable(table), ErrorCode::OK);
    EXPECT_EQ(router.ResolveSubmaster(migrating.partition_id), "target");
}

TEST(PartitionRouterTest, RejectsEntriesWithoutOwnerEpochOrAddress) {
    cvm::RouteTable table;
    table.entries = {RouteEntry(0, "owner")};
    partition::PartitionRouter router;
    ASSERT_EQ(router.LoadRouteTable(table), ErrorCode::OK);

    auto invalid = table;
    invalid.entries[0].owner_id.clear();
    EXPECT_EQ(router.LoadRouteTable(invalid), ErrorCode::INVALID_PARAMS);
    invalid = table;
    invalid.entries[0].owner_address.clear();
    EXPECT_EQ(router.LoadRouteTable(invalid), ErrorCode::INVALID_PARAMS);
    invalid = table;
    invalid.entries[0].epoch = 0;
    EXPECT_EQ(router.LoadRouteTable(invalid), ErrorCode::INVALID_PARAMS);
    invalid = table;
    invalid.entries[0].state = 7;
    EXPECT_EQ(router.LoadRouteTable(invalid), ErrorCode::INVALID_PARAMS);

    // The rejected tables left the installed routes untouched.
    EXPECT_EQ(router.ResolveSubmaster(0), "owner");
    EXPECT_EQ(router.ResolveSubmasterQuiet(0), "owner");
    EXPECT_FALSE(router.ResolveSubmasterQuiet(1).has_value());
    EXPECT_FALSE(router.ResolveSubmasterQuiet(cvm::kPartitionCount).has_value());
}

TEST(PartitionRouterTest, LegacyLayoutRoutesSlotsThroughRankGroups) {
    ScopedLegacyLayoutEnv env;
    env.Set("1");
    const uint32_t slots = cvm::LegacyPartitionCount();
    if (slots < 4) {
        GTEST_SKIP() << "the legacy slot count is too small for two groups";
    }
    const uint16_t boundary = static_cast<uint16_t>(slots / 2);

    cvm::RouteTable table;
    table.schema_version = 0;
    table.partition_count = 2;
    table.legacy_hash_partition_count = slots;
    table.entries = {RouteEntry(0, "rank0"), RouteEntry(1, "rank1")};
    partition::PartitionRouter router;
    ASSERT_EQ(router.LoadRouteTable(table), ErrorCode::OK);
    EXPECT_TRUE(router.UsesLegacyLayout());
    EXPECT_EQ(router.Size(), 2u);
    EXPECT_EQ(router.ResolveSubmaster(0), "rank0");
    EXPECT_EQ(router.ResolveSubmaster(boundary - 1), "rank0");
    EXPECT_EQ(router.ResolveSubmaster(boundary), "rank1");
    EXPECT_EQ(router.ResolveSubmaster(static_cast<uint16_t>(slots - 1)),
              "rank1");
    // A routing id outside the legacy hash domain has no rank.
    EXPECT_FALSE(
        router.ResolveSubmaster(static_cast<uint16_t>(slots)).has_value());
    EXPECT_FALSE(
        router.ResolveSubmasterQuiet(static_cast<uint16_t>(slots)).has_value());

    // Route() hashes with the legacy slot function and remaps slot -> rank.
    const TenantId tenant("tenant-a");
    std::string low;
    std::string high;
    uint16_t low_id = 0;
    uint16_t high_id = 0;
    for (uint32_t i = 0; i < 1000000 && (low.empty() || high.empty()); ++i) {
        const std::string key = "legacy-" + std::to_string(i);
        const uint16_t id = cvm::KeyToLegacyPartitionId(tenant, key);
        if (id < boundary && low.empty()) {
            low = key;
            low_id = id;
        }
        if (id >= boundary && high.empty()) {
            high = key;
            high_id = id;
        }
    }
    ASSERT_FALSE(low.empty());
    ASSERT_FALSE(high.empty());
    uint16_t routed = 0;
    EXPECT_EQ(router.Route(tenant, low, &routed), "rank0");
    EXPECT_EQ(routed, low_id);
    EXPECT_EQ(router.Route(tenant, high, &routed), "rank1");
    EXPECT_EQ(routed, high_id);
    EXPECT_EQ(router.GetAllPrimaryAddresses(),
              (std::vector<std::string>{"rank0", "rank1"}));

    // A hash count that disagrees with the process is rejected, and the
    // previously installed legacy routes survive.
    auto wrong = table;
    wrong.legacy_hash_partition_count = slots / 2;
    EXPECT_EQ(router.LoadRouteTable(wrong), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(router.UsesLegacyLayout());
    EXPECT_EQ(router.ResolveSubmaster(0), "rank0");

    // Without the opt-in the legacy layout is not installable at all.
    env.Set(nullptr);
    EXPECT_EQ(router.LoadRouteTable(table), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(router.UsesLegacyLayout());

    router.Clear();
    EXPECT_FALSE(router.UsesLegacyLayout());
}

}  // namespace
}  // namespace mooncake::test
