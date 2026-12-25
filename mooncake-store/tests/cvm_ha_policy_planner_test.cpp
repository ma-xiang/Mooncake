// Unit tests for the partition rebalance planners and the route-table
// builder in cvm/ha_policy.h. Every function under test is pure, so the
// cases run without etcd, a master process or a clock.

#include "cvm/ha_policy.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace mooncake::test {
namespace {

using cvm::MasterRegistration;
using cvm::PartitionAssign;
using cvm::PartitionState;
using cvm::RebalanceInput;

constexpr int32_t kStable = static_cast<int32_t>(PartitionState::kStable);
constexpr int32_t kMigrating = static_cast<int32_t>(PartitionState::kMigrating);

PartitionAssign Assign(uint32_t partition_id, const std::string& primary,
                       std::vector<std::string> standbys = {},
                       uint64_t epoch = 1, int32_t state = kStable) {
    PartitionAssign a;
    a.partition_id = partition_id;
    a.primary_id = primary;
    a.standby_ids = std::move(standbys);
    a.epoch = epoch;
    a.state = state;
    return a;
}

MasterRegistration Member(const std::string& id, int64_t revision) {
    MasterRegistration m;
    m.master_id = id;
    m.address = id + ":9000";
    m.create_revision = revision;
    return m;
}

// Every fixed partition owned by `primary`, in ascending partition order.
std::vector<PartitionAssign> FullAssigns(const std::string& primary) {
    std::vector<PartitionAssign> assigns;
    assigns.reserve(cvm::kPartitionCount);
    for (uint32_t id = 0; id < cvm::kPartitionCount; ++id) {
        assigns.push_back(Assign(id, primary));
    }
    return assigns;
}

// ---------------------------------------------------------------------------
// PlanLegacyRebalanceStep
// ---------------------------------------------------------------------------

TEST(CvmHaPolicyPlannerTest, LegacyStepNeedsMembersADonorAndAReceiver) {
    RebalanceInput in;
    EXPECT_FALSE(cvm::PlanLegacyRebalanceStep(in));  // no members

    in.members = {Member("a", 1), Member("b", 2)};
    EXPECT_FALSE(cvm::PlanLegacyRebalanceStep(in));  // no assignments: no donor

    in.assigns = {Assign(0, "a"), Assign(1, "a"), Assign(2, "a")};
    in.eligible_receivers = {"ghost"};  // not a member: no receiver
    EXPECT_FALSE(cvm::PlanLegacyRebalanceStep(in));

    in.members = {Member("a", 1)};
    in.eligible_receivers.clear();
    EXPECT_FALSE(cvm::PlanLegacyRebalanceStep(in));  // donor == receiver

    in.members = {Member("a", 1), Member("b", 2)};
    in.assigns = {Assign(0, "a")};
    EXPECT_FALSE(cvm::PlanLegacyRebalanceStep(in));  // the donor owns one

    in.assigns = {Assign(0, "a"), Assign(1, "a"), Assign(2, "b")};
    EXPECT_FALSE(cvm::PlanLegacyRebalanceStep(in));  // load gap is one
}

TEST(CvmHaPolicyPlannerTest, LegacyStepScoresStandbyAndHostPlacement) {
    RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2)};
    in.host_of = {{"b", "host-1"}, {"c", "host-1"}, {"d", "host-2"}};
    in.assigns = {
        Assign(0, "a", {"b"}, 10),              // pinned below
        Assign(1, "a", {"b"}, 11, kMigrating),  // in flight
        Assign(5, "a", {"c"}, 15),              // standby shares receiver host
        Assign(4, "a", {"d"}, 14),              // standby on another host
        Assign(3, "a", {}, 13),                 // no standby
        Assign(2, "a", {"b"}, 12),              // receiver is the standby
        Assign(6, "b", {}, 20),
    };
    in.pinned_partitions = {0};

    const auto move = cvm::PlanLegacyRebalanceStep(in);
    ASSERT_TRUE(move);
    EXPECT_EQ(move->partition_id, 2u);
    EXPECT_EQ(move->donor_id, "a");
    EXPECT_EQ(move->receiver_id, "b");
    EXPECT_EQ(move->expected_epoch, 12u);
}

TEST(CvmHaPolicyPlannerTest, LegacyStepTieBreaksOnLowestPartitionId) {
    RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2)};
    // Input order is not sorted: a later entry with a lower id must win.
    in.assigns = {Assign(9, "a", {"c"}, 9), Assign(7, "a", {}, 7),
                  Assign(8, "a", {}, 8), Assign(6, "b", {}, 6)};
    const auto move = cvm::PlanLegacyRebalanceStep(in);
    ASSERT_TRUE(move);
    EXPECT_EQ(move->partition_id, 7u);
    EXPECT_EQ(move->expected_epoch, 7u);

    // With every donor partition excluded there is no candidate left.
    in.pinned_partitions = {7, 8, 9};
    EXPECT_FALSE(cvm::PlanLegacyRebalanceStep(in));
}

TEST(CvmHaPolicyPlannerTest,
     LegacyStepHonorsEligibleReceiversAndKnownPrimaries) {
    RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2), Member("c", 3)};
    in.assigns = {Assign(0, "ghost"), Assign(1, "ghost"), Assign(2, "ghost"),
                  Assign(3, "ghost"), Assign(4, "ghost"),
                  Assign(5, "a", {}, 5), Assign(6, "a", {}, 6),
                  Assign(7, "a", {}, 7), Assign(8, "b", {}, 8)};

    in.eligible_receivers = {"a"};
    EXPECT_FALSE(cvm::PlanLegacyRebalanceStep(in));  // donor is the receiver

    in.eligible_receivers = {"b"};
    auto move = cvm::PlanLegacyRebalanceStep(in);
    ASSERT_TRUE(move);
    // "ghost" is no member, so it never donates.
    EXPECT_EQ(move->donor_id, "a");
    EXPECT_EQ(move->receiver_id, "b");
    EXPECT_EQ(move->partition_id, 5u);

    in.eligible_receivers = {"b", "c"};
    move = cvm::PlanLegacyRebalanceStep(in);
    ASSERT_TRUE(move);
    // The emptiest eligible member receives.
    EXPECT_EQ(move->receiver_id, "c");
    EXPECT_EQ(move->partition_id, 5u);
}

TEST(CvmHaPolicyPlannerTest, LegacyStepBreaksLoadTiesByRegistrationOrder) {
    RebalanceInput in;
    in.members = {Member("late", 9), Member("newest", 10), Member("tail", 11),
                  Member("early", 1)};
    in.assigns = {Assign(0, "late"), Assign(1, "late"), Assign(2, "late"),
                  Assign(3, "early"), Assign(4, "early"), Assign(5, "early"),
                  Assign(6, "newest"), Assign(7, "tail")};

    const auto move = cvm::PlanLegacyRebalanceStep(in);
    ASSERT_TRUE(move);
    EXPECT_EQ(move->donor_id, "early");     // equal load, earlier registration
    EXPECT_EQ(move->receiver_id, "newest");  // equal load, earlier registration
    EXPECT_EQ(move->partition_id, 3u);
}

// ---------------------------------------------------------------------------
// PlanPartitionRebalanceStep
// ---------------------------------------------------------------------------

TEST(CvmHaPolicyPlannerTest, FixedStepRequiresStableEligibleAndFullCoverage) {
    RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2)};
    in.assigns = FullAssigns("a");
    EXPECT_FALSE(cvm::PlanPartitionRebalanceStep(in));  // no stable members

    in.stable_members = {"a", "b"};
    EXPECT_FALSE(cvm::PlanPartitionRebalanceStep(in));  // no eligible receivers

    in.eligible_receivers = {"b"};
    in.assigns.pop_back();
    EXPECT_FALSE(cvm::PlanPartitionRebalanceStep(in));  // 1023 assignments

    in.assigns = FullAssigns("a");
    in.stable_members = {"ghost"};  // none of the members is stable
    EXPECT_FALSE(cvm::PlanPartitionRebalanceStep(in));

    in.stable_members = {"a", "b"};
    EXPECT_TRUE(cvm::PlanPartitionRebalanceStep(in).has_value());
}

TEST(CvmHaPolicyPlannerTest, FixedStepReturnsNoMoveWhenLoadsAreBalanced) {
    RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2)};
    in.stable_members = in.eligible_receivers = {"a", "b"};
    in.assigns = FullAssigns("a");
    for (uint32_t id = 512; id < cvm::kPartitionCount; ++id) {
        in.assigns[id].primary_id = "b";
    }
    EXPECT_FALSE(cvm::PlanPartitionRebalanceStep(in));  // 512 / 512

    in.assigns = FullAssigns("a");  // a single stable member owns everything
    in.stable_members = in.eligible_receivers = {"a"};
    EXPECT_FALSE(cvm::PlanPartitionRebalanceStep(in));
}

TEST(CvmHaPolicyPlannerTest, FixedStepGivesTheRemainderToTheMostLoadedMember) {
    RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2), Member("c", 3)};
    in.stable_members = in.eligible_receivers = {"a", "b", "c"};
    in.assigns = FullAssigns("a");

    // 1024 = 3 * 341 + 1: the most loaded member keeps the extra partition.
    auto move = cvm::PlanPartitionRebalanceStep(in);
    ASSERT_TRUE(move);
    EXPECT_EQ(move->partition_id, 0u);
    EXPECT_EQ(move->donor_id, "a");
    EXPECT_EQ(move->receiver_id, "b");  // deepest deficit, earliest registration

    // A planned target already counts toward the receiver's load and takes
    // the partition out of the candidate set.
    in.planned_targets[0] = "b";
    move = cvm::PlanPartitionRebalanceStep(in);
    ASSERT_TRUE(move);
    EXPECT_EQ(move->partition_id, 1u);
    EXPECT_EQ(move->receiver_id, "c");
}

TEST(CvmHaPolicyPlannerTest, FixedStepIgnoresMembersThatAreNotStable) {
    RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2), Member("c", 3)};
    in.stable_members = {"a", "b"};
    in.eligible_receivers = {"b"};
    in.assigns = FullAssigns("a");
    in.assigns[1022].primary_id = "c";
    in.assigns[1023].primary_id = "c";

    const auto move = cvm::PlanPartitionRebalanceStep(in);
    ASSERT_TRUE(move);
    EXPECT_EQ(move->donor_id, "a");
    EXPECT_EQ(move->receiver_id, "b");
    EXPECT_EQ(move->partition_id, 0u);  // c's partitions are never counted

    in.stable_members = {"b", "c"};  // the only donor left has no surplus
    EXPECT_FALSE(cvm::PlanPartitionRebalanceStep(in));
}

TEST(CvmHaPolicyPlannerTest, FixedStepSkipsIneligibleReceivers) {
    RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2), Member("c", 3)};
    in.stable_members = {"a", "b", "c"};
    in.assigns = FullAssigns("a");

    in.eligible_receivers = {"c"};
    const auto move = cvm::PlanPartitionRebalanceStep(in);
    ASSERT_TRUE(move);
    // "b" has the same deficit but is not eligible.
    EXPECT_EQ(move->receiver_id, "c");
    EXPECT_EQ(move->partition_id, 0u);

    // Only a surplus member is eligible: the receiver scan stops at it.
    in.eligible_receivers = {"a"};
    EXPECT_FALSE(cvm::PlanPartitionRebalanceStep(in));
}

TEST(CvmHaPolicyPlannerTest, FixedStepRejectsStandbysOnTheReceiverHost) {
    RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2)};
    in.stable_members = {"a", "b"};
    in.eligible_receivers = {"b"};
    in.host_of = {{"b", "host-1"}, {"s1", "host-1"}, {"s2", "host-2"}};
    in.assigns = FullAssigns("a");
    in.assigns[0].standby_ids = {"s1"};  // shares the receiver's host
    in.assigns[1].standby_ids = {"b"};   // the receiver itself is fine
    in.assigns[2].standby_ids = {"s2"};  // another host

    const auto move = cvm::PlanPartitionRebalanceStep(in);
    ASSERT_TRUE(move);
    EXPECT_EQ(move->partition_id, 1u);
    EXPECT_EQ(move->receiver_id, "b");
}

TEST(CvmHaPolicyPlannerTest, FixedStepPrefersPreheatedStandbysThenLowestId) {
    // Candidates are scanned in input order, not by partition id.
    const auto plan = [](const std::set<uint32_t>& preheated) {
        RebalanceInput in;
        in.members = {Member("a", 1), Member("b", 2)};
        in.stable_members = {"a", "b"};
        in.eligible_receivers = {"b"};
        in.standby_near_durable = [&preheated](uint32_t id,
                                               const std::string& receiver) {
            return receiver == "b" && preheated.count(id) > 0;
        };
        std::vector<PartitionAssign> assigns;
        for (const uint32_t id : {3u, 1u, 2u, 0u}) {
            assigns.push_back(Assign(id, "a", {"b"}));
        }
        for (uint32_t id = 4; id < cvm::kPartitionCount; ++id) {
            assigns.push_back(Assign(id, "a"));
        }
        in.assigns = std::move(assigns);
        return cvm::PlanPartitionRebalanceStep(in);
    };

    auto move = plan({1, 3});  // both preheated: the lower id wins
    ASSERT_TRUE(move);
    EXPECT_EQ(move->partition_id, 1u);

    move = plan({3});  // a preheated best is never replaced by a cold candidate
    ASSERT_TRUE(move);
    EXPECT_EQ(move->partition_id, 3u);

    move = plan({});  // nothing preheated: the lowest id wins
    ASSERT_TRUE(move);
    EXPECT_EQ(move->partition_id, 0u);
}

TEST(CvmHaPolicyPlannerTest, FixedStepStopsWhenNoDonorHasASurplus) {
    RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2)};
    in.stable_members = {"a", "b"};
    in.eligible_receivers = {"b"};
    in.assigns = FullAssigns("a");
    for (uint32_t id = 768; id < cvm::kPartitionCount; ++id) {
        in.assigns[id].primary_id = "b";
    }
    for (uint32_t id = 0; id < 768; ++id) {
        in.pinned_partitions.insert(id);
    }

    // "a" has a surplus but nothing movable; "b" has no surplus to donate.
    EXPECT_FALSE(cvm::PlanPartitionRebalanceStep(in));

    in.pinned_partitions.erase(0);
    const auto move = cvm::PlanPartitionRebalanceStep(in);
    ASSERT_TRUE(move);
    EXPECT_EQ(move->partition_id, 0u);
    EXPECT_EQ(move->donor_id, "a");
    EXPECT_EQ(move->receiver_id, "b");
    EXPECT_EQ(move->expected_epoch, 1u);
}

TEST(CvmHaPolicyPlannerTest, FixedStepOrdersMembersByRegistrationRevision) {
    RebalanceInput in;
    in.members = {Member("late", 9), Member("early", 1)};
    in.stable_members = {"late", "early"};
    in.eligible_receivers = {"early"};
    in.assigns = FullAssigns("late");

    const auto move = cvm::PlanPartitionRebalanceStep(in);
    ASSERT_TRUE(move);
    EXPECT_EQ(move->donor_id, "late");
    EXPECT_EQ(move->receiver_id, "early");
    EXPECT_EQ(move->partition_id, 0u);
}

// ---------------------------------------------------------------------------
// BuildRouteTable and the small helpers around it
// ---------------------------------------------------------------------------

TEST(CvmHaPolicyPlannerTest, RouteTableResolvesUnknownAndEmptyOwners) {
    MasterRegistration silent;
    silent.master_id = "silent";  // no address: the id is used verbatim
    const auto table = cvm::BuildRouteTable(
        {Assign(2, "silent"), Assign(1, "stranger"), Assign(0, "")},
        {silent, Member("known", 1)});
    ASSERT_EQ(table.entries.size(), 3u);
    EXPECT_EQ(table.entries[0].partition_id, 0u);
    EXPECT_TRUE(table.entries[0].owner_id.empty());
    EXPECT_TRUE(table.entries[0].owner_address.empty());
    EXPECT_EQ(table.entries[1].owner_id, "stranger");
    EXPECT_EQ(table.entries[1].owner_address, "stranger");
    EXPECT_EQ(table.entries[2].owner_id, "silent");
    EXPECT_EQ(table.entries[2].owner_address, "silent");
}

TEST(CvmHaPolicyPlannerTest, RouteTableOmitsSelfMigrationAndKeepsLegacyLayout) {
    auto self = Assign(0, "a");
    self.migrating_to_id = "a";  // migrating to itself is not a handoff
    auto table = cvm::BuildRouteTable({self}, {Member("a", 1)});
    ASSERT_EQ(table.entries.size(), 1u);
    EXPECT_TRUE(table.entries[0].migrating_to_address.empty());
    EXPECT_EQ(table.entries[0].owner_address, "a:9000");

    const cvm::PartitionLayout legacy{0, 0, 1, 2,
                                      cvm::kLegacyHashPartitionCount};
    table = cvm::BuildRouteTable(
        {Assign(1, "a"), Assign(2, "b"), Assign(0, "b")},
        {Member("a", 1), Member("b", 2)}, legacy);
    EXPECT_EQ(table.schema_version, 0u);
    EXPECT_EQ(table.partition_count, 2u);
    EXPECT_EQ(table.legacy_hash_partition_count,
              cvm::kLegacyHashPartitionCount);
    ASSERT_EQ(table.entries.size(), 2u);  // partition 2 is outside the layout
    EXPECT_EQ(table.entries[0].partition_id, 0u);
    EXPECT_EQ(table.entries[0].owner_address, "b:9000");
    EXPECT_EQ(table.entries[1].partition_id, 1u);
    EXPECT_EQ(table.entries[1].owner_address, "a:9000");

    const auto fixed = cvm::BuildRouteTable({}, {});
    EXPECT_EQ(fixed.version, 0u);
    EXPECT_EQ(fixed.schema_version, cvm::kPartitionLayoutVersion);
    EXPECT_EQ(fixed.partition_count, cvm::kPartitionCount);
    EXPECT_EQ(fixed.legacy_hash_partition_count, 0u);
    EXPECT_TRUE(fixed.entries.empty());
}

TEST(CvmHaPolicyPlannerTest, StallTrackerKeepsTheHighestBatchAcrossCatchUp) {
    cvm::StandbyReplayStallTracker tracker;
    EXPECT_FALSE(tracker.Observe(20, false, true));
    EXPECT_FALSE(tracker.Observe(20, false, true));
    // Catching up on an older batch resets the stall counter and keeps the
    // highest observed batch.
    EXPECT_FALSE(tracker.Observe(5, true, true));
    EXPECT_FALSE(tracker.Observe(20, false, true));
    EXPECT_FALSE(tracker.Observe(20, false, true));
    EXPECT_TRUE(tracker.Observe(19, false, true));
}

TEST(CvmHaPolicyPlannerTest, PruneChunkHonorsAZeroLimit) {
    const auto none = cvm::PlanPartitionPruneChunk(1, 5, 0);
    EXPECT_EQ(none.pending_batches, 5u);
    EXPECT_EQ(none.delete_count, 0u);
}

}  // namespace
}  // namespace mooncake::test
