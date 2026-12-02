#include "cvm/ha_policy.h"

#include <gtest/gtest.h>

#include <string>
#include <vector>

namespace mooncake::test {
namespace {

cvm::RingSlotAssign Assign(uint32_t rank, const std::string& primary,
                           std::vector<std::string> standbys = {},
                           uint64_t epoch = 1) {
    cvm::RingSlotAssign a;
    a.rank = rank;
    a.primary_id = primary;
    a.standby_ids = std::move(standbys);
    a.epoch = epoch;
    a.state = static_cast<int32_t>(cvm::SlotState::kStable);
    return a;
}

cvm::MasterRegistration Member(const std::string& id, int64_t rev) {
    cvm::MasterRegistration m;
    m.master_id = id;
    m.address = id;
    m.create_revision = rev;
    return m;
}

TEST(CvmHaPolicyTest, PartitionCountRaisedToExpectedSubmasters) {
    EXPECT_EQ(cvm::ResolvePartitionCountPolicy(2, 4, 1, 16384), 4u);
}

TEST(CvmHaPolicyTest, PartitionCountRaisedToLiveMembersWhenNoExpected) {
    EXPECT_EQ(cvm::ResolvePartitionCountPolicy(2, 0, 3, 16384), 3u);
}

TEST(CvmHaPolicyTest, PartitionCountKeptWhenAlreadyLarger) {
    EXPECT_EQ(cvm::ResolvePartitionCountPolicy(16, 4, 4, 16384), 16u);
}

TEST(CvmHaPolicyTest, PartitionCountClampedToSlotCount) {
    EXPECT_EQ(cvm::ResolvePartitionCountPolicy(1, 100, 0, 64), 64u);
    EXPECT_EQ(cvm::ResolvePartitionCountPolicy(0, 0, 0, 16384), 1u);
}

TEST(CvmHaPolicyTest, RouteTableSortedAndResolvesAddresses) {
    auto mig = Assign(0, "a");
    mig.state = static_cast<int32_t>(cvm::SlotState::kMigrating);
    mig.migrating_to_id = "b";
    auto table = cvm::BuildRouteTable({Assign(1, "b"), mig},
                                      {Member("a", 1), Member("b", 2)}, 2,
                                      16384);
    ASSERT_EQ(table.entries.size(), 2u);
    EXPECT_EQ(table.entries[0].rank, 0u);
    EXPECT_EQ(table.entries[0].owner_address, "a");
    EXPECT_EQ(table.entries[0].migrating_to_address, "b");
    EXPECT_EQ(table.entries[1].owner_id, "b");
    EXPECT_TRUE(table.entries[1].migrating_to_address.empty());
}

TEST(CvmHaPolicyTest, RouteTableDropsOutOfRangeRanks) {
    auto table = cvm::BuildRouteTable({Assign(0, "a"), Assign(5, "a")},
                                      {Member("a", 1)}, 2, 16384);
    ASSERT_EQ(table.entries.size(), 1u);
}

TEST(CvmHaPolicyTest, RouteTableMonotonicAcceptance) {
    EXPECT_TRUE(cvm::ShouldAcceptRouteRevision(4, 5));
    EXPECT_FALSE(cvm::ShouldAcceptRouteRevision(5, 5));
    EXPECT_FALSE(cvm::ShouldAcceptRouteRevision(6, 5));
}

TEST(CvmHaPolicyTest, RebalanceMovesFromLargestDonorToNewMember) {
    cvm::RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2), Member("c", 3)};
    for (uint32_t r = 0; r < 6; ++r) in.assigns.push_back(Assign(r, "a"));
    for (uint32_t r = 6; r < 12; ++r) in.assigns.push_back(Assign(r, "b"));
    auto move = cvm::PlanRebalanceStep(in);
    ASSERT_TRUE(move.has_value());
    EXPECT_EQ(move->donor_id, "a");
    EXPECT_EQ(move->receiver_id, "c");
}

TEST(CvmHaPolicyTest, RebalancePrefersRankWhereReceiverIsStandby) {
    cvm::RebalanceInput in;
    in.members = {Member("a", 1), Member("c", 3)};
    in.assigns = {Assign(0, "a"), Assign(1, "a"), Assign(2, "a", {"c"}, 7)};
    auto move = cvm::PlanRebalanceStep(in);
    ASSERT_TRUE(move.has_value());
    EXPECT_EQ(move->rank, 2u);
    EXPECT_EQ(move->expected_epoch, 7u);
}

TEST(CvmHaPolicyTest, RebalanceStopsWhenDonorOwnsOnlyOne) {
    cvm::RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2), Member("c", 3)};
    in.assigns = {Assign(0, "a"), Assign(1, "b")};
    EXPECT_FALSE(cvm::PlanRebalanceStep(in).has_value());
}

TEST(CvmHaPolicyTest, RebalanceStopsWhenBalanced) {
    cvm::RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2)};
    in.assigns = {Assign(0, "a"), Assign(1, "a"), Assign(2, "b")};
    EXPECT_FALSE(cvm::PlanRebalanceStep(in).has_value());
}

TEST(CvmHaPolicyTest, RebalanceSkipsPinnedRanks) {
    cvm::RebalanceInput in;
    in.members = {Member("a", 1), Member("c", 3)};
    in.assigns = {Assign(0, "a"), Assign(1, "a"), Assign(2, "a")};
    in.pinned_ranks = {0, 1, 2};
    EXPECT_FALSE(cvm::PlanRebalanceStep(in).has_value());
}

TEST(CvmHaPolicyTest, RebalanceCountsButSkipsMigratingRanks) {
    cvm::RebalanceInput in;
    in.members = {Member("a", 1), Member("c", 3)};
    in.assigns = {Assign(0, "a"), Assign(1, "a"), Assign(2, "a")};
    in.assigns[0].state = static_cast<int32_t>(cvm::SlotState::kMigrating);
    const auto move = cvm::PlanRebalanceStep(in);
    ASSERT_TRUE(move.has_value());
    EXPECT_EQ(move->rank, 1u);
}

TEST(CvmHaPolicyTest, ColdReclamationKeepsUnknownAndCurrentGenerations) {
    EXPECT_FALSE(cvm::IsColdAllocation(0, 12));
    EXPECT_TRUE(cvm::IsColdAllocation(11, 12));
    EXPECT_FALSE(cvm::IsColdAllocation(12, 12));
    EXPECT_FALSE(cvm::IsColdAllocation(13, 12));
}

TEST(CvmHaPolicyTest, ColdTakeoverWaitsForLiveStandby) {
    EXPECT_FALSE(cvm::CanStartColdTakeover(true, false));
    EXPECT_TRUE(cvm::CanStartColdTakeover(true, true));
    EXPECT_TRUE(cvm::CanStartColdTakeover(false, false));
}

TEST(CvmHaPolicyTest, RebalanceOnlyTargetsEligibleReceivers) {
    cvm::RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2), Member("c", 3)};
    for (uint32_t r = 0; r < 4; ++r) in.assigns.push_back(Assign(r, "a"));
    in.eligible_receivers = {"a", "b"};
    auto move = cvm::PlanRebalanceStep(in);
    ASSERT_TRUE(move.has_value());
    EXPECT_EQ(move->receiver_id, "b");
}

}  // namespace
}  // namespace mooncake::test
