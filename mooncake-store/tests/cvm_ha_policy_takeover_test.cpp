// Unit tests for the takeover-path, readiness, route-table and planner
// branches in cvm/ha_policy.h that cvm_ha_policy_test.cpp and
// cvm_ha_policy_planner_test.cpp do not already exercise. Every function
// under test is pure, so the cases run without etcd, a Transfer Engine, a
// master process or a clock.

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
using cvm::TakeoverPath;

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
// BuildRouteTable
// ---------------------------------------------------------------------------

TEST(CvmHaPolicyTakeoverTest,
     RouteTableResolvesMigrationTargetsAndKeepsTheLastPartition) {
    MasterRegistration silent;
    silent.master_id = "silent";  // no address: the id is used verbatim

    auto to_unknown = Assign(1, "a", {}, 1, kMigrating);
    to_unknown.migrating_to_id = "ghost";  // never registered

    auto to_silent = Assign(2, "a", {}, 2, kMigrating);
    to_silent.migrating_to_id = "silent";  // registered without an address

    auto to_known = Assign(3, "a", {}, 9, kMigrating);
    to_known.migrating_to_id = "b";

    const auto last = static_cast<uint32_t>(cvm::kPartitionCount) - 1;
    const auto table = cvm::BuildRouteTable(
        {to_unknown, to_silent, to_known, Assign(last, "b", {}, 7),
         Assign(cvm::kPartitionCount, "b")},
        {silent, Member("a", 1), Member("b", 2)});

    ASSERT_EQ(table.entries.size(), 4u);
    EXPECT_EQ(table.entries[0].partition_id, 1u);
    EXPECT_EQ(table.entries[0].owner_id, "a");
    EXPECT_EQ(table.entries[0].owner_address, "a:9000");
    EXPECT_EQ(table.entries[0].epoch, 1u);
    EXPECT_EQ(table.entries[0].state, kMigrating);
    EXPECT_EQ(table.entries[0].migrating_to_address, "ghost");
    EXPECT_EQ(table.entries[1].partition_id, 2u);
    EXPECT_EQ(table.entries[1].epoch, 2u);
    EXPECT_EQ(table.entries[1].migrating_to_address, "silent");
    EXPECT_EQ(table.entries[2].partition_id, 3u);
    EXPECT_EQ(table.entries[2].epoch, 9u);
    EXPECT_EQ(table.entries[2].migrating_to_address, "b:9000");
    // The last partition of the layout is kept, one past it is dropped.
    EXPECT_EQ(table.entries[3].partition_id, last);
    EXPECT_EQ(table.entries[3].owner_id, "b");
    EXPECT_EQ(table.entries[3].owner_address, "b:9000");
    EXPECT_EQ(table.entries[3].epoch, 7u);
    EXPECT_EQ(table.entries[3].state, kStable);
    EXPECT_TRUE(table.entries[3].migrating_to_address.empty());
}

TEST(CvmHaPolicyTakeoverTest, RouteTableNeverResolvesAnEmptyOwnerToAMember) {
    MasterRegistration blank;
    blank.address = "blank:9000";  // an empty id is never looked up
    const auto table = cvm::BuildRouteTable({Assign(0, "")}, {blank});
    ASSERT_EQ(table.entries.size(), 1u);
    EXPECT_TRUE(table.entries[0].owner_id.empty());
    EXPECT_TRUE(table.entries[0].owner_address.empty());
    EXPECT_TRUE(table.entries[0].migrating_to_address.empty());
}

TEST(CvmHaPolicyTakeoverTest, RouteTableHonorsTheLayoutAssignmentCount) {
    // A fixed layout may publish fewer partitions than the default count.
    const cvm::PartitionLayout narrow{cvm::kPartitionLayoutVersion, 4, 0, 0, 0};
    auto table = cvm::BuildRouteTable(
        {Assign(3, "a"), Assign(4, "a"), Assign(0, "b")},
        {Member("a", 1), Member("b", 2)}, narrow);
    EXPECT_EQ(table.schema_version, cvm::kPartitionLayoutVersion);
    EXPECT_EQ(table.partition_count, 4u);
    EXPECT_EQ(table.legacy_hash_partition_count, 0u);
    ASSERT_EQ(table.entries.size(), 2u);
    EXPECT_EQ(table.entries[0].partition_id, 0u);
    EXPECT_EQ(table.entries[0].owner_address, "b:9000");
    EXPECT_EQ(table.entries[1].partition_id, 3u);
    EXPECT_EQ(table.entries[1].owner_address, "a:9000");

    // A legacy layout without ranks keeps no assignment at all.
    const cvm::PartitionLayout rankless{0, 0, 0, 0, 0};
    table = cvm::BuildRouteTable({Assign(0, "a")}, {Member("a", 1)}, rankless);
    EXPECT_EQ(table.schema_version, 0u);
    EXPECT_EQ(table.partition_count, 0u);
    EXPECT_TRUE(table.entries.empty());
}

// ---------------------------------------------------------------------------
// ShouldAcceptRouteRevision and IsColdAllocation
// ---------------------------------------------------------------------------

TEST(CvmHaPolicyTakeoverTest,
     RouteRevisionAcceptanceHandlesZeroAndExtremeRevisions) {
    EXPECT_FALSE(cvm::ShouldAcceptRouteRevision(0, 0));
    EXPECT_TRUE(cvm::ShouldAcceptRouteRevision(0, 1));
    EXPECT_FALSE(cvm::ShouldAcceptRouteRevision(1, 0));
    EXPECT_TRUE(cvm::ShouldAcceptRouteRevision(-1, 0));
    EXPECT_FALSE(cvm::ShouldAcceptRouteRevision(0, -1));
    EXPECT_TRUE(cvm::ShouldAcceptRouteRevision(INT64_MAX - 1, INT64_MAX));
    EXPECT_FALSE(cvm::ShouldAcceptRouteRevision(INT64_MAX, INT64_MAX));
    EXPECT_FALSE(cvm::ShouldAcceptRouteRevision(INT64_MAX, INT64_MIN));
}

TEST(CvmHaPolicyTakeoverTest, ColdAllocationIgnoresAnUnsetColdEpoch) {
    // No cold reset was ever recorded: nothing is cold, not even epoch zero.
    EXPECT_FALSE(cvm::IsColdAllocation(0, 0));
    EXPECT_FALSE(cvm::IsColdAllocation(1, 0));
    EXPECT_FALSE(cvm::IsColdAllocation(UINT64_MAX, 0));
    // Boundaries around the cold epoch.
    EXPECT_TRUE(cvm::IsColdAllocation(1, 2));
    EXPECT_FALSE(cvm::IsColdAllocation(2, 1));
    EXPECT_TRUE(cvm::IsColdAllocation(UINT64_MAX - 1, UINT64_MAX));
    EXPECT_FALSE(cvm::IsColdAllocation(UINT64_MAX, UINT64_MAX));
}

// ---------------------------------------------------------------------------
// ChooseTakeoverPath and TakeoverPathName
// ---------------------------------------------------------------------------

TEST(CvmHaPolicyTakeoverTest, TakeoverPathCoversEveryInputCombination) {
    struct Case {
        bool near_durable;
        bool live_standby;
        bool stalled_standby;
        bool should_wait;
        TakeoverPath expected;
        const char* name;
    };
    const Case cases[] = {
        // A near-durable standby short-circuits every other input.
        {true, false, false, false, TakeoverPath::kWarmStandby, "warm_standby"},
        {true, false, false, true, TakeoverPath::kWarmStandby, "warm_standby"},
        {true, false, true, false, TakeoverPath::kWarmStandby, "warm_standby"},
        {true, false, true, true, TakeoverPath::kWarmStandby, "warm_standby"},
        {true, true, false, false, TakeoverPath::kWarmStandby, "warm_standby"},
        {true, true, false, true, TakeoverPath::kWarmStandby, "warm_standby"},
        {true, true, true, false, TakeoverPath::kWarmStandby, "warm_standby"},
        {true, true, true, true, TakeoverPath::kWarmStandby, "warm_standby"},
        // Without a live standby there is nothing to wait for or to stall on.
        {false, false, false, false, TakeoverPath::kReplayNoStandby,
         "replay_no_standby"},
        {false, false, false, true, TakeoverPath::kReplayNoStandby,
         "replay_no_standby"},
        {false, false, true, false, TakeoverPath::kReplayNoStandby,
         "replay_no_standby"},
        {false, false, true, true, TakeoverPath::kReplayNoStandby,
         "replay_no_standby"},
        // A live standby that may still catch up is waited for.
        {false, true, false, true, TakeoverPath::kWaitForStandby,
         "waiting_for_standby"},
        {false, true, true, true, TakeoverPath::kWaitForStandby,
         "waiting_for_standby"},
        // Otherwise the replay path depends on the stall verdict.
        {false, true, false, false, TakeoverPath::kReplayStandbyHistoryLost,
         "replay_standby_history_lost"},
        {false, true, true, false, TakeoverPath::kReplayStandbyStalled,
         "replay_standby_stalled"},
    };

    for (const auto& c : cases) {
        SCOPED_TRACE(::testing::Message()
                     << c.near_durable << c.live_standby << c.stalled_standby
                     << c.should_wait);
        const auto path = cvm::ChooseTakeoverPath(
            c.near_durable, c.live_standby, c.stalled_standby, c.should_wait);
        EXPECT_EQ(path, c.expected);
        EXPECT_STREQ(cvm::TakeoverPathName(path), c.name);
    }
}

TEST(CvmHaPolicyTakeoverTest, TakeoverPathNameFallsBackForUnknownValues) {
    const auto out_of_range = static_cast<TakeoverPath>(42);
    EXPECT_STREQ(cvm::TakeoverPathName(out_of_range), "unknown");
    EXPECT_STREQ(cvm::TakeoverPathName(static_cast<TakeoverPath>(-1)),
                 "unknown");
}

// ---------------------------------------------------------------------------
// StandbyReplayStallTracker
// ---------------------------------------------------------------------------

TEST(CvmHaPolicyTakeoverTest, StallTrackerIgnoresUnconfirmedAndZeroProgress) {
    cvm::StandbyReplayStallTracker tracker;
    // A zero batch is not progress over the initial zero watermark.
    EXPECT_FALSE(tracker.Observe(0, false, true));    // stalled = 1
    EXPECT_FALSE(tracker.Observe(0, false, false));   // unconfirmed: unchanged
    EXPECT_FALSE(tracker.Observe(0, false, true));    // stalled = 2
    // Progress resets the counter even when the attempt is unconfirmed.
    EXPECT_FALSE(tracker.Observe(4, false, false));   // watermark = 4
    EXPECT_FALSE(tracker.Observe(4, false, true));    // stalled = 1
    EXPECT_FALSE(tracker.Observe(3, false, true));    // stalled = 2
    // Catching up resets the counter without lowering the watermark.
    EXPECT_FALSE(tracker.Observe(1, true, false));    // watermark stays 4
    EXPECT_FALSE(tracker.Observe(4, false, true));    // stalled = 1
    EXPECT_FALSE(tracker.Observe(4, false, true));    // stalled = 2
    EXPECT_TRUE(tracker.Observe(4, false, true));     // stalled = 3
    // The verdict sticks, confirmed or not, until the replica makes progress.
    EXPECT_TRUE(tracker.Observe(4, false, false));
    EXPECT_TRUE(tracker.Observe(0, false, true));
    EXPECT_FALSE(tracker.Observe(5, false, true));    // progress: reset
    EXPECT_FALSE(tracker.Observe(5, false, true));    // stalled = 1

    // The verdict is per tracker, not shared.
    cvm::StandbyReplayStallTracker fresh;
    EXPECT_FALSE(fresh.Observe(4, false, true));
}

// ---------------------------------------------------------------------------
// PartitionReadyValue and ClassifyPartitionReadiness
// ---------------------------------------------------------------------------

TEST(CvmHaPolicyTakeoverTest, ReadinessHandlesEmptyIdsAndSignedRevisions) {
    using cvm::ClassifyPartitionReadiness;
    using cvm::PartitionReadiness;
    using cvm::PartitionReadyValue;

    // An empty master id still yields a three-field value: "|0|0".
    EXPECT_EQ(PartitionReadyValue("", 0, 0), "|0|0");
    EXPECT_EQ(PartitionReadyValue("", 0, 0, true), "|0|0|cold");
    EXPECT_EQ(ClassifyPartitionReadiness("|0|0", "", 0, 0),
              PartitionReadiness::kReady);
    EXPECT_EQ(ClassifyPartitionReadiness("|0|0|cold", "", 0, 0),
              PartitionReadiness::kHistoryLost);
    EXPECT_EQ(ClassifyPartitionReadiness("|0|1", "", 0, 0),
              PartitionReadiness::kPending);
    // One extra separator, or one extra field, is not a match.
    EXPECT_EQ(ClassifyPartitionReadiness("||0|0", "", 0, 0),
              PartitionReadiness::kPending);
    EXPECT_EQ(ClassifyPartitionReadiness("|0|0|cold|", "", 0, 0),
              PartitionReadiness::kPending);

    // Revisions are signed etcd revisions and must round-trip verbatim.
    EXPECT_EQ(PartitionReadyValue("m", -1, -2), "m|-1|-2");
    EXPECT_EQ(PartitionReadyValue("m", -1, -2, true), "m|-1|-2|cold");
    EXPECT_EQ(ClassifyPartitionReadiness("m|-1|-2", "m", -1, -2),
              PartitionReadiness::kReady);
    EXPECT_EQ(ClassifyPartitionReadiness("m|-1|-2|cold", "m", -1, -2),
              PartitionReadiness::kHistoryLost);
    EXPECT_EQ(ClassifyPartitionReadiness("m|-1|-2", "m", -1, -1),
              PartitionReadiness::kPending);
    EXPECT_EQ(ClassifyPartitionReadiness("m|-1|-2", "m|-1", -2, -2),
              PartitionReadiness::kPending);
}

// ---------------------------------------------------------------------------
// PlanPartitionPruneChunk
// ---------------------------------------------------------------------------

TEST(CvmHaPolicyTakeoverTest, PruneChunkBoundariesAtTheLimitAndTheFloor) {
    // limit == pending: the whole window is deleted in one chunk.
    const auto exact = cvm::PlanPartitionPruneChunk(1, 3, 3);
    EXPECT_EQ(exact.pending_batches, 3u);
    EXPECT_EQ(exact.delete_count, 3u);
    // limit > pending: never more than the window.
    const auto capped = cvm::PlanPartitionPruneChunk(1, 3, 100);
    EXPECT_EQ(capped.pending_batches, 3u);
    EXPECT_EQ(capped.delete_count, 3u);
    // An unset first batch is never pruned, whatever the floor is.
    EXPECT_EQ(cvm::PlanPartitionPruneChunk(0, 0, 10).pending_batches, 0u);
    EXPECT_EQ(cvm::PlanPartitionPruneChunk(0, 0, 10).delete_count, 0u);
    EXPECT_EQ(cvm::PlanPartitionPruneChunk(1, 0, 10).delete_count, 0u);
    // The window is inclusive: floor - first_batch + 1.
    const auto window = cvm::PlanPartitionPruneChunk(2, 2, UINT64_MAX);
    EXPECT_EQ(window.pending_batches, 1u);
    EXPECT_EQ(window.delete_count, 1u);
}

// ---------------------------------------------------------------------------
// PlanLegacyRebalanceStep
// ---------------------------------------------------------------------------

TEST(CvmHaPolicyTakeoverTest, LegacyStepMovesAtTheSmallestAllowedLoadGap) {
    RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2)};
    in.assigns = {Assign(1, "a"), Assign(0, "a")};  // donor 2, receiver 0

    const auto move = cvm::PlanLegacyRebalanceStep(in);
    ASSERT_TRUE(move);
    EXPECT_EQ(move->donor_id, "a");
    EXPECT_EQ(move->receiver_id, "b");
    EXPECT_EQ(move->partition_id, 0u);  // lowest id among equal scores
    EXPECT_EQ(move->expected_epoch, 1u);

    // One partition on the receiver closes the gap to one: no move.
    in.assigns.push_back(Assign(2, "b"));
    EXPECT_FALSE(cvm::PlanLegacyRebalanceStep(in));
}

TEST(CvmHaPolicyTakeoverTest, LegacyStepBreaksRegistrationTiesByMasterId) {
    RebalanceInput in;
    // "b" is registered first in the input but shares its revision with "a":
    // the planner must order the pair by master id, not by input order.
    in.members = {Member("b", 5), Member("a", 5), Member("c", 1)};
    in.assigns = {Assign(0, "c"), Assign(1, "c"), Assign(2, "c"),
                  Assign(3, "c"), Assign(4, "c"), Assign(5, "a"),
                  Assign(6, "b")};

    const auto move = cvm::PlanLegacyRebalanceStep(in);
    ASSERT_TRUE(move);
    EXPECT_EQ(move->donor_id, "c");
    EXPECT_EQ(move->receiver_id, "a");  // equal load, lower master id
    EXPECT_EQ(move->partition_id, 0u);
    EXPECT_EQ(move->expected_epoch, 1u);
}

// ---------------------------------------------------------------------------
// PlanPartitionRebalanceStep
// ---------------------------------------------------------------------------

TEST(CvmHaPolicyTakeoverTest, FixedStepFallsThroughToTheNextDonor) {
    RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2), Member("c", 3),
                  Member("d", 4)};
    in.stable_members = in.eligible_receivers = {"a", "b", "c", "d"};
    in.assigns = FullAssigns("a");
    // 400 / 300 / 200 / 124 against a target of 256 each: "a" and "b" are
    // donors, "c" and "d" are receivers.
    for (uint32_t id = 400; id < 700; ++id) in.assigns[id].primary_id = "b";
    for (uint32_t id = 700; id < 900; ++id) in.assigns[id].primary_id = "c";
    for (uint32_t id = 900; id < cvm::kPartitionCount; ++id) {
        in.assigns[id].primary_id = "d";
    }
    // "a" has the largest surplus but nothing movable.
    for (uint32_t id = 0; id < 400; ++id) in.pinned_partitions.insert(id);

    const auto move = cvm::PlanPartitionRebalanceStep(in);
    ASSERT_TRUE(move);
    EXPECT_EQ(move->donor_id, "b");
    EXPECT_EQ(move->receiver_id, "d");
    EXPECT_EQ(move->partition_id, 400u);
    EXPECT_EQ(move->expected_epoch, 1u);
}

TEST(CvmHaPolicyTakeoverTest,
     FixedStepTriesTheNextReceiverWhenTheFirstHasNoCandidate) {
    RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2), Member("c", 3),
                  Member("d", 4)};
    in.stable_members = in.eligible_receivers = {"a", "b", "c", "d"};
    in.host_of = {{"d", "host-d"}, {"c", "host-c"}, {"s", "host-d"}};
    in.assigns = FullAssigns("a");
    for (uint32_t id = 400; id < 700; ++id) in.assigns[id].primary_id = "b";
    for (uint32_t id = 700; id < 900; ++id) in.assigns[id].primary_id = "c";
    for (uint32_t id = 900; id < cvm::kPartitionCount; ++id) {
        in.assigns[id].primary_id = "d";
    }
    // Every partition of "a" keeps a standby on "d"'s host, so the deepest
    // deficit has no candidate and the scan must fall through to "c".
    for (uint32_t id = 0; id < 400; ++id) in.assigns[id].standby_ids = {"s"};

    const auto move = cvm::PlanPartitionRebalanceStep(in);
    ASSERT_TRUE(move);
    EXPECT_EQ(move->donor_id, "a");
    EXPECT_EQ(move->receiver_id, "c");
    EXPECT_EQ(move->partition_id, 0u);
    EXPECT_EQ(move->expected_epoch, 1u);
}

TEST(CvmHaPolicyTakeoverTest,
     FixedStepRemainderDecidesWhichMembersAreReceivers) {
    RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2), Member("c", 3),
                  Member("d", 4), Member("e", 5)};
    in.stable_members = in.eligible_receivers = {"a", "b", "c", "d", "e"};
    in.assigns = FullAssigns("a");
    // 208 / 204 / 204 / 204 / 204. 1024 = 5 * 204 + 4, so the four most
    // loaded members must carry one extra partition: the target is 205 for
    // "a".."d" and 204 for "e". Adjusted loads are a=3, b=c=d=-1 and e=0,
    // which makes "e" neither a receiver nor a donor.
    for (uint32_t id = 208; id < 412; ++id) in.assigns[id].primary_id = "b";
    for (uint32_t id = 412; id < 616; ++id) in.assigns[id].primary_id = "c";
    for (uint32_t id = 616; id < 820; ++id) in.assigns[id].primary_id = "d";
    for (uint32_t id = 820; id < cvm::kPartitionCount; ++id) {
        in.assigns[id].primary_id = "e";
    }

    const auto move = cvm::PlanPartitionRebalanceStep(in);
    ASSERT_TRUE(move);
    EXPECT_EQ(move->donor_id, "a");
    EXPECT_EQ(move->receiver_id, "b");
    EXPECT_EQ(move->partition_id, 0u);

    // With "b", "c" and "d" ineligible the scan reaches "e", whose adjusted
    // load is exactly zero: the receiver loop stops and no donor is left.
    in.eligible_receivers = {"e"};
    EXPECT_FALSE(cvm::PlanPartitionRebalanceStep(in));
}

// ---------------------------------------------------------------------------
// Member predicates and preview records
// ---------------------------------------------------------------------------

TEST(CvmHaPolicyTakeoverTest, MemberLivenessIgnoresRoleAndAddress) {
    MasterRegistration standby;
    standby.master_id = "standby";
    standby.address = "standby:9000";
    standby.role = static_cast<int32_t>(cvm::MasterRole::kStandby);

    MasterRegistration addressless;
    addressless.master_id = "addressless";  // no address, no revision

    MasterRegistration blank;  // an empty id is still an id

    const std::vector<MasterRegistration> members = {standby, addressless,
                                                    blank};
    EXPECT_TRUE(cvm::IsMemberAlive(members, "standby"));
    EXPECT_TRUE(cvm::IsMemberAlive(members, "addressless"));
    EXPECT_TRUE(cvm::IsMemberAlive(members, ""));  // matches the last member
    EXPECT_FALSE(cvm::IsMemberAlive(members, "standby:9000"));  // not an id
    EXPECT_FALSE(cvm::IsMemberAlive(members, "standby "));

    // A missing revision is zero: equal revisions fall back to the id.
    MasterRegistration zero_b;
    zero_b.master_id = "b";
    MasterRegistration zero_a;
    zero_a.master_id = "a";
    EXPECT_TRUE(cvm::MasterRegistrationLess(zero_a, zero_b));
    EXPECT_FALSE(cvm::MasterRegistrationLess(zero_b, zero_a));
    EXPECT_FALSE(cvm::MasterRegistrationLess(zero_a, zero_a));
}

TEST(CvmHaPolicyTakeoverTest, RebalancePreviewDefaultsToRefreshing) {
    cvm::RebalancePreview preview;
    EXPECT_STREQ(preview.status, "refreshing");
    EXPECT_FALSE(preview.move.has_value());

    preview.move = cvm::RebalanceMove{7, "a", "b", 3};
    ASSERT_TRUE(preview.move.has_value());
    EXPECT_EQ(preview.move->partition_id, 7u);
    EXPECT_EQ(preview.move->donor_id, "a");
    EXPECT_EQ(preview.move->receiver_id, "b");
    EXPECT_EQ(preview.move->expected_epoch, 3u);
}

}  // namespace
}  // namespace mooncake::test
