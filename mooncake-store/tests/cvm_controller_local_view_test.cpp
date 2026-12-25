// Local (etcd-free) state of CvmController and PartitionAssignmentsView.
// Constructing the controller does not start any thread; every method below
// either reads its in-memory defaults or stops at the first failed etcd read.

#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <vector>

#include "cvm/cvm_controller.h"

namespace mooncake {
namespace cvm {
namespace {

CvmController::Config MakeConfig(MasterRole role = MasterRole::kPrimary) {
    CvmController::Config config;
    config.cluster_namespace = "cov-controller-local";
    config.master_id = "master-a";
    config.address = "127.0.0.1:5001";
    config.role = role;
    return config;
}

PartitionAssign MakeAssign(uint32_t partition_id, std::string primary,
                           std::vector<std::string> standbys,
                           int32_t state = 0,
                           std::string migrating_to = "") {
    PartitionAssign assign;
    assign.partition_id = partition_id;
    assign.primary_id = std::move(primary);
    assign.standby_ids = std::move(standbys);
    assign.state = state;
    assign.migrating_to_id = std::move(migrating_to);
    assign.epoch = 3;
    assign.mod_revision = 17;
    return assign;
}

TEST(CvmControllerLocalViewTest, FreshControllerReportsConfiguredDefaults) {
    CvmController controller(MakeConfig(MasterRole::kStandby));
    EXPECT_EQ(controller.GetCurrentRole(), MasterRole::kStandby);
    EXPECT_FALSE(controller.IsLeader());
    EXPECT_FALSE(controller.CanServe());
    EXPECT_FALSE(controller.IsSelfFenced());
    EXPECT_FALSE(controller.IsEtcdUnavailable());
    EXPECT_EQ(controller.RegistrationRevision(), 0);
    EXPECT_EQ(controller.GetLeaseId(), 0);
    EXPECT_TRUE(controller.GetLeaderId().empty());
    EXPECT_FALSE(controller.HasSeenPartitionAssignments());
}

TEST(CvmControllerLocalViewTest, CachedViewsAreEmptyBeforeAnyWatch) {
    CvmController controller(MakeConfig());
    EXPECT_FALSE(controller.HasCachedPartitionLayout());
    EXPECT_FALSE(controller.HasCachedPartitionAssigns());
    EXPECT_EQ(controller.GetCachedAssignmentRevision(), 0);
    EXPECT_EQ(controller.GetCachedAssignmentGeneration(), 0u);
    EXPECT_TRUE(controller.BuildPartitionAssignmentsView().assigns().empty());
    EXPECT_FALSE(controller.BuildPartitionAssignmentsView().active());
    EXPECT_FALSE(controller.BuildPartitionAssignmentsView().layout_loaded());

    PartitionAssign assign;
    EXPECT_FALSE(controller.GetCachedPartitionAssign(7, assign));
    // Layout() is a reference to the in-memory default layout.
    EXPECT_TRUE(controller.Layout().fixed_partitions());
}

TEST(CvmControllerLocalViewTest, GuardedEntriesRejectBeforeRegistration) {
    CvmController controller(MakeConfig());
    EXPECT_EQ(controller.PublishRouteTableIfMissing({}),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(controller.ReportPartitionReady(1, 3),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(controller.ReportPartitionReady(1, 3, true),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(controller.ReportAdoptedPartitionsReady({}),
              ErrorCode::INVALID_PARAMS);
}

TEST(CvmControllerLocalViewTest, AdminViewsAreUnavailableWithoutEtcd) {
    CvmController controller(MakeConfig());
    EXPECT_EQ(controller.GetStandbyCoverageSummary(), "unavailable");
    EXPECT_TRUE(controller.GetPrimaryAddress().empty());
    EXPECT_GE(controller.GetMillisSinceLastKeepalive(), 0);
}

TEST(CvmControllerLocalViewTest, SettersAndNotificationAreSafeOnFreshState) {
    CvmController controller(MakeConfig());
    int calls = 0;
    controller.SetPartitionsChangedCallback([&] { ++calls; });
    controller.SetDelegate(nullptr);
    controller.NotifyRebalanceControlChanged();
    controller.Stop();
    EXPECT_EQ(calls, 0);  // Notifying the control change is not a cache change.
}

TEST(CvmControllerLocalViewTest, MutualPairingToggleIsStableWithinTheProcess) {
    EXPECT_EQ(CvmController::StandbyMutualPairingEnabled(),
              CvmController::StandbyMutualPairingEnabled());
}

TEST(CvmControllerLocalViewTest, StopIsIdempotentWithoutStart) {
    CvmController controller(MakeConfig());
    controller.Stop();
    controller.Stop();
}

TEST(PartitionAssignmentsViewLocalTest, RelationshipQueriesCoverEveryRole) {
    std::vector<PartitionAssign> assigns = {
        MakeAssign(1, "master-a", {"master-b"}),
        MakeAssign(2, "master-b", {"master-c"}, 1, "master-a"),
        MakeAssign(3, "master-c", {}),
    };
    PartitionAssignmentsView view(std::move(assigns), true);
    EXPECT_TRUE(view.active());
    EXPECT_TRUE(view.layout_loaded());
    EXPECT_EQ(view.assigns().size(), 3u);
    EXPECT_EQ(view.assigns()[0].partition_id, 1u);

    EXPECT_TRUE(view.is_primary("master-a"));
    EXPECT_TRUE(view.is_primary("master-c"));
    EXPECT_FALSE(view.is_primary("unknown"));

    EXPECT_TRUE(view.is_migration_target("master-a"));
    EXPECT_FALSE(view.is_migration_target("master-b"));

    uint32_t partition = 0;
    EXPECT_TRUE(view.is_standby("master-b", &partition));
    EXPECT_EQ(partition, 1u);
    EXPECT_TRUE(view.is_standby("master-c"));
    EXPECT_FALSE(view.is_standby("master-a", &partition));

    EXPECT_TRUE(view.is_assigned("master-a"));
    EXPECT_TRUE(view.is_assigned("master-b"));
    EXPECT_TRUE(view.is_assigned("master-c"));
    EXPECT_FALSE(view.is_assigned("unknown"));
}

TEST(PartitionAssignmentsViewLocalTest, EmptyViewReportsNoRelationships) {
    PartitionAssignmentsView view;
    EXPECT_FALSE(view.active());
    EXPECT_FALSE(view.layout_loaded());
    EXPECT_TRUE(view.assigns().empty());
    EXPECT_FALSE(view.is_primary("any"));
    EXPECT_FALSE(view.is_migration_target("any"));
    EXPECT_FALSE(view.is_standby("any"));
    EXPECT_FALSE(view.is_assigned("any"));

    uint32_t partition = 99;
    EXPECT_FALSE(view.is_standby("any", &partition));
    EXPECT_EQ(partition, 99u);
}

TEST(PartitionAssignmentsViewLocalTest, LayoutFlagIsIndependentOfContent) {
    std::vector<PartitionAssign> assigns = {MakeAssign(1, "m", {})};
    PartitionAssignmentsView loaded(std::move(assigns), false);
    EXPECT_TRUE(loaded.active());
    EXPECT_FALSE(loaded.layout_loaded());
}

}  // namespace
}  // namespace cvm
}  // namespace mooncake
