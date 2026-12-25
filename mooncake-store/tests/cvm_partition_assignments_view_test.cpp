// Unit tests for the pure relation queries of cvm::PartitionAssignmentsView.

#include "cvm/cvm_controller.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace mooncake::test {
namespace {

using cvm::PartitionAssign;
using cvm::PartitionAssignmentsView;

PartitionAssign Assign(uint32_t partition_id, const std::string& primary,
                       std::vector<std::string> standbys,
                       const std::string& migrating_to = {}) {
    PartitionAssign a;
    a.partition_id = partition_id;
    a.primary_id = primary;
    a.standby_ids = std::move(standbys);
    a.migrating_to_id = migrating_to;
    a.state = static_cast<int32_t>(migrating_to.empty()
                                       ? cvm::PartitionState::kStable
                                       : cvm::PartitionState::kMigrating);
    return a;
}

TEST(CvmPartitionAssignmentsViewTest, RelationsFollowPrimaryStandbyAndTarget) {
    const PartitionAssignmentsView view(
        {Assign(0, "A", {"B"}), Assign(1, "B", {"C", "A"}, "C")}, true);
    const PartitionAssignmentsView empty({}, false);

    EXPECT_TRUE(view.active());
    EXPECT_TRUE(view.layout_loaded());
    EXPECT_FALSE(empty.active());
    EXPECT_FALSE(empty.layout_loaded());
    ASSERT_EQ(view.assigns().size(), 2u);
    EXPECT_EQ(view.assigns()[0].partition_id, 0u);

    EXPECT_TRUE(view.is_primary("A"));
    EXPECT_TRUE(view.is_primary("B"));
    EXPECT_FALSE(view.is_primary("C"));
    EXPECT_FALSE(view.is_primary("Z"));
    EXPECT_FALSE(empty.is_primary("A"));

    EXPECT_TRUE(view.is_migration_target("C"));
    EXPECT_FALSE(view.is_migration_target("A"));
    EXPECT_FALSE(view.is_migration_target("B"));

    uint32_t partition_id = 77;
    EXPECT_TRUE(view.is_standby("B", &partition_id));
    EXPECT_EQ(partition_id, 0u);
    EXPECT_TRUE(view.is_standby("A", &partition_id));
    EXPECT_EQ(partition_id, 1u);
    EXPECT_TRUE(view.is_standby("C"));
    partition_id = 77;
    EXPECT_FALSE(view.is_standby("Z", &partition_id));
    EXPECT_EQ(partition_id, 77u);  // untouched on a miss

    EXPECT_TRUE(view.is_assigned("A"));
    EXPECT_TRUE(view.is_assigned("B"));
    EXPECT_TRUE(view.is_assigned("C"));
    EXPECT_FALSE(view.is_assigned("Z"));
}

TEST(CvmPartitionAssignmentsViewTest, MigrationTargetIgnoresThePartitionState) {
    // A kStable assignment that still carries a target counts as a target:
    // the predicate does not gate on the partition state.
    PartitionAssign stale_target;
    stale_target.partition_id = 0;
    stale_target.primary_id = "A";
    stale_target.standby_ids = {"B"};
    stale_target.migrating_to_id = "D";
    stale_target.state = static_cast<int32_t>(cvm::PartitionState::kStable);
    const PartitionAssignmentsView view({stale_target}, true);
    EXPECT_TRUE(view.is_migration_target("D"));
    EXPECT_TRUE(view.is_assigned("D"));
    EXPECT_FALSE(view.is_primary("D"));
    EXPECT_FALSE(view.is_standby("D"));

    const PartitionAssignmentsView default_view;
    EXPECT_FALSE(default_view.active());
    EXPECT_FALSE(default_view.layout_loaded());
    EXPECT_TRUE(default_view.assigns().empty());
    EXPECT_FALSE(default_view.is_assigned("A"));
}

}  // namespace
}  // namespace mooncake::test
