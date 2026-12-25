// Unit tests for the local partition handoff: PartitionMigrator's
// gained/released diff with its per-partition and range hooks, and
// PartitionOwnerHeartbeat, which drives the migrator from the static or the
// dynamic owned-partition set. Neither talks to etcd, so the cases run
// in-process.

#include "cvm/partition_migrator.h"
#include "cvm/partition_owner_heartbeat.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace mooncake::test {
namespace {

using cvm::PartitionMigrator;
using cvm::PartitionOwnerHeartbeat;
using mooncake::ErrorCode;

PartitionMigrator::Config MigratorConfig() {
    PartitionMigrator::Config config;
    config.cluster_namespace = "ns";
    config.master_id = "m1";
    config.lease_id = 7;
    return config;
}

std::vector<uint16_t> Range(uint16_t first, uint16_t last) {
    std::vector<uint16_t> ids;
    for (uint16_t id = first; id <= last; ++id) {
        ids.push_back(id);
    }
    return ids;
}

template <typename Predicate>
bool WaitFor(Predicate pred) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return pred();
}

// ---------------------------------------------------------------------------
// PartitionMigrator
// ---------------------------------------------------------------------------

TEST(CvmPartitionHandoffTest, ReconcileAcquiresGainedAndReleasesLostPartitions) {
    PartitionMigrator migrator{MigratorConfig()};
    std::vector<uint16_t> acquired;
    std::vector<uint16_t> released;
    migrator.SetOnAcquire([&acquired](uint16_t id) {
        acquired.push_back(id);
        return ErrorCode::OK;
    });
    migrator.SetOnRelease(
        [&released](uint16_t id) { released.push_back(id); });

    EXPECT_EQ(migrator.Reconcile({5, 3, 4}), ErrorCode::OK);  // unsorted input
    EXPECT_EQ(acquired, (std::vector<uint16_t>{3, 4, 5}));
    EXPECT_TRUE(released.empty());

    acquired.clear();
    EXPECT_EQ(migrator.Reconcile({3, 4, 5}), ErrorCode::OK);  // idempotent
    EXPECT_TRUE(acquired.empty());
    EXPECT_TRUE(released.empty());

    EXPECT_EQ(migrator.Reconcile({4, 6}), ErrorCode::OK);
    EXPECT_EQ(acquired, (std::vector<uint16_t>{6}));
    EXPECT_EQ(released, (std::vector<uint16_t>{3, 5}));
}

TEST(CvmPartitionHandoffTest, ReconcileWithoutHooksTracksOwnershipSilently) {
    PartitionMigrator migrator{MigratorConfig()};
    EXPECT_EQ(migrator.Reconcile({7, 9}), ErrorCode::OK);
    EXPECT_EQ(migrator.Reconcile({7, 9}), ErrorCode::OK);
    EXPECT_EQ(migrator.Reconcile({}), ErrorCode::OK);
}

TEST(CvmPartitionHandoffTest, FailedAcquiresStayPendingAndAreRetried) {
    PartitionMigrator migrator{MigratorConfig()};
    std::vector<uint16_t> attempts;
    bool ready = false;
    migrator.SetOnAcquire([&attempts, &ready](uint16_t id) {
        attempts.push_back(id);
        return (ready || id == 2) ? ErrorCode::OK : ErrorCode::RPC_FAIL;
    });

    EXPECT_EQ(migrator.Reconcile({1, 2, 3}), ErrorCode::RPC_FAIL);
    EXPECT_EQ(attempts, (std::vector<uint16_t>{1, 2, 3}));

    // Only the partitions that are still pending are retried.
    attempts.clear();
    EXPECT_EQ(migrator.Reconcile({1, 2, 3}), ErrorCode::RPC_FAIL);
    EXPECT_EQ(attempts, (std::vector<uint16_t>{1, 3}));

    ready = true;
    attempts.clear();
    EXPECT_EQ(migrator.Reconcile({1, 2, 3}), ErrorCode::OK);
    EXPECT_EQ(attempts, (std::vector<uint16_t>{1, 3}));

    attempts.clear();
    EXPECT_EQ(migrator.Reconcile({1, 2, 3}), ErrorCode::OK);
    EXPECT_TRUE(attempts.empty());
}

TEST(CvmPartitionHandoffTest, ReconcileReturnsTheLastAcquireError) {
    PartitionMigrator migrator{MigratorConfig()};
    migrator.SetOnAcquire([](uint16_t id) {
        return id == 1 ? ErrorCode::INTERNAL_ERROR : ErrorCode::RPC_FAIL;
    });
    EXPECT_EQ(migrator.Reconcile({1, 2}), ErrorCode::RPC_FAIL);
}

TEST(CvmPartitionHandoffTest, ReleasesChunkAt128AndPreferTheRangeHook) {
    PartitionMigrator migrator{MigratorConfig()};
    std::vector<uint16_t> released;
    std::vector<std::pair<uint16_t, uint16_t>> released_ranges;
    migrator.SetOnAcquire([](uint16_t) { return ErrorCode::OK; });
    migrator.SetOnRelease([&released](uint16_t id) { released.push_back(id); });
    migrator.SetOnReleaseRange(
        [&released_ranges](uint16_t first, uint16_t last) {
            released_ranges.emplace_back(first, last);
        });

    EXPECT_EQ(migrator.Reconcile(Range(0, 299)), ErrorCode::OK);
    EXPECT_EQ(migrator.Reconcile({}), ErrorCode::OK);
    EXPECT_EQ(released_ranges,
              (std::vector<std::pair<uint16_t, uint16_t>>{
                  {0, 127}, {128, 255}, {256, 299}}));
    EXPECT_TRUE(released.empty());
}

TEST(CvmPartitionHandoffTest, ReleasesWithoutARangeHookRunPerPartition) {
    PartitionMigrator migrator{MigratorConfig()};
    std::vector<uint16_t> released;
    migrator.SetOnAcquire([](uint16_t) { return ErrorCode::OK; });
    migrator.SetOnRelease([&released](uint16_t id) { released.push_back(id); });

    EXPECT_EQ(migrator.Reconcile(Range(0, 129)), ErrorCode::OK);
    EXPECT_EQ(migrator.Reconcile({}), ErrorCode::OK);
    EXPECT_EQ(released, Range(0, 129));
}

TEST(CvmPartitionHandoffTest, LongGainedRangesUseTheRangeAcquireHook) {
    PartitionMigrator migrator{MigratorConfig()};
    std::vector<uint16_t> single;
    std::vector<std::pair<uint16_t, uint16_t>> ranges;
    migrator.SetOnAcquire([&single](uint16_t id) {
        single.push_back(id);
        return ErrorCode::OK;
    });
    migrator.SetOnAcquireRange([&ranges](uint16_t first, uint16_t last,
                                        std::vector<ErrorCode>& results) {
        ranges.emplace_back(first, last);
        for (size_t i = 0; i < results.size(); ++i) {
            results[i] = (first + i) % 2 == 0 ? ErrorCode::OK
                                              : ErrorCode::INTERNAL_ERROR;
        }
        return ErrorCode::OK;
    });

    // Runs shorter than eight stay on the per-partition path.
    EXPECT_EQ(migrator.Reconcile({1, 2, 3, 10, 11, 12, 13, 14, 15, 16}),
              ErrorCode::OK);
    EXPECT_TRUE(ranges.empty());
    EXPECT_EQ(single, (std::vector<uint16_t>{1, 2, 3, 10, 11, 12, 13, 14, 15,
                                             16}));

    // A run of eight uses the range hook; its per-partition results decide.
    single.clear();
    EXPECT_EQ(migrator.Reconcile(Range(100, 107)), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(ranges,
              (std::vector<std::pair<uint16_t, uint16_t>>{{100, 107}}));
    EXPECT_TRUE(single.empty());

    // The odd partitions are still pending and now retry one by one.
    ranges.clear();
    EXPECT_EQ(migrator.Reconcile(Range(100, 107)), ErrorCode::OK);
    EXPECT_TRUE(ranges.empty());
    EXPECT_EQ(single, (std::vector<uint16_t>{101, 103, 105, 107}));
}

TEST(CvmPartitionHandoffTest, FailedRangeAcquireFallsBackPerPartition) {
    std::vector<uint16_t> single;
    const auto on_acquire = [&single](uint16_t id) {
        single.push_back(id);
        return ErrorCode::OK;
    };

    PartitionMigrator failing{MigratorConfig()};
    failing.SetOnAcquire(on_acquire);
    failing.SetOnAcquireRange(
        [](uint16_t, uint16_t, std::vector<ErrorCode>&) {
            return ErrorCode::INTERNAL_ERROR;
        });
    EXPECT_EQ(failing.Reconcile(Range(0, 9)), ErrorCode::OK);
    EXPECT_EQ(single, Range(0, 9));

    // A hook that returns OK but breaks the results contract also falls back.
    single.clear();
    PartitionMigrator broken{MigratorConfig()};
    broken.SetOnAcquire(on_acquire);
    broken.SetOnAcquireRange(
        [](uint16_t, uint16_t, std::vector<ErrorCode>& results) {
            results.clear();
            return ErrorCode::OK;
        });
    EXPECT_EQ(broken.Reconcile(Range(0, 9)), ErrorCode::OK);
    EXPECT_EQ(single, Range(0, 9));
}

// ---------------------------------------------------------------------------
// PartitionOwnerHeartbeat
// ---------------------------------------------------------------------------

TEST(CvmPartitionHandoffTest, HeartbeatWithoutAnOwnedSetClaimsEveryPartition) {
    PartitionOwnerHeartbeat::Config config;
    config.master_id = "m1";
    size_t acquired = 0;
    config.on_partition_acquired = [&acquired](uint16_t) {
        ++acquired;
        return ErrorCode::OK;
    };

    PartitionOwnerHeartbeat heartbeat(config);
    EXPECT_EQ(heartbeat.PublishOnce(), ErrorCode::OK);
    EXPECT_EQ(acquired, static_cast<size_t>(cvm::kPartitionCount));
    EXPECT_EQ(heartbeat.PublishOnce(), ErrorCode::OK);  // idempotent
    EXPECT_EQ(acquired, static_cast<size_t>(cvm::kPartitionCount));
}

TEST(CvmPartitionHandoffTest, HeartbeatFollowsTheDynamicOwnershipResolver) {
    PartitionOwnerHeartbeat::Config config;
    config.cluster_namespace = "ns";
    config.master_id = "m1";
    config.owned_partitions = {1, 2, 3};
    std::vector<uint16_t> owned = {2, 3, 4};
    config.dynamic_partition_resolver = [&owned]() { return owned; };
    std::vector<uint16_t> acquired;
    std::vector<uint16_t> released;
    config.on_partition_acquired = [&acquired](uint16_t id) {
        acquired.push_back(id);
        return ErrorCode::OK;
    };
    config.on_partition_released = [&released](uint16_t id) {
        released.push_back(id);
    };

    PartitionOwnerHeartbeat heartbeat(config);
    EXPECT_EQ(heartbeat.PublishOnce(), ErrorCode::OK);
    // The resolver wins over the static set.
    EXPECT_EQ(acquired, (std::vector<uint16_t>{2, 3, 4}));

    owned = {3, 4, 5};
    EXPECT_EQ(heartbeat.PublishOnce(), ErrorCode::OK);
    EXPECT_EQ(acquired, (std::vector<uint16_t>{2, 3, 4, 5}));
    EXPECT_EQ(released, (std::vector<uint16_t>{2}));
}

TEST(CvmPartitionHandoffTest, HeartbeatReturnsTheAcquireErrorAndRetriesLater) {
    PartitionOwnerHeartbeat::Config config;
    config.master_id = "m1";
    config.owned_partitions = {1, 2};
    bool ready = false;
    std::vector<uint16_t> attempts;
    config.on_partition_acquired = [&attempts, &ready](uint16_t id) {
        attempts.push_back(id);
        return ready ? ErrorCode::OK : ErrorCode::RPC_FAIL;
    };

    PartitionOwnerHeartbeat heartbeat(config);
    EXPECT_EQ(heartbeat.PublishOnce(), ErrorCode::RPC_FAIL);
    EXPECT_EQ(attempts, (std::vector<uint16_t>{1, 2}));
    attempts.clear();
    EXPECT_EQ(heartbeat.PublishOnce(), ErrorCode::RPC_FAIL);
    EXPECT_EQ(attempts, (std::vector<uint16_t>{1, 2}));

    ready = true;
    attempts.clear();
    EXPECT_EQ(heartbeat.PublishOnce(), ErrorCode::OK);
    EXPECT_EQ(attempts, (std::vector<uint16_t>{1, 2}));
    attempts.clear();
    EXPECT_EQ(heartbeat.PublishOnce(), ErrorCode::OK);
    EXPECT_TRUE(attempts.empty());
}

TEST(CvmPartitionHandoffTest, HeartbeatLoopWakesOnKickAndStops) {
    PartitionOwnerHeartbeat::Config config;
    config.master_id = "m1";
    config.owned_partitions = {0};
    config.heartbeat_interval = std::chrono::milliseconds(60000);
    std::atomic<int> publishes{0};
    config.dynamic_partition_resolver = [&publishes]() {
        publishes.fetch_add(1);
        return std::vector<uint16_t>{0};
    };

    PartitionOwnerHeartbeat heartbeat(config);
    EXPECT_EQ(heartbeat.Start(), ErrorCode::OK);
    EXPECT_EQ(heartbeat.Start(), ErrorCode::OK);  // already running
    EXPECT_TRUE(WaitFor([&publishes] { return publishes.load() >= 1; }));

    heartbeat.Kick();
    EXPECT_TRUE(WaitFor([&publishes] { return publishes.load() >= 2; }));

    heartbeat.Stop();
    heartbeat.Stop();  // idempotent
    const int settled = publishes.load();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_EQ(publishes.load(), settled);
}

TEST(CvmPartitionHandoffTest, HeartbeatLoopRetriesFailuresBeforeTheInterval) {
    PartitionOwnerHeartbeat::Config config;
    config.master_id = "m1";
    config.owned_partitions = {0};
    config.heartbeat_interval = std::chrono::milliseconds(60000);
    std::atomic<int> publishes{0};
    std::atomic<bool> ready{false};
    config.dynamic_partition_resolver = [&publishes]() {
        publishes.fetch_add(1);
        return std::vector<uint16_t>{0};
    };
    config.on_partition_acquired = [&ready](uint16_t) {
        return ready.load() ? ErrorCode::OK : ErrorCode::RPC_FAIL;
    };

    PartitionOwnerHeartbeat heartbeat(config);
    EXPECT_EQ(heartbeat.Start(), ErrorCode::OK);
    // The first publish fails, so the loop retries after the 100 ms minimum
    // instead of waiting out the 60 s interval.
    EXPECT_TRUE(WaitFor([&publishes] { return publishes.load() >= 2; }));
    ready.store(true);
    heartbeat.Stop();
}

}  // namespace
}  // namespace mooncake::test
