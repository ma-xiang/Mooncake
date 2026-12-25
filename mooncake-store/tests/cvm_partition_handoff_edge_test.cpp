// Edge-case unit tests for the local partition handoff, complementing
// cvm_partition_handoff_test.cpp with the boundaries its happy paths skip:
// release chunking at exactly 128 ids, gaps and single-id ranges, the top of
// the id space, the range-acquire result contract, pending-partition state
// transitions, and the heartbeat loop's interval, backoff and kick
// arithmetic. Nothing here talks to etcd, a controller or a Transfer Engine.

#include "cvm/partition_migrator.h"
#include "cvm/partition_owner_heartbeat.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace mooncake::test {
namespace {

using cvm::PartitionMigrator;
using cvm::PartitionOwnerHeartbeat;
using mooncake::ErrorCode;

using RangeList = std::vector<std::pair<uint16_t, uint16_t>>;

PartitionMigrator::Config EdgeMigratorConfig() {
    PartitionMigrator::Config config;
    config.cluster_namespace = "ns";
    config.master_id = "m1";
    config.lease_id = 7;
    return config;
}

std::vector<uint16_t> EdgeRange(uint16_t first, uint16_t last) {
    std::vector<uint16_t> ids;
    for (uint16_t id = first; id <= last; ++id) {
        ids.push_back(id);
    }
    return ids;
}

template <typename Predicate>
bool EdgeWaitForWithin(std::chrono::milliseconds timeout, Predicate pred) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return pred();
}

template <typename Predicate>
bool EdgeWaitFor(Predicate pred) {
    return EdgeWaitForWithin(std::chrono::milliseconds(5000), pred);
}

// ---------------------------------------------------------------------------
// PartitionMigrator: release chunking and range boundaries
// ---------------------------------------------------------------------------

TEST(CvmPartitionHandoffEdgeTest, ReleaseRangesChunkAtExactly128Partitions) {
    PartitionMigrator migrator{EdgeMigratorConfig()};
    RangeList released_ranges;
    std::vector<uint16_t> released;
    migrator.SetOnAcquire([](uint16_t) { return ErrorCode::OK; });
    migrator.SetOnRelease(
        [&released](uint16_t id) { released.push_back(id); });
    migrator.SetOnReleaseRange(
        [&released_ranges](uint16_t first, uint16_t last) {
            released_ranges.emplace_back(first, last);
        });

    // A run of exactly 128 ids is a single chunk.
    EXPECT_EQ(migrator.Reconcile(EdgeRange(0, 127)), ErrorCode::OK);
    EXPECT_EQ(migrator.Reconcile({}), ErrorCode::OK);
    EXPECT_EQ(released_ranges, (RangeList{{0, 127}}));

    // One id more spills into a second, single-id chunk.
    released_ranges.clear();
    EXPECT_EQ(migrator.Reconcile(EdgeRange(0, 128)), ErrorCode::OK);
    EXPECT_EQ(migrator.Reconcile({}), ErrorCode::OK);
    EXPECT_EQ(released_ranges, (RangeList{{0, 127}, {128, 128}}));

    // The range hook wins over the per-partition hook in both rounds.
    EXPECT_TRUE(released.empty());
}

TEST(CvmPartitionHandoffEdgeTest, ReleaseRangesSplitAtGapsAndKeepSingleIds) {
    PartitionMigrator migrator{EdgeMigratorConfig()};
    RangeList released_ranges;
    std::vector<uint16_t> released;
    migrator.SetOnAcquire([](uint16_t) { return ErrorCode::OK; });
    migrator.SetOnRelease(
        [&released](uint16_t id) { released.push_back(id); });
    migrator.SetOnReleaseRange(
        [&released_ranges](uint16_t first, uint16_t last) {
            released_ranges.emplace_back(first, last);
        });

    // Unsorted input: 1-3 and 5-6 are runs, 10 stands alone.
    EXPECT_EQ(migrator.Reconcile({10, 1, 2, 3, 5, 6}), ErrorCode::OK);
    EXPECT_EQ(migrator.Reconcile({}), ErrorCode::OK);
    EXPECT_EQ(released_ranges, (RangeList{{1, 3}, {5, 6}, {10, 10}}));
    EXPECT_TRUE(released.empty());

    // Without the range hook the same release runs per partition, ascending.
    PartitionMigrator per_partition{EdgeMigratorConfig()};
    per_partition.SetOnAcquire([](uint16_t) { return ErrorCode::OK; });
    per_partition.SetOnRelease(
        [&released](uint16_t id) { released.push_back(id); });
    EXPECT_EQ(per_partition.Reconcile({1, 2, 3, 5, 6, 10}), ErrorCode::OK);
    EXPECT_EQ(per_partition.Reconcile({}), ErrorCode::OK);
    EXPECT_EQ(released, (std::vector<uint16_t>{1, 2, 3, 5, 6, 10}));
}

TEST(CvmPartitionHandoffEdgeTest, FullOwnershipReleasesInEightChunks) {
    PartitionMigrator migrator{EdgeMigratorConfig()};
    RangeList acquired_ranges;
    std::vector<size_t> result_sizes;
    RangeList released_ranges;
    size_t single_acquires = 0;
    migrator.SetOnAcquire([&single_acquires](uint16_t) {
        ++single_acquires;
        return ErrorCode::OK;
    });
    migrator.SetOnAcquireRange([&](uint16_t first, uint16_t last,
                                    std::vector<ErrorCode>& results) {
        acquired_ranges.emplace_back(first, last);
        result_sizes.push_back(results.size());
        return ErrorCode::OK;  // every pre-filled result stays OK
    });
    migrator.SetOnReleaseRange(
        [&released_ranges](uint16_t first, uint16_t last) {
            released_ranges.emplace_back(first, last);
        });

    const size_t partition_count = cvm::kPartitionCount;
    const auto all = EdgeRange(0, cvm::kPartitionCount - 1);
    EXPECT_EQ(migrator.Reconcile(all), ErrorCode::OK);
    // Acquire ranges are not chunked: one call with one result per id.
    EXPECT_EQ(acquired_ranges, (RangeList{{0, 1023}}));
    EXPECT_EQ(result_sizes, (std::vector<size_t>{partition_count}));
    EXPECT_EQ(single_acquires, static_cast<size_t>(0));

    // Release ranges are chunked at 128: 1024 ids are eight chunks.
    EXPECT_EQ(migrator.Reconcile({}), ErrorCode::OK);
    EXPECT_EQ(released_ranges, (RangeList{{0, 127},
                                          {128, 255},
                                          {256, 383},
                                          {384, 511},
                                          {512, 639},
                                          {640, 767},
                                          {768, 895},
                                          {896, 1023}}));
}

TEST(CvmPartitionHandoffEdgeTest, IdsAtTheTopOfTheIdSpaceDoNotWrapAround) {
    PartitionMigrator migrator{EdgeMigratorConfig()};
    RangeList released_ranges;
    migrator.SetOnAcquire([](uint16_t) { return ErrorCode::OK; });
    migrator.SetOnReleaseRange(
        [&released_ranges](uint16_t first, uint16_t last) {
            released_ranges.emplace_back(first, last);
        });

    // 65534 and 65535 are adjacent, but 65535 and 0 are not: the contiguity
    // check must not wrap around the 16-bit id space.
    EXPECT_EQ(migrator.Reconcile({0, 65535, 65534}), ErrorCode::OK);
    EXPECT_EQ(migrator.Reconcile({}), ErrorCode::OK);
    EXPECT_EQ(released_ranges, (RangeList{{0, 0}, {65534, 65535}}));
}

// ---------------------------------------------------------------------------
// PartitionMigrator: range-acquire result contract
// ---------------------------------------------------------------------------

TEST(CvmPartitionHandoffEdgeTest, AllOkRangeAcquireSkipsPerPartitionPath) {
    PartitionMigrator migrator{EdgeMigratorConfig()};
    std::vector<uint16_t> single;
    RangeList ranges;
    migrator.SetOnAcquire([&single](uint16_t id) {
        single.push_back(id);
        return ErrorCode::OK;
    });
    // The migrator pre-fills results with OK, so a hook that only reports
    // overall success makes every partition of the run ready.
    migrator.SetOnAcquireRange(
        [&ranges](uint16_t first, uint16_t last,
                  std::vector<ErrorCode>& results) {
            ranges.emplace_back(first, last);
            EXPECT_EQ(results.size(), static_cast<size_t>(last - first + 1));
            return ErrorCode::OK;
        });

    EXPECT_EQ(migrator.Reconcile(EdgeRange(200, 207)), ErrorCode::OK);
    EXPECT_EQ(ranges, (RangeList{{200, 207}}));
    EXPECT_TRUE(single.empty());

    // Everything is owned now, so a second round has nothing to do.
    EXPECT_EQ(migrator.Reconcile(EdgeRange(200, 207)), ErrorCode::OK);
    EXPECT_EQ(ranges.size(), static_cast<size_t>(1));
    EXPECT_TRUE(single.empty());
}

TEST(CvmPartitionHandoffEdgeTest, RangeAcquireWithTooManyResultsFallsBack) {
    PartitionMigrator migrator{EdgeMigratorConfig()};
    std::vector<uint16_t> single;
    RangeList ranges;
    migrator.SetOnAcquire([&single](uint16_t id) {
        single.push_back(id);
        return ErrorCode::OK;
    });
    migrator.SetOnAcquireRange([&ranges](uint16_t first, uint16_t last,
                                         std::vector<ErrorCode>& results) {
        ranges.emplace_back(first, last);
        results.push_back(ErrorCode::RPC_FAIL);  // one result too many
        return ErrorCode::OK;
    });

    // A results vector that is too long breaks the contract just like an
    // empty one, so the run is replayed per partition.
    EXPECT_EQ(migrator.Reconcile(EdgeRange(0, 7)), ErrorCode::OK);
    EXPECT_EQ(ranges, (RangeList{{0, 7}}));
    EXPECT_EQ(single, EdgeRange(0, 7));
}

TEST(CvmPartitionHandoffEdgeTest, OneRoundMixesRangeAndPerPartitionAcquires) {
    PartitionMigrator migrator{EdgeMigratorConfig()};
    std::vector<uint16_t> single;
    RangeList ranges;
    std::vector<size_t> result_sizes;
    migrator.SetOnAcquire([&single](uint16_t id) {
        single.push_back(id);
        return ErrorCode::OK;
    });
    migrator.SetOnAcquireRange([&](uint16_t first, uint16_t last,
                                    std::vector<ErrorCode>& results) {
        ranges.emplace_back(first, last);
        result_sizes.push_back(results.size());
        if (first == 0) {
            // Two ids of the first run are not ready.
            results[3] = ErrorCode::RPC_TIMEOUT;
            results[7] = ErrorCode::RPC_TIMEOUT;
        }
        return ErrorCode::OK;
    });

    std::vector<uint16_t> owned = EdgeRange(0, 9);
    owned.push_back(20);
    owned.push_back(21);
    for (uint16_t id = 100; id <= 110; ++id) {
        owned.push_back(id);
    }

    // The two long runs go through the range hook, the short one does not.
    EXPECT_EQ(migrator.Reconcile(owned), ErrorCode::RPC_TIMEOUT);
    EXPECT_EQ(ranges, (RangeList{{0, 9}, {100, 110}}));
    EXPECT_EQ(result_sizes, (std::vector<size_t>{10, 11}));
    EXPECT_EQ(single, (std::vector<uint16_t>{20, 21}));

    // Only 3 and 7 are still pending, and they retry one by one.
    ranges.clear();
    result_sizes.clear();
    single.clear();
    EXPECT_EQ(migrator.Reconcile(owned), ErrorCode::OK);
    EXPECT_TRUE(ranges.empty());
    EXPECT_TRUE(result_sizes.empty());
    EXPECT_EQ(single, (std::vector<uint16_t>{3, 7}));
}

TEST(CvmPartitionHandoffEdgeTest, RangeResultsReturnTheLastError) {
    // The error of the last failing id is the one returned.
    PartitionMigrator mixed{EdgeMigratorConfig()};
    mixed.SetOnAcquireRange([](uint16_t, uint16_t,
                               std::vector<ErrorCode>& results) {
        for (size_t i = 0; i < results.size(); ++i) {
            results[i] = i == 1u ? ErrorCode::RPC_TIMEOUT
                                 : ErrorCode::INTERNAL_ERROR;
        }
        return ErrorCode::OK;
    });
    EXPECT_EQ(mixed.Reconcile(EdgeRange(0, 7)), ErrorCode::INTERNAL_ERROR);

    // A single failing id keeps the run pending and retries it alone; with no
    // per-partition hook the retry is ready.
    PartitionMigrator head{EdgeMigratorConfig()};
    int range_calls = 0;
    head.SetOnAcquireRange([&range_calls](uint16_t, uint16_t,
                                          std::vector<ErrorCode>& results) {
        ++range_calls;
        results[0] = ErrorCode::RPC_FAIL;
        return ErrorCode::OK;
    });
    EXPECT_EQ(head.Reconcile(EdgeRange(0, 7)), ErrorCode::RPC_FAIL);
    EXPECT_EQ(range_calls, 1);
    EXPECT_EQ(head.Reconcile(EdgeRange(0, 7)), ErrorCode::OK);
    EXPECT_EQ(range_calls, 1);
}

TEST(CvmPartitionHandoffEdgeTest, FailedRangeAcquireWithoutFallbackIsReady) {
    PartitionMigrator migrator{EdgeMigratorConfig()};
    int range_calls = 0;
    migrator.SetOnAcquireRange(
        [&range_calls](uint16_t, uint16_t, std::vector<ErrorCode>&) {
            ++range_calls;
            return ErrorCode::RPC_FAIL;
        });

    // A long run falls back, and without a per-partition hook the fallback
    // treats every partition as ready.
    EXPECT_EQ(migrator.Reconcile(EdgeRange(0, 9)), ErrorCode::OK);
    EXPECT_EQ(range_calls, 1);

    // Owned now, so the failing range hook is not consulted again.
    EXPECT_EQ(migrator.Reconcile(EdgeRange(0, 9)), ErrorCode::OK);
    EXPECT_EQ(range_calls, 1);

    // A short run never reaches the range hook at all.
    EXPECT_EQ(migrator.Reconcile({50, 51, 52}), ErrorCode::OK);
    EXPECT_EQ(range_calls, 1);
}

// ---------------------------------------------------------------------------
// PartitionMigrator: pending state transitions
// ---------------------------------------------------------------------------

TEST(CvmPartitionHandoffEdgeTest, PendingPartitionsAreRebatchedWithNewGains) {
    PartitionMigrator migrator{EdgeMigratorConfig()};
    RangeList ranges;
    std::vector<uint16_t> single;
    bool fail_tail = true;
    migrator.SetOnAcquire([&single](uint16_t id) {
        single.push_back(id);
        return ErrorCode::OK;
    });
    migrator.SetOnAcquireRange([&ranges, &fail_tail](
                                   uint16_t first, uint16_t last,
                                   std::vector<ErrorCode>& results) {
        ranges.emplace_back(first, last);
        if (fail_tail) {
            for (size_t i = 0; i < results.size(); ++i) {
                if (first + i >= 5u) {
                    results[i] = ErrorCode::RPC_FAIL;
                }
            }
        }
        return ErrorCode::OK;
    });

    // 5..9 stay pending.
    EXPECT_EQ(migrator.Reconcile(EdgeRange(0, 9)), ErrorCode::RPC_FAIL);
    EXPECT_EQ(ranges, (RangeList{{0, 9}}));
    EXPECT_TRUE(single.empty());

    // The retried tail merges with the newly gained 10..15 into one range.
    fail_tail = false;
    EXPECT_EQ(migrator.Reconcile(EdgeRange(0, 15)), ErrorCode::OK);
    EXPECT_EQ(ranges, (RangeList{{0, 9}, {5, 15}}));
    EXPECT_TRUE(single.empty());
}

TEST(CvmPartitionHandoffEdgeTest, PendingPartitionsFollowTheOwnedSet) {
    PartitionMigrator migrator{EdgeMigratorConfig()};
    std::vector<uint16_t> attempts;
    std::vector<uint16_t> released;
    const std::set<uint16_t> failing = {2, 4};
    migrator.SetOnAcquire([&attempts, &failing](uint16_t id) {
        attempts.push_back(id);
        return failing.count(id) > 0u ? ErrorCode::RPC_FAIL : ErrorCode::OK;
    });
    migrator.SetOnRelease(
        [&released](uint16_t id) { released.push_back(id); });

    EXPECT_EQ(migrator.Reconcile({1, 2, 3, 4}), ErrorCode::RPC_FAIL);
    EXPECT_EQ(attempts, (std::vector<uint16_t>{1, 2, 3, 4}));

    // 2 left the owned set, 4 is still owned and still pending, 5 is new.
    attempts.clear();
    EXPECT_EQ(migrator.Reconcile({1, 3, 4, 5}), ErrorCode::RPC_FAIL);
    EXPECT_EQ(attempts, (std::vector<uint16_t>{4, 5}));

    // 4 left too. Only 5, which became ready, is released; a partition that
    // never became ready is never released.
    attempts.clear();
    EXPECT_EQ(migrator.Reconcile({1, 3}), ErrorCode::OK);
    EXPECT_TRUE(attempts.empty());
    EXPECT_EQ(released, (std::vector<uint16_t>{5}));

    // A released partition can be gained again.
    EXPECT_EQ(migrator.Reconcile({1, 3, 5}), ErrorCode::OK);
    EXPECT_EQ(attempts, (std::vector<uint16_t>{5}));
    EXPECT_EQ(released, (std::vector<uint16_t>{5}));
}

TEST(CvmPartitionHandoffEdgeTest, ReleasesRunBeforeAcquiresInOneRound) {
    PartitionMigrator migrator{EdgeMigratorConfig()};
    std::vector<std::string> events;
    migrator.SetOnAcquire([&events](uint16_t id) {
        events.push_back("acquire:" + std::to_string(id));
        return ErrorCode::OK;
    });
    migrator.SetOnRelease([&events](uint16_t id) {
        events.push_back("release:" + std::to_string(id));
    });

    EXPECT_EQ(migrator.Reconcile({1, 2, 3}), ErrorCode::OK);
    events.clear();

    // A handover in one round: the old owner stages its export before the new
    // owner pulls.
    EXPECT_EQ(migrator.Reconcile({1, 4, 5}), ErrorCode::OK);
    EXPECT_EQ(events, (std::vector<std::string>{"release:2", "release:3",
                                                "acquire:4", "acquire:5"}));
}

TEST(CvmPartitionHandoffEdgeTest, DuplicateOwnedPartitionsAreNotCollapsed) {
    PartitionMigrator migrator{EdgeMigratorConfig()};
    std::vector<uint16_t> acquired;
    std::vector<uint16_t> released;
    migrator.SetOnAcquire([&acquired](uint16_t id) {
        acquired.push_back(id);
        return ErrorCode::OK;
    });
    migrator.SetOnRelease(
        [&released](uint16_t id) { released.push_back(id); });

    // Reconcile assumes a set: a duplicate is acquired once per copy.
    EXPECT_EQ(migrator.Reconcile({2, 1, 1}), ErrorCode::OK);
    EXPECT_EQ(acquired, (std::vector<uint16_t>{1, 1, 2}));

    // The same multiset again is a no-op.
    acquired.clear();
    EXPECT_EQ(migrator.Reconcile({1, 2, 1}), ErrorCode::OK);
    EXPECT_TRUE(acquired.empty());
    EXPECT_TRUE(released.empty());

    // Dropping the duplicate releases the extra copy exactly once.
    EXPECT_EQ(migrator.Reconcile({1, 2}), ErrorCode::OK);
    EXPECT_TRUE(acquired.empty());
    EXPECT_EQ(released, (std::vector<uint16_t>{1}));
    EXPECT_EQ(migrator.Reconcile({1, 2}), ErrorCode::OK);
    EXPECT_EQ(released, (std::vector<uint16_t>{1}));
}

// ---------------------------------------------------------------------------
// PartitionOwnerHeartbeat
// ---------------------------------------------------------------------------

TEST(CvmPartitionHandoffEdgeTest, HeartbeatResolverReturningEmptyOwnsNothing) {
    PartitionOwnerHeartbeat::Config config;
    config.master_id = "m1";
    std::vector<uint16_t> owned = {3, 1, 2};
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
    EXPECT_EQ(acquired, (std::vector<uint16_t>{1, 2, 3}));

    // An empty resolver result means "owns nothing", not the static
    // "empty means every partition" default.
    owned.clear();
    EXPECT_EQ(heartbeat.PublishOnce(), ErrorCode::OK);
    EXPECT_EQ(released, (std::vector<uint16_t>{1, 2, 3}));

    // And it stays quiet while nothing is owned.
    EXPECT_EQ(heartbeat.PublishOnce(), ErrorCode::OK);
    EXPECT_EQ(acquired, (std::vector<uint16_t>{1, 2, 3}));
    EXPECT_EQ(released, (std::vector<uint16_t>{1, 2, 3}));
}

TEST(CvmPartitionHandoffEdgeTest, HeartbeatForwardsRangeHooksAndFallsBack) {
    PartitionOwnerHeartbeat::Config config;
    config.cluster_namespace = "ns";
    config.master_id = "m1";
    std::vector<uint16_t> owned = EdgeRange(0, 15);
    config.dynamic_partition_resolver = [&owned]() { return owned; };

    RangeList acquired_ranges;
    std::vector<size_t> result_sizes;
    RangeList released_ranges;
    std::vector<uint16_t> single_acquired;
    std::vector<uint16_t> single_released;
    bool range_fails = false;
    bool ready = false;
    config.on_partition_range_acquired =
        [&](uint16_t first, uint16_t last, std::vector<ErrorCode>& results) {
            acquired_ranges.emplace_back(first, last);
            result_sizes.push_back(results.size());
            return range_fails ? ErrorCode::RPC_FAIL : ErrorCode::OK;
        };
    config.on_partition_range_released = [&](uint16_t first, uint16_t last) {
        released_ranges.emplace_back(first, last);
    };
    config.on_partition_acquired = [&single_acquired, &ready](uint16_t id) {
        single_acquired.push_back(id);
        return ready ? ErrorCode::OK : ErrorCode::RPC_FAIL;
    };
    config.on_partition_released = [&single_released](uint16_t id) {
        single_released.push_back(id);
    };

    PartitionOwnerHeartbeat heartbeat(config);

    // A run of sixteen goes through the range hook only.
    EXPECT_EQ(heartbeat.PublishOnce(), ErrorCode::OK);
    EXPECT_EQ(acquired_ranges, (RangeList{{0, 15}}));
    EXPECT_EQ(result_sizes, (std::vector<size_t>{16}));
    EXPECT_TRUE(single_acquired.empty());

    // Losing every partition releases it as one range.
    owned.clear();
    EXPECT_EQ(heartbeat.PublishOnce(), ErrorCode::OK);
    EXPECT_EQ(released_ranges, (RangeList{{0, 15}}));
    EXPECT_TRUE(single_released.empty());

    // A failing range hook falls back to the per-partition hook, which fails
    // too, so nothing is owned yet.
    owned = EdgeRange(0, 15);
    range_fails = true;
    EXPECT_EQ(heartbeat.PublishOnce(), ErrorCode::RPC_FAIL);
    EXPECT_EQ(single_acquired, EdgeRange(0, 15));

    // The range hook is offered the run again, and the per-partition retry
    // finally makes it ready.
    ready = true;
    EXPECT_EQ(heartbeat.PublishOnce(), ErrorCode::OK);
    EXPECT_EQ(acquired_ranges, (RangeList{{0, 15}, {0, 15}, {0, 15}}));
    EXPECT_EQ(result_sizes, (std::vector<size_t>{16, 16, 16}));
    const auto once = EdgeRange(0, 15);
    std::vector<uint16_t> twice = once;
    twice.insert(twice.end(), once.begin(), once.end());
    EXPECT_EQ(single_acquired, twice);
}

TEST(CvmPartitionHandoffEdgeTest, HeartbeatDestructorStopsTheRunningLoop) {
    std::atomic<int> publishes{0};
    {
        PartitionOwnerHeartbeat::Config config;
        config.master_id = "m1";
        config.owned_partitions = {0};
        config.heartbeat_interval = std::chrono::milliseconds(60000);
        config.dynamic_partition_resolver = [&publishes]() {
            publishes.fetch_add(1);
            return std::vector<uint16_t>{0};
        };

        PartitionOwnerHeartbeat heartbeat(config);
        EXPECT_EQ(heartbeat.Start(), ErrorCode::OK);
        EXPECT_TRUE(
            EdgeWaitFor([&publishes] { return publishes.load() >= 1; }));
    }  // The destructor stops and joins the loop.

    const int settled = publishes.load();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_EQ(publishes.load(), settled);
}

TEST(CvmPartitionHandoffEdgeTest, HeartbeatRestartsAfterStop) {
    PartitionOwnerHeartbeat::Config config;
    config.master_id = "m1";
    config.owned_partitions = {0};
    config.heartbeat_interval = std::chrono::milliseconds(60000);
    std::atomic<int> publishes{0};
    std::atomic<int> acquired{0};
    config.dynamic_partition_resolver = [&publishes]() {
        publishes.fetch_add(1);
        return std::vector<uint16_t>{0};
    };
    config.on_partition_acquired = [&acquired](uint16_t) {
        acquired.fetch_add(1);
        return ErrorCode::OK;
    };

    PartitionOwnerHeartbeat heartbeat(config);
    EXPECT_EQ(heartbeat.Start(), ErrorCode::OK);
    EXPECT_TRUE(EdgeWaitFor([&publishes] { return publishes.load() >= 1; }));
    heartbeat.Stop();
    EXPECT_EQ(acquired.load(), 1);

    // A second Start spawns a fresh loop; the migrator state survives, so the
    // new loop has nothing to acquire.
    const int after_first_run = publishes.load();
    EXPECT_EQ(heartbeat.Start(), ErrorCode::OK);
    EXPECT_TRUE(EdgeWaitFor([&publishes, after_first_run] {
        return publishes.load() >= after_first_run + 1;
    }));
    heartbeat.Stop();
    EXPECT_EQ(acquired.load(), 1);
}

TEST(CvmPartitionHandoffEdgeTest, StopWakesALoopWaitingOnTheDefaultInterval) {
    PartitionOwnerHeartbeat::Config config;  // 5 s default interval
    config.master_id = "m1";
    config.owned_partitions = {0};
    std::atomic<int> publishes{0};
    config.dynamic_partition_resolver = [&publishes]() {
        publishes.fetch_add(1);
        return std::vector<uint16_t>{0};
    };

    PartitionOwnerHeartbeat heartbeat(config);
    EXPECT_EQ(heartbeat.Start(), ErrorCode::OK);
    EXPECT_TRUE(EdgeWaitFor([&publishes] { return publishes.load() >= 1; }));

    // Stop must not wait out the interval.
    const auto stop_started = std::chrono::steady_clock::now();
    heartbeat.Stop();
    const auto stop_elapsed =
        std::chrono::steady_clock::now() - stop_started;
    EXPECT_LT(stop_elapsed, std::chrono::milliseconds(3000));
}

TEST(CvmPartitionHandoffEdgeTest, KickBeforeStartIsHonoredOnce) {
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
    heartbeat.Kick();
    heartbeat.Kick();  // a flag, not a counter

    // The pending kick short-circuits the first wait: two publishes run back
    // to back, then the loop sleeps for the full interval.
    EXPECT_EQ(heartbeat.Start(), ErrorCode::OK);
    EXPECT_TRUE(EdgeWaitFor([&publishes] { return publishes.load() >= 2; }));
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_EQ(publishes.load(), 2);
    heartbeat.Stop();
}

TEST(CvmPartitionHandoffEdgeTest, KickResetsTheRetryBackoffWhileFailing) {
    PartitionOwnerHeartbeat::Config config;
    config.master_id = "m1";
    config.owned_partitions = {0};
    config.heartbeat_interval = std::chrono::milliseconds(60000);
    std::atomic<int> publishes{0};
    config.dynamic_partition_resolver = [&publishes]() {
        publishes.fetch_add(1);
        return std::vector<uint16_t>{0};
    };
    config.on_partition_acquired = [](uint16_t) { return ErrorCode::RPC_FAIL; };

    PartitionOwnerHeartbeat heartbeat(config);
    EXPECT_EQ(heartbeat.Start(), ErrorCode::OK);
    // The backoff doubles from the 100 ms minimum (100, 200, 400, 800), so by
    // the fifth publish the loop is about to sleep for 1.6 s.
    ASSERT_TRUE(EdgeWaitFor([&publishes] { return publishes.load() >= 5; }));

    heartbeat.Kick();
    ASSERT_TRUE(EdgeWaitForWithin(std::chrono::milliseconds(400),
                                  [&publishes] {
                                      return publishes.load() >= 6;
                                  }));
    // The kick also reset the backoff, so the next retry waits the 100 ms
    // minimum again instead of the grown delay.
    ASSERT_TRUE(EdgeWaitForWithin(std::chrono::milliseconds(400),
                                  [&publishes] {
                                      return publishes.load() >= 7;
                                  }));
    heartbeat.Stop();
}

TEST(CvmPartitionHandoffEdgeTest, RetriesAreCappedByAShortHeartbeatInterval) {
    PartitionOwnerHeartbeat::Config config;
    config.master_id = "m1";
    config.owned_partitions = {0};
    config.heartbeat_interval = std::chrono::milliseconds(20);
    std::atomic<int> publishes{0};
    config.dynamic_partition_resolver = [&publishes]() {
        publishes.fetch_add(1);
        return std::vector<uint16_t>{0};
    };
    config.on_partition_acquired = [](uint16_t) { return ErrorCode::RPC_FAIL; };

    PartitionOwnerHeartbeat heartbeat(config);
    EXPECT_EQ(heartbeat.Start(), ErrorCode::OK);
    // An interval below the 100 ms floor is both the minimum retry delay and
    // the backoff cap, so the doubled backoff never grows past it.
    EXPECT_TRUE(EdgeWaitForWithin(std::chrono::milliseconds(1000),
                                  [&publishes] {
                                      return publishes.load() >= 10;
                                  }));
    heartbeat.Stop();
}

TEST(CvmPartitionHandoffEdgeTest, ZeroIntervalLoopStillStops) {
    PartitionOwnerHeartbeat::Config config;
    config.master_id = "m1";
    config.owned_partitions = {0};
    config.heartbeat_interval = std::chrono::milliseconds(0);
    std::atomic<int> publishes{0};
    config.dynamic_partition_resolver = [&publishes]() {
        publishes.fetch_add(1);
        return std::vector<uint16_t>{0};
    };

    PartitionOwnerHeartbeat heartbeat(config);
    EXPECT_EQ(heartbeat.Start(), ErrorCode::OK);
    EXPECT_TRUE(EdgeWaitFor([&publishes] { return publishes.load() >= 2; }));
    heartbeat.Stop();

    const int settled = publishes.load();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_EQ(publishes.load(), settled);
}

}  // namespace
}  // namespace mooncake::test
