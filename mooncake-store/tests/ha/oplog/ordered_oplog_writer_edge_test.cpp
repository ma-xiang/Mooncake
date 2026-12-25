// Edge-case unit tests for the pure-logic parts of
// ha/oplog/ordered_oplog_writer.{h,cpp} that ordered_oplog_writer_test.cpp
// does not already exercise: construction limits, reservation ownership,
// prepare_entry, byte budgets on every commit path, sealing at the batch byte
// limit, the rejected-entry split path (empty rejection lists, finder errors,
// all-rejected batches, multi-round rejections), SetTerminalCallback replay,
// WaitDurable argument and result edges, IsCallbackThread, Start/Stop
// idempotence and the runtime snapshot.
// No etcd, network, Transfer Engine or master process is needed: the writer
// takes its batch-write function, rejected-entry finder and callbacks by
// injection, so everything stays in memory.
//
// The target does not need Mooncake::xxhash: digests come from
// ComputeOpLogChecksum, which lives in mooncake_store.

#include "ha/oplog/ordered_oplog_writer.h"

#include <gtest/gtest.h>

#include <async_simple/Future.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "ha_metric_manager.h"

namespace mooncake::test {
namespace {

class FakeBatchWriter {
   public:
    using Clock = std::chrono::steady_clock;

    ErrorCode Write(const OpLogBatchRecord& batch,
                    const DurablePrefix& expected_prefix) {
        std::unique_lock<std::mutex> lock(mutex_);
        attempt_times_.push_back(Clock::now());
        attempt_cv_.notify_all();
        while (blocked_) {
            blocked_write_active_ = true;
            blocked_cv_.notify_all();
            blocked_cv_.wait(lock);
        }
        blocked_write_active_ = false;
        if (next_error_ != ErrorCode::OK) {
            ErrorCode err = next_error_;
            next_error_ = ErrorCode::OK;
            return err;
        }
        if (failures_remaining_ > 0) {
            --failures_remaining_;
            return repeated_error_;
        }
        writes_.push_back({.batch = batch, .expected_prefix = expected_prefix});
        if (writes_.size() == block_after_writes_) blocked_ = true;
        cv_.notify_all();
        return ErrorCode::OK;
    }

    std::vector<OpLogBatchRecord> Batches() const {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<OpLogBatchRecord> batches;
        batches.reserve(writes_.size());
        for (const auto& write : writes_) {
            batches.push_back(write.batch);
        }
        return batches;
    }

    std::vector<DurablePrefix> ExpectedPrefixes() const {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<DurablePrefix> prefixes;
        prefixes.reserve(writes_.size());
        for (const auto& write : writes_) {
            prefixes.push_back(write.expected_prefix);
        }
        return prefixes;
    }

    bool WaitForWrites(size_t count, std::chrono::milliseconds timeout =
                                         std::chrono::milliseconds(1000)) {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, timeout,
                            [&] { return writes_.size() >= count; });
    }

    bool WaitForAttempts(size_t count, std::chrono::milliseconds timeout =
                                           std::chrono::milliseconds(5000)) {
        std::unique_lock<std::mutex> lock(mutex_);
        return attempt_cv_.wait_for(
            lock, timeout, [&] { return attempt_times_.size() >= count; });
    }

    std::vector<Clock::time_point> AttemptTimes() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return attempt_times_;
    }

    void FailNextWrite(ErrorCode err) {
        std::lock_guard<std::mutex> lock(mutex_);
        next_error_ = err;
    }
    void FailNextWrites(size_t count, ErrorCode err) {
        std::lock_guard<std::mutex> lock(mutex_);
        failures_remaining_ = count;
        repeated_error_ = err;
    }
    void AllowWrites() {
        std::lock_guard<std::mutex> lock(mutex_);
        next_error_ = ErrorCode::OK;
        failures_remaining_ = 0;
    }
    void BlockAfterWrites(size_t count) {
        std::lock_guard<std::mutex> lock(mutex_);
        block_after_writes_ = count;
    }
    void BlockWrites() {
        std::lock_guard<std::mutex> lock(mutex_);
        blocked_ = true;
    }
    void UnblockWrites() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            blocked_ = false;
        }
        blocked_cv_.notify_all();
    }
    bool WaitForBlockedWrite(
        std::chrono::milliseconds timeout = std::chrono::milliseconds(1000)) {
        std::unique_lock<std::mutex> lock(mutex_);
        return blocked_cv_.wait_for(lock, timeout,
                                    [&] { return blocked_write_active_; });
    }

   private:
    struct WriteRecord {
        OpLogBatchRecord batch;
        DurablePrefix expected_prefix;
    };

    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::condition_variable attempt_cv_;
    std::condition_variable blocked_cv_;
    std::vector<WriteRecord> writes_;
    std::vector<Clock::time_point> attempt_times_;
    ErrorCode next_error_{ErrorCode::OK};
    ErrorCode repeated_error_{ErrorCode::OK};
    size_t failures_remaining_{0};
    size_t block_after_writes_{0};
    bool blocked_{false};
    bool blocked_write_active_{false};
};

OpLogEntry MakeEntry(std::string key = "key", std::string payload = "value") {
    OpLogEntry entry;
    entry.timestamp_ms = 1234567890;
    entry.op_type = OpType::PUT_END;
    entry.tenant_id = "tenant";
    entry.object_key = std::move(key);
    entry.payload = std::move(payload);
    entry.checksum = ComputeOpLogChecksum(entry.payload);
    entry.prefix_hash = ComputeOpLogChecksum(entry.object_key);
    return entry;
}

// The writer's own accounting for one entry.
size_t EntryBytes(const OpLogEntry& entry) {
    return sizeof(entry) + entry.tenant_id.size() + entry.object_key.size() +
           entry.payload.size();
}

// Polls a state predicate with a generous deadline instead of a fixed sleep.
bool WaitUntil(const std::function<bool()>& predicate,
               std::chrono::milliseconds timeout = std::chrono::seconds(10)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!predicate()) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}

bool WaitForFuture(async_simple::Future<ErrorCode>& future,
                   std::chrono::milliseconds timeout = std::chrono::seconds(10)) {
    return WaitUntil([&future] { return future.hasResult(); }, timeout);
}

// Declared after the writer so it unblocks storage before the writer's
// destructor joins the storage thread, even when an assertion aborts a test.
struct UnblockOnExit {
    FakeBatchWriter& storage;
    ~UnblockOnExit() { storage.UnblockWrites(); }
};

}  // namespace

// ---------------------------------------------------------------------------
// Construction and configuration limits
// ---------------------------------------------------------------------------

TEST(OrderedOpLogWriterEdgeConfigTest, ZeroMaxEntriesPerBatchIsClampedToOne) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 0},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    // The zero cap is raised to one, so a two-entry group no longer fits.
    auto oversized = writer.ReserveBatch(2);
    ASSERT_FALSE(oversized.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, oversized.error());

    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    auto pending = writer.Commit(std::move(*reservation), MakeEntry("only"), {});
    ASSERT_TRUE(pending.has_value());
    EXPECT_EQ(1u, pending->sequence_id());

    ASSERT_TRUE(storage.WaitForWrites(1));
    writer.Stop();
    const auto batches = storage.Batches();
    ASSERT_EQ(1u, batches.size());
    ASSERT_EQ(1u, batches[0].entries.size());
    EXPECT_EQ("only", batches[0].entries[0].object_key);
}

TEST(OrderedOpLogWriterEdgeConfigTest, UnadvanceableBatchIdRejectsAdmission) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{
            .initial_durable_prefix = {.batch_id = UINT64_MAX, .last_seq = 7}},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    EXPECT_FALSE(writer.IsAccepting());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, writer.LastError());
    EXPECT_FALSE(writer.GetTerminalState().has_value());
    auto reservation = writer.Reserve();
    ASSERT_FALSE(reservation.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, reservation.error());
    auto group = writer.ReserveBatch(2);
    ASSERT_FALSE(group.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, group.error());

    // A restored sequence is already durable, even without a usable writer.
    auto covered = writer.AwaitDurable(7);
    ASSERT_TRUE(covered.hasResult());
    EXPECT_EQ(ErrorCode::OK, std::move(covered).get());

    writer.Start();
    writer.Stop();
    EXPECT_TRUE(storage.Batches().empty());
    auto uncovered = writer.AwaitDurable(8);
    ASSERT_TRUE(uncovered.hasResult());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS,
              std::move(uncovered).get());
}

// ---------------------------------------------------------------------------
// Reservation ownership and admission
// ---------------------------------------------------------------------------

TEST(OrderedOpLogWriterEdgeAdmissionTest,
     ForeignAndConsumedReservationsAreRejected) {
    FakeBatchWriter storage;
    const auto write = [&](const OpLogBatchRecord& batch,
                           const DurablePrefix& expected_prefix) {
        return storage.Write(batch, expected_prefix);
    };
    OrderedOpLogWriter owner(OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
                             write);
    OrderedOpLogWriter other(OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
                             write);

    // A default-constructed reservation never belonged to a writer.
    OrderedOpLogWriter::Reservation empty;
    const auto none = owner.Commit(std::move(empty), MakeEntry(), {});
    ASSERT_FALSE(none.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, none.error());
    OrderedOpLogWriter::Reservation empty_group;
    const auto none_group =
        owner.CommitBatch(std::move(empty_group), {MakeEntry()}, {});
    ASSERT_FALSE(none_group.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, none_group.error());
    OrderedOpLogWriter::PendingHandle handle;
    EXPECT_EQ(0u, handle.sequence_id());

    // Committing another writer's reservation must not consume it.
    auto foreign = owner.Reserve();
    ASSERT_TRUE(foreign.has_value());
    const auto wrong_writer = other.Commit(std::move(*foreign), MakeEntry(), {});
    ASSERT_FALSE(wrong_writer.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, wrong_writer.error());
    const auto wrong_group =
        other.CommitBatch(std::move(*foreign), {MakeEntry()}, {});
    ASSERT_FALSE(wrong_group.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, wrong_group.error());

    // The owner's slot is still held, so exactly one more fits.
    auto second = owner.Reserve();
    ASSERT_TRUE(second.has_value());
    // Aborting on the wrong writer only clears the handle: the owner's slot
    // stays accounted for and can no longer be released.
    other.Abort(std::move(*foreign));
    auto third = owner.Reserve();
    ASSERT_FALSE(third.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, third.error());

    // A consumed reservation cannot be replayed.
    const auto committed = owner.Commit(std::move(*second), MakeEntry(), {});
    ASSERT_TRUE(committed.has_value());
    const auto replayed = owner.Commit(std::move(*second), MakeEntry(), {});
    ASSERT_FALSE(replayed.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, replayed.error());
    owner.Abort(std::move(*second));
    EXPECT_TRUE(storage.Batches().empty());
}

TEST(OrderedOpLogWriterEdgeAdmissionTest, RepeatedAbortReleasesSlotsOnce) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    auto reservation = writer.ReserveBatch(2);
    ASSERT_TRUE(reservation.has_value());
    writer.Abort(std::move(*reservation));
    writer.Abort(std::move(*reservation));
    auto first = writer.ReserveBatch(2);
    ASSERT_TRUE(first.has_value());
    auto full = writer.Reserve();
    ASSERT_FALSE(full.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, full.error());

    // Consuming a reservation releases its slots exactly once, and aborting
    // the consumed handle afterwards must not release anything again.
    // Self-move-assignment must leave the reservation usable.
    *first = std::move(*first);
    const auto committed = writer.CommitBatch(
        std::move(*first), {MakeEntry("g1"), MakeEntry("g2")}, {});
    ASSERT_TRUE(committed.has_value());
    writer.Abort(std::move(*first));
    auto again = writer.ReserveBatch(2);
    ASSERT_TRUE(again.has_value());
    auto overflow = writer.Reserve();
    ASSERT_FALSE(overflow.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, overflow.error());
    EXPECT_TRUE(storage.Batches().empty());
}

TEST(OrderedOpLogWriterEdgeAdmissionTest, EntryValidationBoundaries) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 4},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    std::atomic<int> callbacks{0};
    const auto expect_rejected = [&](OpLogEntry entry) {
        auto reservation = writer.Reserve();
        ASSERT_TRUE(reservation.has_value());
        const auto rejected = writer.Commit(
            std::move(*reservation), std::move(entry),
            [&](const OpLogEntry&) { ++callbacks; });
        EXPECT_FALSE(rejected.has_value());
        EXPECT_EQ(ErrorCode::INVALID_PARAMS, rejected.error());
    };

    auto zero_op = MakeEntry();
    zero_op.op_type = static_cast<OpType>(0);
    expect_rejected(zero_op);
    auto max_op = MakeEntry();
    max_op.op_type = OpType::OP_TYPE_MAX;
    expect_rejected(max_op);
    auto reserved_tenant = MakeEntry();
    reserved_tenant.tenant_id = "_reserved";
    expect_rejected(reserved_tenant);
    auto control_tenant = MakeEntry();
    control_tenant.tenant_id = std::string("bad\x01" "tenant");
    expect_rejected(control_tenant);
    auto storage_mutation = MakeEntry();
    storage_mutation.op_type = OpType::OBJECT_STORAGE_MUTATION;
    storage_mutation.object_key.clear();
    expect_rejected(storage_mutation);
    auto long_key = MakeEntry();
    long_key.object_key.assign(kMaxOpLogObjectKeySize + 1, 'k');
    expect_rejected(long_key);
    EXPECT_EQ(0, callbacks.load());

    // The boundary values themselves are accepted and take one sequence.
    auto largest_op = MakeEntry();
    largest_op.op_type = OpType::VSEGMENT_RELEASE;
    largest_op.object_key.assign(kMaxOpLogObjectKeySize, 'k');
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    const auto accepted = writer.Commit(std::move(*reservation), largest_op, {});
    ASSERT_TRUE(accepted.has_value());
    EXPECT_EQ(1u, accepted->sequence_id());
    EXPECT_TRUE(storage.Batches().empty());
}

TEST(OrderedOpLogWriterEdgeAdmissionTest,
     SingleEntryAboveBatchByteLimitIsRejected) {
    FakeBatchWriter storage;
    const auto example = MakeEntry();
    const size_t one_entry_bytes = EntryBytes(example);
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2,
                                 .max_batch_bytes = one_entry_bytes - 1},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    const auto rejected = writer.Commit(std::move(*reservation), example, {});
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, rejected.error());

    // The reservation was released and nothing consumed a sequence id.
    auto next = writer.Reserve();
    ASSERT_TRUE(next.has_value());
    const auto pending = writer.Commit(std::move(*next), MakeEntry("", ""), {});
    ASSERT_TRUE(pending.has_value());
    EXPECT_EQ(1u, pending->sequence_id());

    writer.Start();
    ASSERT_TRUE(storage.WaitForWrites(1));
    writer.Stop();
    const auto batches = storage.Batches();
    ASSERT_EQ(1u, batches.size());
    ASSERT_EQ(1u, batches[0].entries.size());
    EXPECT_TRUE(batches[0].entries[0].object_key.empty());
}

TEST(OrderedOpLogWriterEdgeAdmissionTest, GroupByteBudgetAppliesToWholeGroup) {
    FakeBatchWriter storage;
    storage.BlockWrites();
    const auto first_entry = MakeEntry("aaa");
    const auto group_first = MakeEntry("bbb");
    const auto group_second = MakeEntry("ccc");
    const size_t first_bytes = EntryBytes(first_entry);
    const size_t group_bytes =
        EntryBytes(group_first) + EntryBytes(group_second);
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 4,
                                 .max_buffered_bytes = first_bytes +
                                                       group_bytes},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    UnblockOnExit unblock{storage};
    writer.Start();

    auto first = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*first), first_entry, {}).has_value());
    ASSERT_TRUE(storage.WaitForBlockedWrite());

    // A group that exactly fills the remaining budget is accepted.
    auto group = writer.ReserveBatch(2);
    ASSERT_TRUE(group.has_value());
    ASSERT_TRUE(writer
                    .CommitBatch(std::move(*group), {group_first, group_second},
                                 {})
                    .has_value());
    EXPECT_FALSE(writer.IsAccepting());

    // One byte more is refused, even for a single entry.
    auto overflow = writer.Reserve();
    ASSERT_TRUE(overflow.has_value());
    const auto rejected =
        writer.Commit(std::move(*overflow), MakeEntry("ddd"), {});
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, rejected.error());

    storage.UnblockWrites();
    ASSERT_TRUE(storage.WaitForWrites(2, std::chrono::seconds(5)));
    writer.Stop();
    const auto batches = storage.Batches();
    ASSERT_EQ(2u, batches.size());
    ASSERT_EQ(1u, batches[0].entries.size());
    EXPECT_EQ("aaa", batches[0].entries[0].object_key);
    ASSERT_EQ(2u, batches[1].entries.size());
    EXPECT_EQ("bbb", batches[1].entries[0].object_key);
    EXPECT_EQ("ccc", batches[1].entries[1].object_key);
}

TEST(OrderedOpLogWriterEdgeAdmissionTest, DefaultPartitionIsNeverPending) {
    FakeBatchWriter storage;
    storage.BlockWrites();
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 8},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    UnblockOnExit unblock{storage};
    writer.Start();

    EXPECT_TRUE(writer.IsPartitionDrained(UINT32_MAX));
    auto plain = writer.Reserve();
    ASSERT_TRUE(plain.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*plain), MakeEntry("plain"), {}).has_value());
    ASSERT_TRUE(storage.WaitForBlockedWrite());

    auto tracked_entry = MakeEntry("trk");
    tracked_entry.cvm_partition_id = 5;
    auto tracked = writer.Reserve();
    ASSERT_TRUE(tracked.has_value());
    ASSERT_TRUE(writer.Commit(std::move(*tracked), tracked_entry, {}).has_value());
    auto group = writer.ReserveBatch(2);
    ASSERT_TRUE(group.has_value());
    ASSERT_TRUE(writer
                    .CommitBatch(std::move(*group),
                                 {MakeEntry("g1"), MakeEntry("g2")}, {})
                    .has_value());

    // Entries without a CVM partition id are not accounted per partition.
    EXPECT_TRUE(writer.IsPartitionDrained(UINT32_MAX));
    EXPECT_FALSE(writer.IsPartitionDrained(5));
    EXPECT_TRUE(writer.IsPartitionDrained(6));

    storage.UnblockWrites();
    ASSERT_TRUE(storage.WaitForWrites(2, std::chrono::seconds(5)));
    writer.Stop();
    EXPECT_TRUE(writer.IsPartitionDrained(5));
    EXPECT_TRUE(writer.IsPartitionDrained(UINT32_MAX));
}

TEST(OrderedOpLogWriterEdgeAdmissionTest, PrepareEntryRewritesEntryBeforeSealing) {
    FakeBatchWriter storage;
    std::atomic<int> prepared{0};
    OrderedOpLogWriterConfig config{.max_entries_per_batch = 4};
    config.prepare_entry = [&](OpLogEntry& entry) {
        ++prepared;
        entry.tenant_id = "prepared";
        entry.payload += "-suffix";
        return ErrorCode::OK;
    };
    OrderedOpLogWriter writer(config, [&](const OpLogBatchRecord& batch,
                                          const DurablePrefix& expected_prefix) {
        return storage.Write(batch, expected_prefix);
    });
    writer.Start();

    auto single = writer.Reserve();
    ASSERT_TRUE(single.has_value());
    const auto pending =
        writer.Commit(std::move(*single), MakeEntry("k1", "p1"), {});
    ASSERT_TRUE(pending.has_value());
    auto group = writer.ReserveBatch(2);
    ASSERT_TRUE(group.has_value());
    const auto handles = writer.CommitBatch(
        std::move(*group), {MakeEntry("g1", "p2"), MakeEntry("g2", "p3")}, {});
    ASSERT_TRUE(handles.has_value());
    ASSERT_EQ(2u, handles->size());
    EXPECT_EQ(1u, pending->sequence_id());
    EXPECT_EQ(2u, (*handles)[0].sequence_id());
    EXPECT_EQ(3u, (*handles)[1].sequence_id());

    ASSERT_TRUE(storage.WaitForWrites(2, std::chrono::seconds(5)));
    writer.Stop();

    EXPECT_EQ(3, prepared.load());
    const auto batches = storage.Batches();
    ASSERT_EQ(2u, batches.size());
    ASSERT_EQ(1u, batches[0].entries.size());
    EXPECT_EQ("k1", batches[0].entries[0].object_key);
    EXPECT_EQ("p1-suffix", batches[0].entries[0].payload);
    ASSERT_EQ(2u, batches[1].entries.size());
    EXPECT_EQ("g1", batches[1].entries[0].object_key);
    EXPECT_EQ("g2", batches[1].entries[1].object_key);
    // The writer stamps the prepared entry, so the digest follows the new
    // payload and the local fence fields are cleared.
    for (const auto& batch : batches) {
        for (const auto& entry : batch.entries) {
            EXPECT_EQ("prepared", entry.tenant_id);
            EXPECT_EQ(0u, entry.timestamp_ms);
            EXPECT_EQ(0u, entry.prefix_hash);
            EXPECT_TRUE(VerifyOpLogChecksum(entry));
        }
    }
}

TEST(OrderedOpLogWriterEdgeAdmissionTest, PrepareEntryFailureReleasesReservation) {
    FakeBatchWriter storage;
    std::atomic<int> prepared{0};
    OrderedOpLogWriterConfig config{.max_entries_per_batch = 2};
    config.prepare_entry = [&](OpLogEntry& entry) {
        ++prepared;
        if (entry.object_key == "bad") return ErrorCode::INVALID_KEY;
        return ErrorCode::OK;
    };
    OrderedOpLogWriter writer(config, [&](const OpLogBatchRecord& batch,
                                          const DurablePrefix& expected_prefix) {
        return storage.Write(batch, expected_prefix);
    });

    auto single = writer.Reserve();
    ASSERT_TRUE(single.has_value());
    const auto rejected =
        writer.Commit(std::move(*single), MakeEntry("bad"), {});
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(ErrorCode::INVALID_KEY, rejected.error());

    // A group is refused as a whole when a later member fails to prepare.
    auto group = writer.ReserveBatch(2);
    ASSERT_TRUE(group.has_value());
    const auto rejected_group = writer.CommitBatch(
        std::move(*group), {MakeEntry("ok1"), MakeEntry("bad")}, {});
    ASSERT_FALSE(rejected_group.has_value());
    EXPECT_EQ(ErrorCode::INVALID_KEY, rejected_group.error());
    EXPECT_EQ(3, prepared.load());

    // Both reservations were released, so the full cap is available again
    // and no sequence id was consumed.
    auto first = writer.Reserve();
    auto second = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    const auto pending = writer.Commit(std::move(*first), MakeEntry("good"), {});
    ASSERT_TRUE(pending.has_value());
    EXPECT_EQ(1u, pending->sequence_id());

    writer.Start();
    ASSERT_TRUE(storage.WaitForWrites(1));
    writer.Stop();
    const auto batches = storage.Batches();
    ASSERT_EQ(1u, batches.size());
    ASSERT_EQ(1u, batches[0].entries.size());
    EXPECT_EQ("good", batches[0].entries[0].object_key);
}

TEST(OrderedOpLogWriterEdgeAdmissionTest,
     CommitBatchRejectsInvalidMemberWithoutConsumingSequences) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });

    auto group = writer.ReserveBatch(2);
    ASSERT_TRUE(group.has_value());
    auto invalid = MakeEntry("second");
    invalid.tenant_id = "_reserved";
    const auto rejected = writer.CommitBatch(std::move(*group),
                                             {MakeEntry("first"), invalid}, {});
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, rejected.error());

    // The whole group was refused and its slots returned.
    auto next = writer.ReserveBatch(2);
    ASSERT_TRUE(next.has_value());
    const auto pending = writer.CommitBatch(
        std::move(*next), {MakeEntry("aaa"), MakeEntry("bbb")}, {});
    ASSERT_TRUE(pending.has_value());
    ASSERT_EQ(2u, pending->size());
    EXPECT_EQ(1u, (*pending)[0].sequence_id());
    EXPECT_EQ(2u, (*pending)[1].sequence_id());
    EXPECT_TRUE(storage.Batches().empty());
}

TEST(OrderedOpLogWriterEdgeAdmissionTest,
     CommitBatchRejectsGroupAfterTerminalState) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 3},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    storage.FailNextWrite(ErrorCode::ETCD_TRANSACTION_FAIL);
    writer.Start();

    auto failing = writer.Reserve();
    auto held = writer.ReserveBatch(2);
    ASSERT_TRUE(failing.has_value());
    ASSERT_TRUE(held.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*failing), MakeEntry("fail"), {}).has_value());
    ASSERT_TRUE(
        WaitUntil([&] { return writer.GetTerminalState().has_value(); }));

    const auto rejected = writer.CommitBatch(
        std::move(*held), {MakeEntry("aaa"), MakeEntry("bbb")}, {});
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, rejected.error());
    // The slots went back, but admission itself stays closed with the
    // terminal error.
    auto after = writer.ReserveBatch(2);
    ASSERT_FALSE(after.has_value());
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, after.error());
    writer.Stop();
    EXPECT_TRUE(storage.Batches().empty());
}

TEST(OrderedOpLogWriterEdgeAdmissionTest, StopRejectsUncommittedGroup) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();
    auto group = writer.ReserveBatch(2);
    ASSERT_TRUE(group.has_value());
    writer.Stop();

    const auto rejected = writer.CommitBatch(
        std::move(*group), {MakeEntry("aaa"), MakeEntry("bbb")}, {});
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, rejected.error());
    EXPECT_TRUE(storage.Batches().empty());

    // Restarting after Stop is a no-op and admission stays closed.
    writer.Start();
    EXPECT_FALSE(writer.IsAccepting());
    EXPECT_FALSE(writer.Reserve().has_value());
}

// ---------------------------------------------------------------------------
// Sealing and the storage loop
// ---------------------------------------------------------------------------

TEST(OrderedOpLogWriterEdgeLoopTest, SealingStopsAtBatchByteLimit) {
    FakeBatchWriter storage;
    storage.BlockWrites();
    const size_t entry_bytes = EntryBytes(MakeEntry("k1"));
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 4,
                                 .max_batch_bytes = entry_bytes + 1},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    UnblockOnExit unblock{storage};
    writer.Start();

    auto first = writer.Reserve();
    auto second = writer.Reserve();
    auto third = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    ASSERT_TRUE(third.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*first), MakeEntry("k1"), {}).has_value());
    ASSERT_TRUE(storage.WaitForBlockedWrite());
    ASSERT_TRUE(
        writer.Commit(std::move(*second), MakeEntry("k2"), {}).has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*third), MakeEntry("k3"), {}).has_value());

    // Two entries fit individually but not together, so each queued entry
    // is sealed into its own record.
    storage.UnblockWrites();
    ASSERT_TRUE(storage.WaitForWrites(3, std::chrono::seconds(5)));
    writer.Stop();

    const auto batches = storage.Batches();
    ASSERT_EQ(3u, batches.size());
    for (const auto& batch : batches) {
        ASSERT_EQ(1u, batch.entries.size());
    }
    EXPECT_EQ("k1", batches[0].entries[0].object_key);
    EXPECT_EQ("k2", batches[1].entries[0].object_key);
    EXPECT_EQ("k3", batches[2].entries[0].object_key);
    EXPECT_EQ(1u, batches[0].batch_id);
    EXPECT_EQ(2u, batches[1].batch_id);
    EXPECT_EQ(3u, batches[2].batch_id);
    EXPECT_EQ(3u, batches[2].last_seq);

    // Each write was offered the durable prefix left by the previous one.
    const auto prefixes = storage.ExpectedPrefixes();
    ASSERT_EQ(3u, prefixes.size());
    EXPECT_EQ(0u, prefixes[0].batch_id);
    EXPECT_EQ(0u, prefixes[0].last_seq);
    EXPECT_EQ(1u, prefixes[1].batch_id);
    EXPECT_EQ(1u, prefixes[1].last_seq);
    EXPECT_EQ(2u, prefixes[2].batch_id);
    EXPECT_EQ(2u, prefixes[2].last_seq);
}

TEST(OrderedOpLogWriterEdgeLoopTest, RepeatedStartAndStopAreNoOps) {
    FakeBatchWriter storage;
    std::atomic<int> callbacks{0};
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();
    writer.Start();
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    ASSERT_TRUE(writer
                    .Commit(std::move(*reservation), MakeEntry("k1"),
                            [&](const OpLogEntry&) { ++callbacks; })
                    .has_value());
    ASSERT_TRUE(storage.WaitForWrites(1));
    writer.Stop();
    writer.Stop();
    EXPECT_EQ(1, callbacks.load());
    EXPECT_EQ(1u, storage.Batches().size());
}

// ---------------------------------------------------------------------------
// Rejected-entry split path
// ---------------------------------------------------------------------------

TEST(OrderedOpLogWriterEdgeRejectionTest,
     EmptyRejectionListRetriesWithoutFiltering) {
    FakeBatchWriter storage;
    std::atomic<int> finder_calls{0};
    std::atomic<size_t> finder_entries{0};
    OrderedOpLogWriterConfig config{.max_entries_per_batch = 2};
    config.find_rejected_entries =
        [&](const OpLogBatchRecord& batch)
        -> tl::expected<std::vector<RejectedOpLogEntry>, ErrorCode> {
        ++finder_calls;
        finder_entries.fetch_add(batch.entries.size());
        return tl::expected<std::vector<RejectedOpLogEntry>, ErrorCode>(
            std::vector<RejectedOpLogEntry>{});
    };
    OrderedOpLogWriter writer(config, [&](const OpLogBatchRecord& batch,
                                          const DurablePrefix& expected_prefix) {
        return storage.Write(batch, expected_prefix);
    });
    storage.FailNextWrite(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    writer.Start();

    std::atomic<int> callbacks{0};
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    const auto pending = writer.Commit(
        std::move(*reservation), MakeEntry("only"),
        [&](const OpLogEntry&) { ++callbacks; });
    ASSERT_TRUE(pending.has_value());
    auto waiter = writer.AwaitDurable(pending->sequence_id());
    ASSERT_TRUE(storage.WaitForWrites(1, std::chrono::seconds(5)));
    ASSERT_TRUE(WaitForFuture(waiter));
    EXPECT_EQ(ErrorCode::OK, std::move(waiter).get());
    EXPECT_TRUE(writer.IsAccepting());
    EXPECT_FALSE(writer.GetTerminalState().has_value());
    writer.Stop();

    // An empty rejection list downgrades the failure to a retryable one and
    // the original record is written again unchanged.
    EXPECT_EQ(1, finder_calls.load());
    EXPECT_EQ(1u, finder_entries.load());
    EXPECT_EQ(2u, storage.AttemptTimes().size());
    EXPECT_EQ(1, callbacks.load());
    const auto batches = storage.Batches();
    ASSERT_EQ(1u, batches.size());
    ASSERT_EQ(1u, batches[0].entries.size());
    EXPECT_EQ("only", batches[0].entries[0].object_key);
    EXPECT_EQ(1u, batches[0].first_seq);
    EXPECT_EQ(1u, batches[0].last_seq);
}

TEST(OrderedOpLogWriterEdgeRejectionTest, FinderErrorBecomesTerminal) {
    FakeBatchWriter storage;
    std::atomic<int> finder_calls{0};
    OrderedOpLogWriterConfig config{.max_entries_per_batch = 1};
    config.find_rejected_entries =
        [&](const OpLogBatchRecord&)
        -> tl::expected<std::vector<RejectedOpLogEntry>, ErrorCode> {
        const int call = finder_calls.fetch_add(1);
        // A retryable finder error keeps retrying; the next one is fatal.
        return tl::expected<std::vector<RejectedOpLogEntry>, ErrorCode>(
            tl::make_unexpected(call == 0 ? ErrorCode::PERSISTENT_FAIL
                                          : ErrorCode::INVALID_PARAMS));
    };
    OrderedOpLogWriter writer(config, [&](const OpLogBatchRecord& batch,
                                          const DurablePrefix& expected_prefix) {
        return storage.Write(batch, expected_prefix);
    });
    storage.FailNextWrites(100000, ErrorCode::ETCD_TRANSACTION_FAIL);
    writer.Start();

    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    const auto pending =
        writer.Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending.has_value());
    auto waiter = writer.AwaitDurable(pending->sequence_id());
    ASSERT_TRUE(
        WaitUntil([&] { return writer.GetTerminalState().has_value(); }));
    ASSERT_TRUE(WaitForFuture(waiter));
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, std::move(waiter).get());
    const auto state = writer.GetTerminalState();
    ASSERT_TRUE(state.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, state->error);
    EXPECT_EQ(OrderedOpLogWriterTerminalReason::kNonRetryableWriteError,
              state->reason);
    writer.Stop();

    EXPECT_EQ(2, finder_calls.load());
    EXPECT_EQ(2u, storage.AttemptTimes().size());
    EXPECT_TRUE(storage.Batches().empty());
}

TEST(OrderedOpLogWriterEdgeRejectionTest, AllRejectedEntriesSkipTheRetryWrite) {
    FakeBatchWriter storage;
    storage.BlockWrites();
    std::atomic<int> mixed_attempts{0};
    OrderedOpLogWriterConfig config{.max_entries_per_batch = 4};
    config.find_rejected_entries =
        [](const OpLogBatchRecord& batch)
        -> tl::expected<std::vector<RejectedOpLogEntry>, ErrorCode> {
        std::vector<RejectedOpLogEntry> rejected;
        for (size_t i = 0; i < batch.entries.size(); ++i) {
            rejected.push_back(
                {i, i == 0 ? ErrorCode::STALE_ROUTE
                           : ErrorCode::INCOMPLETE_OPLOG_CATCH_UP});
        }
        return tl::expected<std::vector<RejectedOpLogEntry>, ErrorCode>(
            std::move(rejected));
    };
    OrderedOpLogWriter writer(config, [&](const OpLogBatchRecord& batch,
                                          const DurablePrefix& expected_prefix) {
        // Fail the first attempt of the queued pair only.
        if (batch.first_seq == 2 && mixed_attempts.fetch_add(1) == 0) {
            return ErrorCode::ETCD_TRANSACTION_FAIL;
        }
        return storage.Write(batch, expected_prefix);
    });
    UnblockOnExit unblock{storage};
    writer.Start();

    std::atomic<int> seed_callbacks{0};
    std::atomic<int> pair_callbacks{0};
    auto seed = writer.Reserve();
    ASSERT_TRUE(seed.has_value());
    const auto seed_pending = writer.Commit(
        std::move(*seed), MakeEntry("seed"),
        [&](const OpLogEntry&) { ++seed_callbacks; });
    ASSERT_TRUE(seed_pending.has_value());
    ASSERT_TRUE(storage.WaitForBlockedWrite());

    auto first = writer.Reserve();
    auto second = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    auto rejected_a = MakeEntry("aaa");
    rejected_a.cvm_partition_id = 11;
    auto rejected_b = MakeEntry("bbb");
    rejected_b.cvm_partition_id = 12;
    const auto first_pending = writer.Commit(
        std::move(*first), rejected_a, [&](const OpLogEntry&) {
            ++pair_callbacks;
        });
    const auto second_pending = writer.Commit(
        std::move(*second), rejected_b, [&](const OpLogEntry&) {
            ++pair_callbacks;
        });
    ASSERT_TRUE(first_pending.has_value());
    ASSERT_TRUE(second_pending.has_value());
    EXPECT_FALSE(writer.IsPartitionDrained(11));
    EXPECT_FALSE(writer.IsPartitionDrained(12));

    auto seed_waiter = writer.AwaitDurable(seed_pending->sequence_id());
    auto first_waiter = writer.AwaitDurable(first_pending->sequence_id());
    auto second_waiter = writer.AwaitDurable(second_pending->sequence_id());

    storage.UnblockWrites();
    ASSERT_TRUE(WaitForFuture(first_waiter));
    ASSERT_TRUE(WaitForFuture(second_waiter));
    ASSERT_TRUE(WaitForFuture(seed_waiter));
    EXPECT_EQ(ErrorCode::OK, std::move(seed_waiter).get());
    EXPECT_EQ(ErrorCode::STALE_ROUTE, std::move(first_waiter).get());
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP,
              std::move(second_waiter).get());
    EXPECT_TRUE(writer.IsAccepting());
    EXPECT_FALSE(writer.GetTerminalState().has_value());
    writer.Stop();

    // Nothing survived the filter, so the batch completed without a second
    // write and the durable prefix still moved past both rejected entries.
    EXPECT_EQ(1, mixed_attempts.load());
    EXPECT_EQ(1, seed_callbacks.load());
    EXPECT_EQ(0, pair_callbacks.load());
    const auto batches = storage.Batches();
    ASSERT_EQ(1u, batches.size());
    ASSERT_EQ(1u, batches[0].entries.size());
    EXPECT_EQ("seed", batches[0].entries[0].object_key);
    EXPECT_TRUE(writer.IsPartitionDrained(11));
    EXPECT_TRUE(writer.IsPartitionDrained(12));
}

TEST(OrderedOpLogWriterEdgeRejectionTest,
     GroupRejectionDropsWholeGroupAndKeepsRecordRange) {
    FakeBatchWriter storage;
    storage.BlockWrites();
    std::atomic<int> mixed_attempts{0};
    OrderedOpLogWriterConfig config{.max_entries_per_batch = 4};
    config.find_rejected_entries =
        [](const OpLogBatchRecord& batch)
        -> tl::expected<std::vector<RejectedOpLogEntry>, ErrorCode> {
        std::vector<RejectedOpLogEntry> rejected;
        for (size_t i = 0; i < batch.entries.size(); ++i) {
            // Only the second group member is reported; its peer must follow.
            if (batch.entries[i].object_key == "g2") {
                rejected.push_back({i, ErrorCode::PARTITION_NOT_OWNED});
            }
        }
        return tl::expected<std::vector<RejectedOpLogEntry>, ErrorCode>(
            std::move(rejected));
    };
    OrderedOpLogWriter writer(config, [&](const OpLogBatchRecord& batch,
                                          const DurablePrefix& expected_prefix) {
        // Fail the first attempt of the three-entry record only.
        if (batch.entries.size() == 3 && mixed_attempts.fetch_add(1) == 0) {
            return ErrorCode::ETCD_TRANSACTION_FAIL;
        }
        return storage.Write(batch, expected_prefix);
    });
    UnblockOnExit unblock{storage};
    writer.Start();

    std::atomic<int> plain_callbacks{0};
    std::atomic<int> group_callbacks{0};
    auto seed = writer.Reserve();
    ASSERT_TRUE(seed.has_value());
    const auto seed_pending = writer.Commit(
        std::move(*seed), MakeEntry("seed"),
        [&](const OpLogEntry&) { ++plain_callbacks; });
    ASSERT_TRUE(seed_pending.has_value());
    ASSERT_TRUE(storage.WaitForBlockedWrite());

    auto group = writer.ReserveBatch(2);
    auto tail = writer.Reserve();
    ASSERT_TRUE(group.has_value());
    ASSERT_TRUE(tail.has_value());
    auto group_first = MakeEntry("g1");
    group_first.cvm_partition_id = 21;
    auto group_second = MakeEntry("g2");
    group_second.cvm_partition_id = 22;
    auto tail_entry = MakeEntry("tail");
    tail_entry.cvm_partition_id = 23;
    const auto group_pending = writer.CommitBatch(
        std::move(*group), {group_first, group_second},
        [&](const OpLogEntry&) { ++group_callbacks; });
    const auto tail_pending = writer.Commit(
        std::move(*tail), tail_entry, [&](const OpLogEntry&) {
            ++plain_callbacks;
        });
    ASSERT_TRUE(group_pending.has_value());
    ASSERT_TRUE(tail_pending.has_value());
    ASSERT_EQ(2u, group_pending->size());

    auto seed_waiter = writer.AwaitDurable(seed_pending->sequence_id());
    auto group_first_waiter =
        writer.AwaitDurable((*group_pending)[0].sequence_id());
    auto group_second_waiter =
        writer.AwaitDurable((*group_pending)[1].sequence_id());
    auto tail_waiter = writer.AwaitDurable(tail_pending->sequence_id());

    storage.UnblockWrites();
    ASSERT_TRUE(WaitForFuture(tail_waiter));
    ASSERT_TRUE(WaitForFuture(group_first_waiter));
    ASSERT_TRUE(WaitForFuture(group_second_waiter));
    ASSERT_TRUE(WaitForFuture(seed_waiter));
    EXPECT_EQ(ErrorCode::OK, std::move(seed_waiter).get());
    EXPECT_EQ(ErrorCode::PARTITION_NOT_OWNED,
              std::move(group_first_waiter).get());
    EXPECT_EQ(ErrorCode::PARTITION_NOT_OWNED,
              std::move(group_second_waiter).get());
    EXPECT_EQ(ErrorCode::OK, std::move(tail_waiter).get());
    EXPECT_TRUE(writer.IsAccepting());
    EXPECT_FALSE(writer.GetTerminalState().has_value());
    writer.Stop();

    EXPECT_EQ(1, mixed_attempts.load());
    EXPECT_EQ(2, plain_callbacks.load());
    EXPECT_EQ(0, group_callbacks.load());
    const auto batches = storage.Batches();
    ASSERT_EQ(2u, batches.size());
    ASSERT_EQ(1u, batches[0].entries.size());
    EXPECT_EQ("seed", batches[0].entries[0].object_key);
    ASSERT_EQ(1u, batches[1].entries.size());
    EXPECT_EQ("tail", batches[1].entries[0].object_key);
    EXPECT_EQ(4u, batches[1].entries[0].sequence_id);
    // The retry keeps the original record range so the backend can
    // resequence the surviving stream.
    EXPECT_EQ(2u, batches[1].batch_id);
    EXPECT_EQ(2u, batches[1].first_seq);
    EXPECT_EQ(4u, batches[1].last_seq);
    EXPECT_TRUE(writer.IsPartitionDrained(21));
    EXPECT_TRUE(writer.IsPartitionDrained(22));
    EXPECT_TRUE(writer.IsPartitionDrained(23));
}

TEST(OrderedOpLogWriterEdgeRejectionTest,
     LaterRoundsRejectMoreEntriesAndEmptyListRetries) {
    FakeBatchWriter storage;
    storage.BlockWrites();
    std::atomic<int> mixed_attempts{0};
    std::atomic<int> finder_calls{0};
    OrderedOpLogWriterConfig config{.max_entries_per_batch = 4};
    config.find_rejected_entries =
        [&](const OpLogBatchRecord&)
        -> tl::expected<std::vector<RejectedOpLogEntry>, ErrorCode> {
        const int call = finder_calls.fetch_add(1);
        std::vector<RejectedOpLogEntry> rejected;
        if (call == 0) {
            // Round one sees [aaa, bbb, ccc] and rejects its first entry.
            rejected.push_back({0, ErrorCode::STALE_ROUTE});
        } else if (call == 1) {
            // Round two sees [bbb, ccc] and rejects the last entry.
            rejected.push_back({1, ErrorCode::PARTITION_NOT_OWNED});
        }
        // Round three reports nothing, which is a retryable failure.
        return tl::expected<std::vector<RejectedOpLogEntry>, ErrorCode>(
            std::move(rejected));
    };
    OrderedOpLogWriter writer(config, [&](const OpLogBatchRecord& batch,
                                          const DurablePrefix& expected_prefix) {
        // Fail the first three attempts of the three-entry record.
        if (batch.first_seq == 2 && mixed_attempts.fetch_add(1) < 3) {
            return ErrorCode::ETCD_TRANSACTION_FAIL;
        }
        return storage.Write(batch, expected_prefix);
    });
    UnblockOnExit unblock{storage};
    writer.Start();

    std::atomic<int> seed_callbacks{0};
    std::atomic<int> a_callbacks{0};
    std::atomic<int> b_callbacks{0};
    std::atomic<int> c_callbacks{0};
    auto seed = writer.Reserve();
    ASSERT_TRUE(seed.has_value());
    const auto seed_pending = writer.Commit(
        std::move(*seed), MakeEntry("seed"),
        [&](const OpLogEntry&) { ++seed_callbacks; });
    ASSERT_TRUE(seed_pending.has_value());
    ASSERT_TRUE(storage.WaitForBlockedWrite());

    auto first = writer.Reserve();
    auto second = writer.Reserve();
    auto third = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    ASSERT_TRUE(third.has_value());
    const auto a_pending = writer.Commit(
        std::move(*first), MakeEntry("aaa"), [&](const OpLogEntry&) {
            ++a_callbacks;
        });
    const auto b_pending = writer.Commit(
        std::move(*second), MakeEntry("bbb"), [&](const OpLogEntry&) {
            ++b_callbacks;
        });
    const auto c_pending = writer.Commit(
        std::move(*third), MakeEntry("ccc"), [&](const OpLogEntry&) {
            ++c_callbacks;
        });
    ASSERT_TRUE(a_pending.has_value());
    ASSERT_TRUE(b_pending.has_value());
    ASSERT_TRUE(c_pending.has_value());

    auto seed_waiter = writer.AwaitDurable(seed_pending->sequence_id());
    auto a_waiter = writer.AwaitDurable(a_pending->sequence_id());
    auto b_waiter = writer.AwaitDurable(b_pending->sequence_id());
    auto c_waiter = writer.AwaitDurable(c_pending->sequence_id());

    storage.UnblockWrites();
    ASSERT_TRUE(WaitForFuture(a_waiter));
    ASSERT_TRUE(WaitForFuture(b_waiter));
    ASSERT_TRUE(WaitForFuture(c_waiter));
    ASSERT_TRUE(WaitForFuture(seed_waiter));
    EXPECT_EQ(ErrorCode::OK, std::move(seed_waiter).get());
    EXPECT_EQ(ErrorCode::STALE_ROUTE, std::move(a_waiter).get());
    EXPECT_EQ(ErrorCode::OK, std::move(b_waiter).get());
    EXPECT_EQ(ErrorCode::PARTITION_NOT_OWNED, std::move(c_waiter).get());
    EXPECT_TRUE(writer.IsAccepting());
    EXPECT_FALSE(writer.GetTerminalState().has_value());
    writer.Stop();

    EXPECT_EQ(3, finder_calls.load());
    EXPECT_EQ(4, mixed_attempts.load());
    EXPECT_EQ(1, seed_callbacks.load());
    EXPECT_EQ(0, a_callbacks.load());
    EXPECT_EQ(1, b_callbacks.load());
    EXPECT_EQ(0, c_callbacks.load());
    const auto batches = storage.Batches();
    ASSERT_EQ(2u, batches.size());
    ASSERT_EQ(1u, batches[0].entries.size());
    EXPECT_EQ("seed", batches[0].entries[0].object_key);
    ASSERT_EQ(1u, batches[1].entries.size());
    EXPECT_EQ("bbb", batches[1].entries[0].object_key);
    EXPECT_EQ(3u, batches[1].entries[0].sequence_id);
    EXPECT_EQ(2u, batches[1].batch_id);
    EXPECT_EQ(2u, batches[1].first_seq);
    EXPECT_EQ(4u, batches[1].last_seq);
}

// ---------------------------------------------------------------------------
// Retry classification, backoff and buffering
// ---------------------------------------------------------------------------

TEST(OrderedOpLogWriterEdgeRetryTest,
     RetryableErrorsRetryAndOthersBecomeTerminal) {
    const std::vector<ErrorCode> retryable{ErrorCode::ETCD_OPERATION_ERROR,
                                           ErrorCode::ETCD_CTX_CANCELLED,
                                           ErrorCode::PERSISTENT_FAIL};
    for (const auto error : retryable) {
        FakeBatchWriter storage;
        OrderedOpLogWriter writer(
            OrderedOpLogWriterConfig{.max_entries_per_batch = 1},
            [&](const OpLogBatchRecord& batch,
                const DurablePrefix& expected_prefix) {
                return storage.Write(batch, expected_prefix);
            });
        storage.FailNextWrite(error);
        writer.Start();
        auto reservation = writer.Reserve();
        ASSERT_TRUE(reservation.has_value());
        const auto pending =
            writer.Commit(std::move(*reservation), MakeEntry(), {});
        ASSERT_TRUE(pending.has_value());
        auto waiter = writer.AwaitDurable(pending->sequence_id());
        ASSERT_TRUE(storage.WaitForWrites(1, std::chrono::seconds(5)));
        ASSERT_TRUE(WaitForFuture(waiter));
        EXPECT_EQ(ErrorCode::OK, std::move(waiter).get());
        EXPECT_TRUE(writer.IsAccepting());
        EXPECT_EQ(ErrorCode::OK, writer.LastError());
        EXPECT_FALSE(writer.GetTerminalState().has_value());
        writer.Stop();
        EXPECT_EQ(2u, storage.AttemptTimes().size())
            << "error=" << static_cast<int>(error);
        EXPECT_EQ(1u, storage.Batches().size());
    }

    const std::vector<std::pair<ErrorCode, OrderedOpLogWriterTerminalReason>>
        fatal{
            {ErrorCode::INVALID_PARAMS,
             OrderedOpLogWriterTerminalReason::kNonRetryableWriteError},
            {ErrorCode::WRITE_FAIL,
             OrderedOpLogWriterTerminalReason::kNonRetryableWriteError},
            {ErrorCode::ETCD_TRANSACTION_FAIL,
             OrderedOpLogWriterTerminalReason::kFenced},
            {ErrorCode::INCOMPLETE_OPLOG_CATCH_UP,
             OrderedOpLogWriterTerminalReason::kNonRetryableWriteError}};
    for (const auto& [error, reason] : fatal) {
        FakeBatchWriter storage;
        OrderedOpLogWriter writer(
            OrderedOpLogWriterConfig{.max_entries_per_batch = 1},
            [&](const OpLogBatchRecord& batch,
                const DurablePrefix& expected_prefix) {
                return storage.Write(batch, expected_prefix);
            });
        storage.FailNextWrite(error);
        writer.Start();
        auto reservation = writer.Reserve();
        ASSERT_TRUE(reservation.has_value());
        const auto pending =
            writer.Commit(std::move(*reservation), MakeEntry(), {});
        ASSERT_TRUE(pending.has_value());
        ASSERT_TRUE(
            WaitUntil([&] { return writer.GetTerminalState().has_value(); }));
        const auto state = writer.GetTerminalState();
        ASSERT_TRUE(state.has_value());
        EXPECT_EQ(error, state->error);
        EXPECT_EQ(reason, state->reason);
        EXPECT_EQ(error, writer.LastError());
        writer.Stop();
        EXPECT_EQ(1u, storage.AttemptTimes().size())
            << "error=" << static_cast<int>(error);
        EXPECT_TRUE(storage.Batches().empty());
    }
}

TEST(OrderedOpLogWriterEdgeRetryTest, RetryTimeoutReportsLastRetryError) {
    FakeBatchWriter storage;
    std::atomic<int> attempts{0};
    std::atomic<int> last_error{0};
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1,
                                 .retry_timeout = std::chrono::milliseconds(100)},
        [&](const OpLogBatchRecord&, const DurablePrefix&) {
            const int attempt = attempts.fetch_add(1);
            // The error changes after the first attempt, so the latched one
            // is the most recent rather than the first.
            const auto error = attempt == 0 ? ErrorCode::ETCD_CTX_CANCELLED
                                            : ErrorCode::PERSISTENT_FAIL;
            last_error.store(static_cast<int>(error));
            return error;
        });
    writer.Start();

    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    const auto pending =
        writer.Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending.has_value());
    auto waiter = writer.AwaitDurable(pending->sequence_id());
    ASSERT_TRUE(
        WaitUntil([&] { return writer.GetTerminalState().has_value(); }));
    ASSERT_TRUE(WaitForFuture(waiter));
    EXPECT_EQ(ErrorCode::PERSISTENT_FAIL, std::move(waiter).get());
    const auto state = writer.GetTerminalState();
    ASSERT_TRUE(state.has_value());
    EXPECT_EQ(OrderedOpLogWriterTerminalReason::kRetryTimeout, state->reason);
    EXPECT_EQ(ErrorCode::PERSISTENT_FAIL, state->error);
    EXPECT_EQ(last_error.load(), static_cast<int>(state->error));
    EXPECT_GE(attempts.load(), 2);
    writer.Stop();
    EXPECT_TRUE(storage.Batches().empty());
}

TEST(OrderedOpLogWriterEdgeRetryTest, BufferDuringRetryKeepsAcceptingNewEntries) {
    FakeBatchWriter storage;
    storage.BlockWrites();
    storage.FailNextWrite(ErrorCode::PERSISTENT_FAIL);
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2,
                                 .buffer_during_retry = true},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    UnblockOnExit unblock{storage};
    writer.Start();

    auto first = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    const auto first_pending =
        writer.Commit(std::move(*first), MakeEntry("k1"), {});
    ASSERT_TRUE(first_pending.has_value());
    ASSERT_TRUE(storage.WaitForBlockedWrite());

    storage.UnblockWrites();
    ASSERT_TRUE(storage.WaitForAttempts(2, std::chrono::seconds(5)));
    // The first batch is retrying; admission stays open and buffers behind it.
    EXPECT_TRUE(writer.IsAccepting());
    auto second = writer.Reserve();
    ASSERT_TRUE(second.has_value());
    const auto second_pending =
        writer.Commit(std::move(*second), MakeEntry("k2"), {});
    ASSERT_TRUE(second_pending.has_value());

    ASSERT_TRUE(storage.WaitForWrites(2, std::chrono::seconds(5)));
    writer.Stop();
    const auto batches = storage.Batches();
    ASSERT_EQ(2u, batches.size());
    EXPECT_EQ(1u, batches[0].first_seq);
    EXPECT_EQ(1u, batches[0].last_seq);
    EXPECT_EQ(2u, batches[1].first_seq);
    EXPECT_EQ(2u, batches[1].last_seq);
    EXPECT_FALSE(writer.GetTerminalState().has_value());
}

// ---------------------------------------------------------------------------
// Terminal state and its callback
// ---------------------------------------------------------------------------

TEST(OrderedOpLogWriterEdgeTerminalTest,
     SetTerminalCallbackReplacesAndReplaysState) {
    FakeBatchWriter storage;
    storage.FailNextWrite(ErrorCode::ETCD_TRANSACTION_FAIL);
    std::mutex mutex;
    std::condition_variable cv;
    int constructor_callbacks = 0;
    int replacement_callbacks = 0;
    int late_callbacks = 0;
    std::optional<OrderedOpLogWriterTerminalState> late_state;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        },
        [&](const OrderedOpLogWriterTerminalState&) {
            std::lock_guard<std::mutex> lock(mutex);
            ++constructor_callbacks;
            cv.notify_all();
        });
    writer.SetTerminalCallback([&](const OrderedOpLogWriterTerminalState&) {
        std::lock_guard<std::mutex> lock(mutex);
        ++replacement_callbacks;
        cv.notify_all();
    });
    EXPECT_EQ(0, replacement_callbacks);
    writer.Start();

    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*reservation), MakeEntry(), {}).has_value());
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(10), [&] {
            return replacement_callbacks == 1;
        }));
    }
    // The callback installed last is the one that runs.
    EXPECT_EQ(0, constructor_callbacks);
    const auto state = writer.GetTerminalState();
    ASSERT_TRUE(state.has_value());
    EXPECT_EQ(OrderedOpLogWriterTerminalReason::kFenced, state->reason);

    // Installing a callback after the fact replays the latched state once.
    writer.SetTerminalCallback(
        [&](const OrderedOpLogWriterTerminalState& replayed) {
            std::lock_guard<std::mutex> lock(mutex);
            ++late_callbacks;
            late_state = replayed;
            cv.notify_all();
        });
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(10),
                                [&] { return late_callbacks == 1; }));
    }
    ASSERT_TRUE(late_state.has_value());
    EXPECT_EQ(state->error, late_state->error);
    EXPECT_EQ(state->reason, late_state->reason);
    EXPECT_EQ(state->durable_prefix.last_seq, late_state->durable_prefix.last_seq);
    EXPECT_EQ(state->occurred_at_ms, late_state->occurred_at_ms);

    // Clearing the callback after the fact replays nothing.
    writer.SetTerminalCallback({});
    EXPECT_EQ(1, late_callbacks);
    writer.Stop();
    EXPECT_EQ(1, replacement_callbacks);
    EXPECT_EQ(0, constructor_callbacks);
    EXPECT_EQ(1, late_callbacks);
}

TEST(OrderedOpLogWriterEdgeTerminalTest, StopDuringFailingWriteSkipsTerminalState) {
    FakeBatchWriter storage;
    storage.BlockWrites();
    storage.FailNextWrite(ErrorCode::INVALID_PARAMS);
    std::atomic<int> terminal_callbacks{0};
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        },
        [&](const OrderedOpLogWriterTerminalState&) { ++terminal_callbacks; });
    UnblockOnExit unblock{storage};
    writer.Start();

    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    const auto pending =
        writer.Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending.has_value());
    auto waiter = writer.AwaitDurable(pending->sequence_id());
    ASSERT_TRUE(storage.WaitForBlockedWrite());

    std::thread stopper([&] { writer.Stop(); });
    // Stop() closes admission before it waits for the blocked write.
    EXPECT_TRUE(WaitUntil([&] { return !writer.IsAccepting(); }));
    storage.UnblockWrites();
    stopper.join();

    ASSERT_TRUE(WaitForFuture(waiter));
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS,
              std::move(waiter).get());
    // A failure that lands after Stop must not latch a terminal state.
    EXPECT_FALSE(writer.GetTerminalState().has_value());
    EXPECT_EQ(0, terminal_callbacks.load());
    EXPECT_EQ(ErrorCode::OK, writer.LastError());
    EXPECT_TRUE(storage.Batches().empty());
}

TEST(OrderedOpLogWriterEdgeTerminalTest, StopDuringRejectedRetryExitsBeforeNextAttempt) {
    std::mutex mutex;
    std::condition_variable cv;
    int attempts = 0;
    bool second_entered = false;
    bool release_second = false;
    OrderedOpLogWriterConfig config{.max_entries_per_batch = 1,
                                   .buffer_during_retry = true};
    config.find_rejected_entries =
        [](const OpLogBatchRecord&)
        -> tl::expected<std::vector<RejectedOpLogEntry>, ErrorCode> {
        return tl::expected<std::vector<RejectedOpLogEntry>, ErrorCode>(
            std::vector<RejectedOpLogEntry>{{0, ErrorCode::STALE_ROUTE}});
    };
    OrderedOpLogWriter writer(config, [&](const OpLogBatchRecord&,
                                          const DurablePrefix&) {
        std::unique_lock<std::mutex> lock(mutex);
        const int attempt = ++attempts;
        // The first failure is retryable, so the second attempt is a retry.
        if (attempt == 1) return ErrorCode::PERSISTENT_FAIL;
        second_entered = true;
        cv.notify_all();
        cv.wait(lock, [&] { return release_second; });
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    });
    struct ReleaseOnExit {
        std::mutex& mutex;
        std::condition_variable& cv;
        bool& release;
        ~ReleaseOnExit() {
            {
                std::lock_guard<std::mutex> lock(mutex);
                release = true;
            }
            cv.notify_all();
        }
    } release_guard{mutex, cv, release_second};
    writer.Start();

    std::atomic<int> callbacks{0};
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    const auto pending = writer.Commit(
        std::move(*reservation), MakeEntry(),
        [&](const OpLogEntry&) { ++callbacks; });
    ASSERT_TRUE(pending.has_value());
    auto waiter = writer.AwaitDurable(pending->sequence_id());
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(10),
                                [&] { return second_entered; }));
    }

    std::thread stopper([&] { writer.Stop(); });
    // Buffering keeps admission open through the retry, so the closed
    // admission can only come from Stop().
    EXPECT_TRUE(WaitUntil([&] { return !writer.IsAccepting(); }));
    {
        std::lock_guard<std::mutex> lock(mutex);
        release_second = true;
    }
    cv.notify_all();
    stopper.join();

    ASSERT_TRUE(WaitForFuture(waiter));
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS,
              std::move(waiter).get());
    // The rejected retry must not start another attempt or latch a state.
    EXPECT_FALSE(writer.GetTerminalState().has_value());
    EXPECT_EQ(0, callbacks.load());
    {
        std::lock_guard<std::mutex> lock(mutex);
        EXPECT_EQ(2, attempts);
    }
}

// ---------------------------------------------------------------------------
// WaitDurable
// ---------------------------------------------------------------------------

TEST(OrderedOpLogWriterEdgeWaitTest, WaitDurableRejectsUnknownSequences) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              writer.WaitDurable(0, std::chrono::milliseconds(1)));
    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              writer.WaitDurable(1, std::chrono::milliseconds(1)));

    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    const auto pending =
        writer.Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending.has_value());
    EXPECT_EQ(1u, pending->sequence_id());
    // The committed sequence is known; the next one is not yet.
    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              writer.WaitDurable(2, std::chrono::milliseconds(1)));

    writer.Start();
    ASSERT_TRUE(storage.WaitForWrites(1));
    writer.Stop();
    EXPECT_EQ(ErrorCode::OK,
              writer.WaitDurable(1, std::chrono::milliseconds(1)));
}

TEST(OrderedOpLogWriterEdgeWaitTest, WaitDurableLogsWhileStorageIsBlocked) {
    FakeBatchWriter storage;
    storage.BlockWrites();
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    UnblockOnExit unblock{storage};
    writer.Start();

    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    const auto pending =
        writer.Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending.has_value());
    const uint64_t sequence = pending->sequence_id();
    ASSERT_TRUE(storage.WaitForBlockedWrite());

    std::promise<ErrorCode> waited;
    auto waited_future = waited.get_future();
    std::thread waiter([&] {
        // A zero interval is raised to one millisecond, so the warning loop
        // keeps iterating while storage is blocked.
        waited.set_value(
            writer.WaitDurable(sequence, std::chrono::milliseconds(0)));
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    storage.UnblockWrites();
    const auto status = waited_future.wait_for(std::chrono::seconds(10));
    waiter.join();
    ASSERT_EQ(std::future_status::ready, status);
    EXPECT_EQ(ErrorCode::OK, waited_future.get());
    writer.Stop();
}

TEST(OrderedOpLogWriterEdgeWaitTest, WaitDurableReturnsUnavailableWhenStopped) {
    FakeBatchWriter storage;
    storage.BlockWrites();
    storage.FailNextWrite(ErrorCode::PERSISTENT_FAIL);
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 1},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    UnblockOnExit unblock{storage};
    writer.Start();

    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    const auto pending =
        writer.Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending.has_value());
    const uint64_t sequence = pending->sequence_id();
    ASSERT_TRUE(storage.WaitForBlockedWrite());

    std::promise<ErrorCode> waited;
    auto waited_future = waited.get_future();
    std::thread waiter([&] {
        waited.set_value(
            writer.WaitDurable(sequence, std::chrono::milliseconds(1)));
    });
    std::thread stopper([&] { writer.Stop(); });
    EXPECT_TRUE(WaitUntil([&] { return !writer.IsAccepting(); }));
    // The retryable failure makes the storage thread leave without advancing
    // the prefix, so the waiter can only observe the stop.
    storage.UnblockWrites();
    stopper.join();
    const auto status = waited_future.wait_for(std::chrono::seconds(10));
    waiter.join();
    ASSERT_EQ(std::future_status::ready, status);
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, waited_future.get());
    EXPECT_FALSE(writer.GetTerminalState().has_value());
}

TEST(OrderedOpLogWriterEdgeWaitTest,
     WaitDurableReturnsTerminalErrorForUncoveredSequence) {
    FakeBatchWriter storage;
    storage.FailNextWrite(ErrorCode::ETCD_TRANSACTION_FAIL);
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{
            .max_entries_per_batch = 2,
            .initial_durable_prefix = {.batch_id = 3, .last_seq = 5}},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.Start();

    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    const auto pending =
        writer.Commit(std::move(*reservation), MakeEntry(), {});
    ASSERT_TRUE(pending.has_value());
    const uint64_t sequence = pending->sequence_id();
    ASSERT_EQ(6u, sequence);

    std::promise<ErrorCode> waited;
    auto waited_future = waited.get_future();
    std::thread waiter([&] {
        waited.set_value(
            writer.WaitDurable(sequence, std::chrono::milliseconds(1)));
    });
    const auto status = waited_future.wait_for(std::chrono::seconds(10));
    waiter.join();
    ASSERT_EQ(std::future_status::ready, status);
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, waited_future.get());
    // Sequences at or below the durable prefix are unaffected.
    EXPECT_EQ(ErrorCode::OK,
              writer.WaitDurable(5, std::chrono::milliseconds(1)));
    writer.Stop();
}

// ---------------------------------------------------------------------------
// Durable callback thread
// ---------------------------------------------------------------------------

TEST(OrderedOpLogWriterEdgeCallbackTest,
     IsCallbackThreadIsTrueOnlyInsideCallback) {
    FakeBatchWriter storage;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    // Before Start there is no callback thread at all.
    EXPECT_FALSE(writer.IsCallbackThread());
    writer.Start();
    EXPECT_FALSE(writer.IsCallbackThread());

    std::promise<bool> inside;
    auto inside_future = inside.get_future();
    std::atomic<int> callbacks{0};
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    ASSERT_TRUE(writer
                    .Commit(std::move(*reservation), MakeEntry(),
                            [&](const OpLogEntry&) {
                                inside.set_value(writer.IsCallbackThread());
                                ++callbacks;
                            })
                    .has_value());
    const auto status = inside_future.wait_for(std::chrono::seconds(10));
    writer.Stop();
    ASSERT_EQ(std::future_status::ready, status);
    EXPECT_TRUE(inside_future.get());
    EXPECT_EQ(1, callbacks.load());
    // The thread is joined once the writer stopped.
    EXPECT_FALSE(writer.IsCallbackThread());
}

// ---------------------------------------------------------------------------
// Runtime snapshot
// ---------------------------------------------------------------------------

TEST(OrderedOpLogWriterEdgeMetricsTest,
     RuntimeSnapshotTracksStuckRangeAndTerminalReason) {
    FakeBatchWriter storage;
    storage.BlockWrites();
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{.max_entries_per_batch = 2},
        [&](const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            return storage.Write(batch, expected_prefix);
        });
    writer.ActivateRuntimeMetrics();
    // Activating again keeps the current owner.
    writer.ActivateRuntimeMetrics();
    UnblockOnExit unblock{storage};
    writer.Start();

    std::promise<void> first_done;
    std::promise<void> second_done;
    auto second_done_future = second_done.get_future();
    auto first = writer.Reserve();
    auto second = writer.Reserve();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    ASSERT_TRUE(writer
                    .Commit(std::move(*first), MakeEntry("k1"),
                            [&](const OpLogEntry&) { first_done.set_value(); })
                    .has_value());
    ASSERT_TRUE(writer
                    .Commit(std::move(*second), MakeEntry("k2"),
                            [&](const OpLogEntry&) { second_done.set_value(); })
                    .has_value());
    ASSERT_TRUE(storage.WaitForBlockedWrite());

    // The storage thread took the first entry and is stuck on it; the second
    // one is still queued behind it.
    auto snapshot = HAMetricManager::instance().get_writer_runtime();
    EXPECT_TRUE(snapshot.accepting);
    EXPECT_EQ(1u, snapshot.waiting_slots);
    EXPECT_EQ(1u, snapshot.committed_queue_depth);
    EXPECT_EQ(0u, snapshot.callback_queue_depth);
    EXPECT_EQ(0u, snapshot.durable_batch_id);
    EXPECT_EQ(0u, snapshot.durable_sequence);
    EXPECT_EQ(0, snapshot.last_error);
    ASSERT_TRUE(snapshot.stuck_range.has_value());
    EXPECT_EQ(1u, snapshot.stuck_range->first);
    EXPECT_EQ(1u, snapshot.stuck_range->second);
    EXPECT_TRUE(snapshot.terminal_reason.empty());

    storage.UnblockWrites();
    ASSERT_EQ(std::future_status::ready,
              second_done_future.wait_for(std::chrono::seconds(10)));
    snapshot = HAMetricManager::instance().get_writer_runtime();
    EXPECT_TRUE(snapshot.accepting);
    EXPECT_EQ(0u, snapshot.waiting_slots);
    EXPECT_EQ(2u, snapshot.durable_batch_id);
    EXPECT_EQ(2u, snapshot.durable_sequence);
    EXPECT_EQ(0u, snapshot.committed_queue_depth);
    EXPECT_EQ(0u, snapshot.callback_queue_depth);
    EXPECT_FALSE(snapshot.stuck_range.has_value());
    EXPECT_TRUE(snapshot.terminal_reason.empty());

    storage.FailNextWrite(ErrorCode::INVALID_PARAMS);
    auto third = writer.Reserve();
    ASSERT_TRUE(third.has_value());
    ASSERT_TRUE(
        writer.Commit(std::move(*third), MakeEntry("k3"), {}).has_value());
    ASSERT_TRUE(
        WaitUntil([&] { return writer.GetTerminalState().has_value(); }));

    snapshot = HAMetricManager::instance().get_writer_runtime();
    EXPECT_FALSE(snapshot.accepting);
    EXPECT_EQ("non_retryable_write_error", snapshot.terminal_reason);
    EXPECT_EQ(static_cast<int64_t>(ErrorCode::INVALID_PARAMS),
              snapshot.last_error);
    EXPECT_EQ(0u, snapshot.retry_delay_ms);
    ASSERT_TRUE(snapshot.stuck_range.has_value());
    EXPECT_EQ(3u, snapshot.stuck_range->first);
    EXPECT_EQ(3u, snapshot.stuck_range->second);
    EXPECT_EQ(2u, snapshot.durable_sequence);
    writer.Stop();
}

#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
TEST(OrderedOpLogWriterEdgeMetricTest, RejectedBatchSkipsDurableMetrics) {
    FakeBatchWriter storage;
    OrderedOpLogWriterConfig config{.max_entries_per_batch = 1};
    config.find_rejected_entries =
        [](const OpLogBatchRecord& batch)
        -> tl::expected<std::vector<RejectedOpLogEntry>, ErrorCode> {
        std::vector<RejectedOpLogEntry> rejected;
        for (size_t i = 0; i < batch.entries.size(); ++i) {
            rejected.push_back({i, ErrorCode::STALE_ROUTE});
        }
        return tl::expected<std::vector<RejectedOpLogEntry>, ErrorCode>(
            std::move(rejected));
    };
    OrderedOpLogWriter writer(config, [&](const OpLogBatchRecord& batch,
                                          const DurablePrefix& expected_prefix) {
        return storage.Write(batch, expected_prefix);
    });
    auto& metrics = HAMetricManager::instance();
    const auto batches_before = metrics.get_batch_record_durable_batches_total();
    const auto entries_before = metrics.get_batch_record_durable_entries_total();
    const auto retries_before = metrics.get_batch_record_retries_total();

    storage.FailNextWrite(ErrorCode::ETCD_TRANSACTION_FAIL);
    writer.Start();
    std::atomic<bool> callback_done{false};
    auto reservation = writer.Reserve();
    ASSERT_TRUE(reservation.has_value());
    const auto pending = writer.Commit(
        std::move(*reservation), MakeEntry("only"),
        [&](const OpLogEntry&) { callback_done = true; });
    ASSERT_TRUE(pending.has_value());
    auto waiter = writer.AwaitDurable(pending->sequence_id());
    ASSERT_TRUE(WaitForFuture(waiter));
    EXPECT_EQ(ErrorCode::STALE_ROUTE, std::move(waiter).get());
    writer.Stop();

    // The filtered record was empty, so nothing reached storage and no
    // durable batch or entry is counted.
    EXPECT_EQ(batches_before, metrics.get_batch_record_durable_batches_total());
    EXPECT_EQ(entries_before, metrics.get_batch_record_durable_entries_total());
    EXPECT_EQ(retries_before, metrics.get_batch_record_retries_total());
    EXPECT_EQ(1, metrics.get_batch_record_last_batch_id());
    EXPECT_EQ(1, metrics.get_batch_record_durable_sequence());
    EXPECT_EQ(0, metrics.get_batch_record_committed_queue_depth());
    EXPECT_EQ(0, metrics.get_batch_record_callback_queue_depth());
    EXPECT_FALSE(callback_done.load());
    EXPECT_TRUE(storage.Batches().empty());
}
#endif

}  // namespace mooncake::test
