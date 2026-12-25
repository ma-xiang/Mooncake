#include "ha/oplog/oplog_batch_standby_reader.h"

#include <gtest/gtest.h>
#include <xxhash.h>

#include <cstdint>
#include <functional>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "mock_metadata_store.h"

namespace mooncake::test {
namespace {

constexpr const char* kCluster = "clusterA";
// Compaction floor key of the legacy (single-source) layout for kCluster.
constexpr const char* kFloorKey =
    "/oplog/clusterA/snapshot/compaction_floor";

class FakeHaKvBackend : public HaKvBackend {
   public:
    ErrorCode DeleteRange(std::string_view, std::string_view) override {
        return ErrorCode::INVALID_PARAMS;
    }

    ErrorCode Get(std::string_view key, std::string& value) override {
        if (before_get) {
            before_get(key);
        }
        const std::string lookup(key);
        const int read = ++get_counts_[lookup];
        for (const auto& scripted : scripted_get_errors_) {
            if (scripted.key == lookup && scripted.nth_read == read) {
                return scripted.error;
            }
        }
        auto it = values_.find(lookup);
        if (it == values_.end()) {
            return ErrorCode::ETCD_KEY_NOT_EXIST;
        }
        value = it->second;
        return ErrorCode::OK;
    }

    ErrorCode Put(std::string_view key, std::string_view value) override {
        values_[std::string(key)] = std::string(value);
        return ErrorCode::OK;
    }

    ErrorCode Range(std::string_view begin_key, std::string_view end_key,
                    size_t limit, std::vector<KvPair>& kvs) override {
        if (before_range) {
            auto callback = std::move(before_range);
            before_range = nullptr;
            callback();
        }
        if (next_range_error_ != ErrorCode::OK) {
            const auto error = next_range_error_;
            next_range_error_ = ErrorCode::OK;
            return error;
        }
        kvs.clear();
        ++range_calls_;
        range_limits_.push_back(limit);
        for (const auto& [key, value] : values_) {
            if (key < begin_key || key >= end_key) {
                continue;
            }
            if (hidden_from_range_.count(key) != 0) {
                continue;
            }
            kvs.push_back({.key = key, .value = value});
            if (limit != 0 && kvs.size() >= limit) {
                break;
            }
        }
        return ErrorCode::OK;
    }

    ErrorCode RangeSerializable(std::string_view begin_key,
                                std::string_view end_key, size_t limit,
                                std::vector<KvPair>& kvs) override {
        const auto error = Range(begin_key, end_key, limit, kvs);
        if (hide_serializable_suffix && !kvs.empty()) {
            kvs.pop_back();
        }
        return error;
    }

    bool SupportsTxn() const override { return true; }
    ErrorCode Txn(const KvTxn&) override { return ErrorCode::OK; }

    bool hide_serializable_suffix{false};
    std::function<void(std::string_view)> before_get;
    std::function<void()> before_range;

    void HideFromRange(std::string_view key) {
        hidden_from_range_.insert(std::string(key));
    }
    void FailNextRange(ErrorCode error) { next_range_error_ = error; }
    // Fails the nth (1-based) Get of `key`; other reads are unaffected.
    void FailGetAt(std::string key, int nth_read, ErrorCode error) {
        scripted_get_errors_.push_back(
            {.key = std::move(key), .nth_read = nth_read, .error = error});
    }

    int range_calls() const { return range_calls_; }
    const std::vector<size_t>& range_limits() const { return range_limits_; }
    int GetCount(const std::string& key) const {
        const auto it = get_counts_.find(key);
        return it == get_counts_.end() ? 0 : it->second;
    }

   private:
    struct ScriptedGetError {
        std::string key;
        int nth_read{0};
        ErrorCode error{ErrorCode::OK};
    };

    std::map<std::string, std::string> values_;
    std::map<std::string, int> get_counts_;
    std::set<std::string> hidden_from_range_;
    std::vector<ScriptedGetError> scripted_get_errors_;
    std::vector<size_t> range_limits_;
    int range_calls_{0};
    ErrorCode next_range_error_{ErrorCode::OK};
};

OpLogEntry MakeEntry(uint64_t sequence_id, OpType op_type = OpType::REMOVE) {
    OpLogEntry entry;
    entry.sequence_id = sequence_id;
    entry.op_type = op_type;
    entry.tenant_id = "tenant";
    entry.object_key = "key" + std::to_string(sequence_id);
    entry.checksum = static_cast<uint32_t>(
        XXH32(entry.payload.data(), entry.payload.size(), 0));
    entry.prefix_hash = static_cast<uint32_t>(
        XXH32(entry.object_key.data(), entry.object_key.size(), 0));
    return entry;
}

// Only safe for small contiguous ranges: it loops while seq <= last_seq.
OpLogBatchRecord MakeBatch(uint64_t batch_id, uint64_t first_seq,
                           uint64_t last_seq) {
    OpLogBatchRecord batch;
    batch.batch_id = batch_id;
    batch.first_seq = first_seq;
    batch.last_seq = last_seq;
    for (uint64_t seq = first_seq; seq <= last_seq; ++seq) {
        batch.entries.push_back(MakeEntry(seq));
    }
    return batch;
}

OpLogBatchRecord MakeBatchFromSeqs(uint64_t batch_id,
                                   const std::vector<uint64_t>& sequences) {
    OpLogBatchRecord batch;
    batch.batch_id = batch_id;
    batch.first_seq = sequences.front();
    batch.last_seq = sequences.back();
    for (uint64_t seq : sequences) {
        batch.entries.push_back(MakeEntry(seq));
    }
    return batch;
}

void PutPrefix(FakeHaKvBackend& backend, const DurablePrefix& prefix) {
    backend.Put(BuildDurablePrefixKey(kCluster), EncodeDurablePrefix(prefix));
}

void PutBatch(FakeHaKvBackend& backend, const OpLogBatchRecord& batch) {
    backend.Put(BuildBatchRecordKey(kCluster, batch.batch_id),
                EncodeOpLogBatchRecord(batch));
}

}  // namespace

TEST(OpLogBatchStandbyReaderEdgeTest,
     SetBaselineCursorRejectsInconsistentCursors) {
    FakeHaKvBackend backend;
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);

    // Zero batch id with a non-zero sequence.
    EXPECT_EQ(reader.SetBaselineCursor({.batch_id = 0, .last_seq = 3}),
              ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);

    applier.Recover(3);
    // Non-zero batch id with a zero sequence.
    EXPECT_EQ(reader.SetBaselineCursor({.batch_id = 1, .last_seq = 0}),
              ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    // A non-empty cursor for a partition whose prefix does not exist yet.
    EXPECT_EQ(reader.SetBaselineCursor({.batch_id = 1, .last_seq = 3},
                                       /*durable_prefix_present=*/false),
              ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    // A cursor ahead of what the applier has already applied.
    EXPECT_EQ(reader.SetBaselineCursor({.batch_id = 1, .last_seq = 4}),
              ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);

    // A rejected seed leaves the reader untouched.
    EXPECT_FALSE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 0u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 4u);
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     SetBaselineCursorRejectsWrappedExpectedSequence) {
    FakeHaKvBackend backend;
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    applier.Recover(UINT64_MAX);
    ASSERT_EQ(applier.GetExpectedSequenceId(), 0u);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);

    EXPECT_EQ(reader.SetBaselineCursor({}),
              ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    EXPECT_EQ(reader.SetBaselineCursor({.batch_id = 1, .last_seq = 1}),
              ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    EXPECT_FALSE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 0u);
}

TEST(OpLogBatchStandbyReaderEdgeTest, WrappedExpectedSequenceSkipsBatchRead) {
    FakeHaKvBackend backend;
    PutPrefix(backend, {.batch_id = 1, .last_seq = 1});
    PutBatch(backend, MakeBatch(1, 1, 1));
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    applier.Recover(1);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);
    ASSERT_EQ(reader.SetBaselineCursor({.batch_id = 1, .last_seq = 1}),
              ErrorCode::OK);

    // The proven cursor needs no historical batch read.
    const auto first = reader.PollOnce();
    EXPECT_EQ(first.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(backend.GetCount(BuildBatchRecordKey(kCluster, 1)), 0);

    // Once the applier sequence wraps, the cursor proves nothing.
    applier.Recover(UINT64_MAX);
    ASSERT_EQ(applier.GetExpectedSequenceId(), 0u);
    const auto second = reader.PollOnce();

    EXPECT_EQ(second.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(second.error, ErrorCode::OK);
    EXPECT_TRUE(second.durable_prefix_present);
    EXPECT_EQ(second.applied_entries, 0u);
    EXPECT_EQ(second.applied_batches, 0u);
    // The terminal batch is read again, but no range read is issued.
    EXPECT_EQ(backend.GetCount(BuildBatchRecordKey(kCluster, 1)), 1);
    EXPECT_EQ(backend.range_calls(), 0);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 1u);
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 1u);
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     BaselineAheadOfApplierKeepsDurablePrefixCursor) {
    FakeHaKvBackend backend;
    PutPrefix(backend, {.batch_id = 1, .last_seq = 1});
    PutBatch(backend, MakeBatch(1, 1, 1));
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    applier.Recover(5);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);
    ASSERT_EQ(reader.SetBaselineCursor({.batch_id = 1, .last_seq = 1}),
              ErrorCode::OK);

    const auto result = reader.PollOnce();

    EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(result.applied_entries, 0u);
    EXPECT_EQ(backend.GetCount(BuildBatchRecordKey(kCluster, 1)), 1);
    EXPECT_EQ(backend.range_calls(), 0);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 6u);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 1u);
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 1u);
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     ZeroPrefixDoesNotAdvanceAppliedCursorWhenApplierIsAhead) {
    FakeHaKvBackend backend;
    PutPrefix(backend, {});
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    applier.Recover(1);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);

    const auto result = reader.PollOnce();

    EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(result.error, ErrorCode::OK);
    EXPECT_TRUE(result.durable_prefix_present);
    EXPECT_EQ(result.durable_prefix.batch_id, 0u);
    EXPECT_EQ(result.durable_prefix.last_seq, 0u);
    EXPECT_EQ(result.applied_entries, 0u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 2u);
    EXPECT_FALSE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 0u);
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     DurablePrefixRegressionVariantsFailClosed) {
    struct Case {
        DurablePrefix first;
        DurablePrefix second;
        bool advances;
    };
    const Case cases[] = {
        {{2, 5}, {3, 4}, false},  // sequence regresses
        {{2, 5}, {2, 6}, false},  // same batch, different sequence
        {{2, 5}, {3, 5}, false},  // batch advances without sequence progress
        {{2, 5}, {3, 6}, true},   // monotonic advance
    };
    for (const auto& test_case : cases) {
        SCOPED_TRACE(test_case.advances);
        FakeHaKvBackend backend;
        PutPrefix(backend, test_case.first);
        PutBatch(backend, MakeBatch(test_case.first.batch_id, 1,
                                    test_case.first.last_seq));
        MockMetadataStore metadata;
        OpLogApplier applier(&metadata, kCluster);
        OpLogBatchStandbyReader reader(kCluster, backend, applier);
        ASSERT_EQ(reader.PollOnce().error, ErrorCode::OK);
        ASSERT_EQ(applier.GetExpectedSequenceId(),
                  test_case.first.last_seq + 1);

        if (test_case.advances) {
            PutBatch(backend, MakeBatch(test_case.second.batch_id,
                                        test_case.second.last_seq,
                                        test_case.second.last_seq));
        }
        PutPrefix(backend, test_case.second);
        const auto result = reader.PollOnce();

        if (test_case.advances) {
            EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::OK);
            EXPECT_EQ(result.applied_entries, 1u);
            EXPECT_EQ(applier.GetExpectedSequenceId(),
                      test_case.second.last_seq + 1);
            ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
            EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id,
                      test_case.second.batch_id);
        } else {
            EXPECT_EQ(result.disposition,
                      OpLogBatchStandbyPollDisposition::FATAL);
            EXPECT_EQ(result.error, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
            EXPECT_EQ(result.applied_entries, 0u);
            EXPECT_EQ(applier.GetExpectedSequenceId(),
                      test_case.first.last_seq + 1);
        }
    }
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     FloorReadErrorsClassifyRetryableAndFatal) {
    using Pair = std::pair<ErrorCode, OpLogBatchStandbyPollDisposition>;
    const Pair cases[] = {
        {ErrorCode::ETCD_OPERATION_ERROR,
         OpLogBatchStandbyPollDisposition::RETRYABLE},
        {ErrorCode::ETCD_CTX_CANCELLED,
         OpLogBatchStandbyPollDisposition::RETRYABLE},
        {ErrorCode::INTERNAL_ERROR, OpLogBatchStandbyPollDisposition::FATAL},
    };
    for (const auto& [error, disposition] : cases) {
        SCOPED_TRACE(static_cast<int>(error));
        FakeHaKvBackend backend;
        PutPrefix(backend, {.batch_id = 1, .last_seq = 1});
        PutBatch(backend, MakeBatch(1, 1, 1));
        backend.FailGetAt(kFloorKey, 1, error);
        MockMetadataStore metadata;
        OpLogApplier applier(&metadata, kCluster);
        OpLogBatchStandbyReader reader(kCluster, backend, applier);

        const auto result = reader.PollOnce();

        EXPECT_EQ(result.error, error);
        EXPECT_EQ(result.disposition, disposition);
        EXPECT_FALSE(result.durable_prefix_present);
        EXPECT_EQ(result.applied_entries, 0u);
        EXPECT_EQ(backend.GetCount(BuildDurablePrefixKey(kCluster)), 0);
        EXPECT_EQ(applier.GetExpectedSequenceId(), 1u);
    }
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     FloorReReadErrorOverridesFatalResult) {
    using Pair = std::pair<ErrorCode, OpLogBatchStandbyPollDisposition>;
    const Pair cases[] = {
        {ErrorCode::ETCD_OPERATION_ERROR,
         OpLogBatchStandbyPollDisposition::RETRYABLE},
        {ErrorCode::INTERNAL_ERROR, OpLogBatchStandbyPollDisposition::FATAL},
    };
    for (const auto& [error, disposition] : cases) {
        SCOPED_TRACE(static_cast<int>(error));
        FakeHaKvBackend backend;
        PutPrefix(backend, {.batch_id = 1, .last_seq = 1});
        // The terminal batch is missing, so the first poll fails closed and
        // re-reads the compaction floor before reporting the failure.
        backend.FailGetAt(kFloorKey, 2, error);
        MockMetadataStore metadata;
        OpLogApplier applier(&metadata, kCluster);
        OpLogBatchStandbyReader reader(kCluster, backend, applier);

        const auto result = reader.PollOnce();

        EXPECT_EQ(result.error, error);
        EXPECT_EQ(result.disposition, disposition);
        EXPECT_TRUE(result.durable_prefix_present);
        EXPECT_EQ(result.applied_entries, 0u);
        EXPECT_EQ(applier.GetExpectedSequenceId(), 1u);
    }
}

TEST(OpLogBatchStandbyReaderEdgeTest, InvalidClusterIdFailsClosed) {
    FakeHaKvBackend backend;
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    OpLogBatchStandbyReader reader("bad/cluster", backend, applier);

    const auto result = reader.PollOnce();

    EXPECT_EQ(result.error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::FATAL);
    EXPECT_FALSE(result.durable_prefix_present);
    EXPECT_EQ(result.applied_entries, 0u);

    ViewVersionId view = 0;
    EXPECT_EQ(reader.ReadProducerView(view), ErrorCode::INVALID_PARAMS);
}

TEST(OpLogBatchStandbyReaderEdgeTest, ReadProducerViewReportsStoredVersion) {
    const auto source = PartitionOpLogSourceId(7);
    const auto view_key = BuildProducerViewKey(kCluster, source);
    FakeHaKvBackend backend;
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    OpLogBatchStandbyReader reader(kCluster, backend, applier, source);

    ViewVersionId view = 0;
    EXPECT_EQ(reader.ReadProducerView(view), ErrorCode::ETCD_KEY_NOT_EXIST);

    backend.Put(view_key, "42");
    view = 0;
    EXPECT_EQ(reader.ReadProducerView(view), ErrorCode::OK);
    EXPECT_EQ(view, 42);

    for (const auto* value : {"", "0", "-1", "abc", "4x", " 4", "04", "4 "}) {
        SCOPED_TRACE(value);
        backend.Put(view_key, value);
        EXPECT_EQ(reader.ReadProducerView(view), ErrorCode::INTERNAL_ERROR);
    }
}

TEST(OpLogBatchStandbyReaderEdgeTest, MalformedDurablePrefixFailsClosed) {
    for (const auto* value :
         {"{", "not-json", "[]",
          R"({"schema_version":2,"batch_id":1,"last_seq":1})",
          R"({"schema_version":1,"batch_id":"1","last_seq":1})",
          R"({"schema_version":1,"batch_id":1})"}) {
        SCOPED_TRACE(value);
        FakeHaKvBackend backend;
        backend.Put(BuildDurablePrefixKey(kCluster), value);
        MockMetadataStore metadata;
        OpLogApplier applier(&metadata, kCluster);
        OpLogBatchStandbyReader reader(kCluster, backend, applier);

        const auto result = reader.PollOnce();

        EXPECT_EQ(result.error, ErrorCode::DESERIALIZE_FAIL);
        EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::FATAL);
        EXPECT_FALSE(result.durable_prefix_present);
        EXPECT_EQ(result.applied_entries, 0u);
        EXPECT_EQ(applier.GetExpectedSequenceId(), 1u);
    }
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     BackendGetErrorsClassifyRetryableAndFatal) {
    struct Case {
        std::string key;
        ErrorCode error;
        OpLogBatchStandbyPollDisposition disposition;
    };
    const std::string prefix_key = BuildDurablePrefixKey(kCluster);
    const std::string batch_key = BuildBatchRecordKey(kCluster, 1);
    const Case cases[] = {
        {prefix_key, ErrorCode::ETCD_CTX_CANCELLED,
         OpLogBatchStandbyPollDisposition::RETRYABLE},
        {prefix_key, ErrorCode::INTERNAL_ERROR,
         OpLogBatchStandbyPollDisposition::FATAL},
        {batch_key, ErrorCode::ETCD_OPERATION_ERROR,
         OpLogBatchStandbyPollDisposition::RETRYABLE},
        {batch_key, ErrorCode::ETCD_CTX_CANCELLED,
         OpLogBatchStandbyPollDisposition::RETRYABLE},
        {batch_key, ErrorCode::INTERNAL_ERROR,
         OpLogBatchStandbyPollDisposition::FATAL},
    };
    for (const auto& test_case : cases) {
        SCOPED_TRACE(test_case.key + ":" +
                     std::to_string(static_cast<int>(test_case.error)));
        FakeHaKvBackend backend;
        backend.Put(prefix_key,
                    EncodeDurablePrefix({.batch_id = 1, .last_seq = 1}));
        backend.Put(batch_key, EncodeOpLogBatchRecord(MakeBatch(1, 1, 1)));
        backend.FailGetAt(test_case.key, 1, test_case.error);
        MockMetadataStore metadata;
        OpLogApplier applier(&metadata, kCluster);
        OpLogBatchStandbyReader reader(kCluster, backend, applier);

        const auto result = reader.PollOnce();

        EXPECT_EQ(result.error, test_case.error);
        EXPECT_EQ(result.disposition, test_case.disposition);
        EXPECT_EQ(result.applied_entries, 0u);
        EXPECT_EQ(applier.GetExpectedSequenceId(), 1u);
    }
}

TEST(OpLogBatchStandbyReaderEdgeTest, RangeErrorsClassifyRetryableAndFatal) {
    using Pair = std::pair<ErrorCode, OpLogBatchStandbyPollDisposition>;
    const Pair cases[] = {
        {ErrorCode::ETCD_OPERATION_ERROR,
         OpLogBatchStandbyPollDisposition::RETRYABLE},
        {ErrorCode::ETCD_CTX_CANCELLED,
         OpLogBatchStandbyPollDisposition::RETRYABLE},
        {ErrorCode::INTERNAL_ERROR, OpLogBatchStandbyPollDisposition::FATAL},
    };
    for (const bool serializable : {false, true}) {
        for (const auto& [error, disposition] : cases) {
            SCOPED_TRACE(std::to_string(serializable) + ":" +
                         std::to_string(static_cast<int>(error)));
            FakeHaKvBackend backend;
            PutPrefix(backend, {.batch_id = 1, .last_seq = 1});
            PutBatch(backend, MakeBatch(1, 1, 1));
            backend.FailNextRange(error);
            MockMetadataStore metadata;
            OpLogApplier applier(&metadata, kCluster);
            OpLogBatchStandbyReader reader(kCluster, backend, applier);

            const auto result = reader.PollOnce(64, serializable);

            EXPECT_EQ(result.error, error);
            EXPECT_EQ(result.disposition, disposition);
            EXPECT_TRUE(result.durable_prefix_present);
            EXPECT_EQ(result.applied_entries, 0u);
            EXPECT_EQ(applier.GetExpectedSequenceId(), 1u);
        }
    }
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     CancelBeforeFirstBatchLeavesCursorUntouched) {
    FakeHaKvBackend backend;
    PutPrefix(backend, {.batch_id = 2, .last_seq = 2});
    PutBatch(backend, MakeBatch(1, 1, 1));
    PutBatch(backend, MakeBatch(2, 2, 2));
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);

    const auto cancelled = reader.PollOnce(64, false, [] { return true; });

    EXPECT_EQ(cancelled.error, ErrorCode::ETCD_CTX_CANCELLED);
    EXPECT_EQ(cancelled.disposition,
              OpLogBatchStandbyPollDisposition::RETRYABLE);
    EXPECT_TRUE(cancelled.durable_prefix_present);
    EXPECT_EQ(cancelled.applied_entries, 0u);
    EXPECT_EQ(cancelled.applied_batches, 0u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 1u);
    EXPECT_FALSE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 0u);

    const auto resumed = reader.PollOnce();

    EXPECT_EQ(resumed.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(resumed.applied_entries, 2u);
    EXPECT_EQ(resumed.applied_batches, 2u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 3u);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 2u);
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     OvershootingBatchAppliesOnlyThroughDurablePrefix) {
    FakeHaKvBackend backend;
    PutPrefix(backend, {.batch_id = 3, .last_seq = 3});
    // Batch 1 claims sequences beyond the durable prefix last sequence.
    PutBatch(backend, MakeBatch(1, 1, 5));
    PutBatch(backend, MakeBatch(3, 3, 3));
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);

    const auto result =
        reader.PollOnce(/*max_batches=*/1, /*serializable=*/true);

    EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(result.error, ErrorCode::OK);
    EXPECT_EQ(result.applied_entries, 3u);
    EXPECT_EQ(result.applied_batches, 1u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 4u);
    EXPECT_FALSE(reader.GetLastAppliedDurablePrefix().has_value());
    // The scanned tail does not match the applier, so the reader reports the
    // applied durable prefix instead of the scanned cursor.
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 0u);

    // Even when the applier matches the scanned tail, that tail is beyond the
    // observed durable prefix.
    applier.Recover(5);
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 0u);
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     BatchIdGapWaitsForSerializableSuffixAndFailsOtherwise) {
    FakeHaKvBackend backend;
    PutPrefix(backend, {.batch_id = 3, .last_seq = 3});
    PutBatch(backend, MakeBatch(1, 1, 1));
    PutBatch(backend, MakeBatch(3, 3, 3));
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);

    const auto waiting = reader.PollOnce(64, /*serializable=*/true);

    EXPECT_EQ(waiting.disposition,
              OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX);
    EXPECT_EQ(waiting.error, ErrorCode::OK);
    EXPECT_EQ(waiting.applied_entries, 1u);
    EXPECT_EQ(waiting.applied_batches, 1u);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 1u);
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 1u);

    const auto failed = reader.PollOnce(64, /*serializable=*/false);

    EXPECT_EQ(failed.disposition, OpLogBatchStandbyPollDisposition::FATAL);
    EXPECT_EQ(failed.error, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    EXPECT_EQ(failed.applied_entries, 0u);
    EXPECT_EQ(failed.applied_batches, 0u);

    // Filling the gap lets the reader finish the suffix.
    PutBatch(backend, MakeBatch(2, 2, 2));
    const auto completed = reader.PollOnce(64, /*serializable=*/true);

    EXPECT_EQ(completed.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(completed.applied_entries, 2u);
    EXPECT_EQ(completed.applied_batches, 2u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 4u);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 3u);
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->last_seq, 3u);
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 3u);
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     FirstSequenceGapWaitsForSerializableSuffix) {
    FakeHaKvBackend backend;
    PutPrefix(backend, {.batch_id = 2, .last_seq = 3});
    PutBatch(backend, MakeBatch(2, 3, 3));
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    applier.Recover(1);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);
    ASSERT_EQ(reader.SetBaselineCursor({.batch_id = 1, .last_seq = 1}),
              ErrorCode::OK);

    const auto waiting = reader.PollOnce(64, /*serializable=*/true);

    EXPECT_EQ(waiting.disposition,
              OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX);
    EXPECT_EQ(waiting.error, ErrorCode::OK);
    EXPECT_EQ(waiting.applied_entries, 0u);
    EXPECT_EQ(waiting.applied_batches, 0u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 2u);

    const auto failed = reader.PollOnce(64, /*serializable=*/false);

    EXPECT_EQ(failed.disposition, OpLogBatchStandbyPollDisposition::FATAL);
    EXPECT_EQ(failed.error, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    EXPECT_EQ(failed.applied_entries, 0u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 2u);
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     EmptyBaselineWaitsForFirstBatchOnSerializableRead) {
    struct Case {
        DurablePrefix prefix;
        uint64_t batch_id;
        uint64_t first_seq;
    };
    const Case cases[] = {
        {{2, 2}, 2, 2},  // the first batch id must be one
        {{1, 2}, 1, 2},  // the first sequence must be one
    };
    for (const auto& test_case : cases) {
        SCOPED_TRACE(test_case.batch_id);
        FakeHaKvBackend backend;
        PutPrefix(backend, test_case.prefix);
        PutBatch(backend, MakeBatch(test_case.batch_id, test_case.first_seq,
                                    test_case.prefix.last_seq));
        MockMetadataStore metadata;
        OpLogApplier applier(&metadata, kCluster);
        OpLogBatchStandbyReader reader(kCluster, backend, applier);
        ASSERT_EQ(
            reader.SetBaselineCursor({}, /*durable_prefix_present=*/false),
            ErrorCode::OK);

        const auto waiting = reader.PollOnce(64, /*serializable=*/true);

        EXPECT_EQ(waiting.disposition,
                  OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX);
        EXPECT_EQ(waiting.error, ErrorCode::OK);
        EXPECT_EQ(waiting.applied_entries, 0u);
        EXPECT_EQ(waiting.applied_batches, 0u);
        EXPECT_EQ(applier.GetExpectedSequenceId(), 1u);
        ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
        EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 0u);
        EXPECT_EQ(reader.LastFullyAppliedBatchId(), 0u);

        const auto failed = reader.PollOnce(64, /*serializable=*/false);

        EXPECT_EQ(failed.disposition, OpLogBatchStandbyPollDisposition::FATAL);
        EXPECT_EQ(failed.error, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
        EXPECT_EQ(failed.applied_entries, 0u);
    }
}

TEST(OpLogBatchStandbyReaderEdgeTest, WrappedSequenceTailWaitsOrFails) {
    FakeHaKvBackend backend;
    PutPrefix(backend, {.batch_id = 3, .last_seq = UINT64_MAX});
    PutBatch(backend,
             MakeBatchFromSeqs(1, {UINT64_MAX - 3, UINT64_MAX - 2}));
    PutBatch(backend, MakeBatchFromSeqs(2, {UINT64_MAX - 1, UINT64_MAX}));
    PutBatch(backend, MakeBatchFromSeqs(3, {UINT64_MAX}));
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);

    const auto waiting = reader.PollOnce(64, /*serializable=*/true);

    // Every entry is older than the applier sequence, so nothing is applied
    // and the wrapped tail cannot be proven contiguous.
    EXPECT_EQ(waiting.disposition,
              OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX);
    EXPECT_EQ(waiting.error, ErrorCode::OK);
    EXPECT_EQ(waiting.applied_entries, 0u);
    EXPECT_EQ(waiting.applied_batches, 2u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 1u);

    const auto failed = reader.PollOnce(64, /*serializable=*/false);

    EXPECT_EQ(failed.disposition, OpLogBatchStandbyPollDisposition::FATAL);
    EXPECT_EQ(failed.error, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    EXPECT_EQ(failed.applied_batches, 0u);
}

TEST(OpLogBatchStandbyReaderEdgeTest, CompactionFloorAtOrBeyondEmptyCursor) {
    // A floor beyond an empty cursor requires a rebootstrap.
    {
        FakeHaKvBackend backend;
        backend.Put(kFloorKey, "1");
        PutPrefix(backend, {.batch_id = 1, .last_seq = 1});
        PutBatch(backend, MakeBatch(1, 1, 1));
        MockMetadataStore metadata;
        OpLogApplier applier(&metadata, kCluster);
        OpLogBatchStandbyReader reader(kCluster, backend, applier);

        const auto result = reader.PollOnce();

        EXPECT_EQ(result.disposition,
                  OpLogBatchStandbyPollDisposition::REBOOTSTRAP_REQUIRED);
        EXPECT_EQ(result.error, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
        EXPECT_EQ(result.compaction_floor, 1u);
        EXPECT_FALSE(result.durable_prefix_present);
        EXPECT_EQ(result.applied_entries, 0u);
        EXPECT_EQ(backend.GetCount(BuildDurablePrefixKey(kCluster)), 0);
        EXPECT_EQ(applier.GetExpectedSequenceId(), 1u);
    }
    // A floor equal to the applied cursor keeps polling.
    {
        FakeHaKvBackend backend;
        backend.Put(kFloorKey, "0");
        PutPrefix(backend, {.batch_id = 1, .last_seq = 1});
        PutBatch(backend, MakeBatch(1, 1, 1));
        MockMetadataStore metadata;
        OpLogApplier applier(&metadata, kCluster);
        OpLogBatchStandbyReader reader(kCluster, backend, applier);

        const auto result = reader.PollOnce();

        EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::OK);
        EXPECT_EQ(result.compaction_floor, 0u);
        EXPECT_EQ(result.applied_entries, 1u);
        EXPECT_EQ(applier.GetExpectedSequenceId(), 2u);
    }
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     FloorAdvancingToAppliedCursorRetriesPoll) {
    FakeHaKvBackend backend;
    PutPrefix(backend, {.batch_id = 4, .last_seq = 4});
    PutBatch(backend, MakeBatch(2, 2, 2));
    PutBatch(backend, MakeBatch(4, 4, 4));
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    applier.Recover(1);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);
    ASSERT_EQ(reader.SetBaselineCursor({.batch_id = 1, .last_seq = 1}),
              ErrorCode::OK);

    // The first attempt fails on the missing batch 3. Before the reader
    // reports corruption, pruning advances the floor to the applied cursor
    // and publishes batch 3, so the retried poll completes.
    int floor_reads = 0;
    backend.before_get = [&](std::string_view key) {
        if (std::string_view(kFloorKey) != key) {
            return;
        }
        if (++floor_reads != 2) {
            return;
        }
        backend.Put(kFloorKey, "2");
        PutBatch(backend, MakeBatch(3, 3, 3));
    };

    const auto result = reader.PollOnce();

    EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(result.error, ErrorCode::OK);
    EXPECT_EQ(result.compaction_floor, 2u);
    EXPECT_EQ(result.applied_entries, 2u);
    // Batches completed before the retry are still counted.
    EXPECT_EQ(result.applied_batches, 3u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 5u);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 4u);
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 4u);
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     PrunedSuffixBatchWithoutFloorFailsClosed) {
    for (const bool serializable : {false, true}) {
        SCOPED_TRACE(serializable);
        FakeHaKvBackend backend;
        PutPrefix(backend, {.batch_id = 2, .last_seq = 2});
        PutBatch(backend, MakeBatch(2, 2, 2));
        // The terminal batch is readable but already pruned from the range.
        backend.HideFromRange(BuildBatchRecordKey(kCluster, 2));
        MockMetadataStore metadata;
        OpLogApplier applier(&metadata, kCluster);
        applier.Recover(1);
        OpLogBatchStandbyReader reader(kCluster, backend, applier);
        ASSERT_EQ(reader.SetBaselineCursor({.batch_id = 1, .last_seq = 1}),
                  ErrorCode::OK);

        const auto result = reader.PollOnce(64, serializable);

        const auto expected_error = serializable
                                        ? ErrorCode::OK
                                        : ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
        const auto expected_disposition =
            serializable
                ? OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX
                : OpLogBatchStandbyPollDisposition::FATAL;
        EXPECT_EQ(result.error, expected_error);
        EXPECT_EQ(result.disposition, expected_disposition);
        EXPECT_TRUE(result.durable_prefix_present);
        EXPECT_EQ(result.applied_entries, 0u);
        EXPECT_EQ(result.applied_batches, 0u);
        EXPECT_EQ(applier.GetExpectedSequenceId(), 2u);
        ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
        EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 1u);
    }
}

TEST(OpLogBatchStandbyReaderEdgeTest, InvalidRangeRecordFailsClosed) {
    enum class Variant { kChecksum, kShape, kBatchId };
    for (const Variant variant :
         {Variant::kChecksum, Variant::kShape, Variant::kBatchId}) {
        SCOPED_TRACE(static_cast<int>(variant));
        FakeHaKvBackend backend;
        PutPrefix(backend, {.batch_id = 3, .last_seq = 3});
        PutBatch(backend, MakeBatch(1, 1, 1));
        PutBatch(backend, MakeBatch(3, 3, 3));
        const std::string broken_key = BuildBatchRecordKey(kCluster, 2);
        switch (variant) {
            case Variant::kChecksum: {
                std::string encoded =
                    EncodeOpLogBatchRecord(MakeBatch(2, 2, 2));
                const auto pos = encoded.find_first_of(
                    "0123456789", encoded.rfind(',') + 1);
                ASSERT_NE(std::string::npos, pos);
                encoded[pos] = encoded[pos] == '0' ? '1' : '0';
                backend.Put(broken_key, encoded);
                break;
            }
            case Variant::kShape: {
                OpLogBatchRecord no_entries;
                no_entries.batch_id = 2;
                no_entries.first_seq = 2;
                no_entries.last_seq = 2;
                backend.Put(broken_key, EncodeOpLogBatchRecord(no_entries));
                break;
            }
            case Variant::kBatchId: {
                backend.Put(broken_key,
                            EncodeOpLogBatchRecord(MakeBatch(5, 2, 2)));
                break;
            }
        }
        MockMetadataStore metadata;
        OpLogApplier applier(&metadata, kCluster);
        OpLogBatchStandbyReader reader(kCluster, backend, applier);

        const auto result = reader.PollOnce();

        EXPECT_EQ(result.error, ErrorCode::INTERNAL_ERROR);
        EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::FATAL);
        EXPECT_EQ(result.applied_entries, 0u);
        EXPECT_EQ(result.applied_batches, 0u);
        EXPECT_EQ(applier.GetExpectedSequenceId(), 1u);
    }
}

TEST(OpLogBatchStandbyReaderEdgeTest, ForeignKeyInBatchRangeIsIgnored) {
    FakeHaKvBackend backend;
    PutPrefix(backend, {.batch_id = 3, .last_seq = 3});
    PutBatch(backend, MakeBatch(1, 1, 1));
    PutBatch(backend, MakeBatch(2, 2, 2));
    PutBatch(backend, MakeBatch(3, 3, 3));
    // Sorts between batch 2 and batch 3 but is not a batch record key.
    backend.Put(BuildBatchRecordKey(kCluster, 2) + "x", "not-a-batch");
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);

    const auto result = reader.PollOnce();

    EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(result.applied_entries, 3u);
    EXPECT_EQ(result.applied_batches, 3u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 4u);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 3u);
}

TEST(OpLogBatchStandbyReaderEdgeTest, TargetBatchIdMismatchFailsClosed) {
    FakeHaKvBackend backend;
    PutPrefix(backend, {.batch_id = 1, .last_seq = 1});
    backend.Put(BuildBatchRecordKey(kCluster, 1),
                EncodeOpLogBatchRecord(MakeBatch(7, 1, 1)));
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);

    const auto result = reader.PollOnce();

    EXPECT_EQ(result.error, ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::FATAL);
    EXPECT_TRUE(result.durable_prefix_present);
    EXPECT_EQ(result.applied_entries, 0u);
    EXPECT_EQ(backend.range_calls(), 0);
}

TEST(OpLogBatchStandbyReaderEdgeTest, UnlimitedPageAppliesEveryBatch) {
    FakeHaKvBackend backend;
    PutPrefix(backend, {.batch_id = 3, .last_seq = 3});
    for (uint64_t id = 1; id <= 3; ++id) {
        PutBatch(backend, MakeBatch(id, id, id));
    }
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);

    const auto result = reader.PollOnce(/*max_batches=*/0);

    EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(result.applied_entries, 3u);
    EXPECT_EQ(result.applied_batches, 3u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 4u);
    const std::vector<size_t> expected_limits{0};
    EXPECT_EQ(backend.range_limits(), expected_limits);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 3u);
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 3u);
}

TEST(OpLogBatchStandbyReaderEdgeTest, PageLimitIsForwardedAndResumes) {
    FakeHaKvBackend backend;
    PutPrefix(backend, {.batch_id = 3, .last_seq = 3});
    for (uint64_t id = 1; id <= 3; ++id) {
        PutBatch(backend, MakeBatch(id, id, id));
    }
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);

    const auto first = reader.PollOnce(/*max_batches=*/1);
    ASSERT_EQ(first.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(first.applied_entries, 1u);
    EXPECT_EQ(first.applied_batches, 1u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 2u);
    EXPECT_FALSE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 1u);

    const auto second = reader.PollOnce(/*max_batches=*/1);
    ASSERT_EQ(second.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(second.applied_entries, 1u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 3u);
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 2u);

    const auto third = reader.PollOnce(/*max_batches=*/1);
    ASSERT_EQ(third.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(third.applied_entries, 1u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 4u);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 3u);
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 3u);

    const std::vector<size_t> expected_limits{1, 1, 1};
    EXPECT_EQ(backend.range_limits(), expected_limits);
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     FullPageEndingAtDurablePrefixCompletes) {
    FakeHaKvBackend backend;
    PutPrefix(backend, {.batch_id = 3, .last_seq = 3});
    for (uint64_t id = 1; id <= 3; ++id) {
        PutBatch(backend, MakeBatch(id, id, id));
    }
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);

    const auto result = reader.PollOnce(/*max_batches=*/3);

    EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(result.applied_entries, 3u);
    EXPECT_EQ(result.applied_batches, 3u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 4u);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 3u);
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 3u);
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     AlreadyAppliedSuffixDoesNotSeedAppliedPrefix) {
    for (const bool serializable : {false, true}) {
        SCOPED_TRACE(serializable);
        FakeHaKvBackend backend;
        PutPrefix(backend, {.batch_id = 1, .last_seq = 1});
        PutBatch(backend, MakeBatch(1, 1, 1));
        MockMetadataStore metadata;
        OpLogApplier applier(&metadata, kCluster);
        applier.Recover(5);
        OpLogBatchStandbyReader reader(kCluster, backend, applier);

        const auto result = reader.PollOnce(64, serializable);

        EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::OK);
        EXPECT_EQ(result.applied_entries, 0u);
        EXPECT_EQ(result.applied_batches, 1u);
        EXPECT_EQ(applier.GetExpectedSequenceId(), 6u);
        EXPECT_FALSE(reader.GetLastAppliedDurablePrefix().has_value());
        EXPECT_EQ(reader.LastFullyAppliedBatchId(), 0u);
    }
}

TEST(OpLogBatchStandbyReaderEdgeTest, ApplierRejectionFailsClosed) {
    FakeHaKvBackend backend;
    PutPrefix(backend, {.batch_id = 1, .last_seq = 2});
    OpLogBatchRecord batch;
    batch.batch_id = 1;
    batch.first_seq = 1;
    batch.last_seq = 2;
    batch.entries.push_back(MakeEntry(1));
    // Rejected by the applier while no vsegment state handler is installed.
    batch.entries.push_back(MakeEntry(2, OpType::VSEGMENT_STATE));
    PutBatch(backend, batch);
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);

    const auto result = reader.PollOnce();

    EXPECT_EQ(result.error, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::FATAL);
    EXPECT_EQ(result.applied_entries, 1u);
    EXPECT_EQ(result.applied_batches, 0u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 2u);
    EXPECT_FALSE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 0u);

    // Once the applier accepts the record, the retry finishes the batch and
    // skips the entry that was already applied.
    applier.SetVSegmentStateHandler([](const OpLogEntry&) { return true; });
    const auto retried = reader.PollOnce();

    EXPECT_EQ(retried.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(retried.applied_entries, 1u);
    EXPECT_EQ(retried.applied_batches, 1u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 3u);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 1u);
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     ReSeedingAfterRebootstrapReplacesCursor) {
    FakeHaKvBackend backend;
    backend.Put(kFloorKey, "2");
    PutPrefix(backend, {.batch_id = 3, .last_seq = 3});
    for (uint64_t id = 1; id <= 3; ++id) {
        PutBatch(backend, MakeBatch(id, id, id));
    }
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);

    const auto rebootstrap = reader.PollOnce();
    ASSERT_EQ(rebootstrap.disposition,
              OpLogBatchStandbyPollDisposition::REBOOTSTRAP_REQUIRED);
    EXPECT_EQ(rebootstrap.compaction_floor, 2u);

    // A materialized snapshot through batch 2 re-seeds the reader.
    applier.Recover(2);
    ASSERT_EQ(reader.SetBaselineCursor({.batch_id = 2, .last_seq = 2}),
              ErrorCode::OK);

    const auto result = reader.PollOnce();

    EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(result.applied_entries, 1u);
    EXPECT_EQ(result.applied_batches, 1u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 4u);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 3u);
}

TEST(OpLogBatchStandbyReaderEdgeTest,
     SerializablePartialPageSeedsAppliedPrefix) {
    FakeHaKvBackend backend;
    PutPrefix(backend, {.batch_id = 3, .last_seq = 3});
    PutBatch(backend, MakeBatch(2, 2, 2));
    PutBatch(backend, MakeBatch(3, 3, 3));
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, kCluster);
    applier.Recover(1);
    OpLogBatchStandbyReader reader(kCluster, backend, applier);
    ASSERT_EQ(reader.SetBaselineCursor({.batch_id = 1, .last_seq = 1}),
              ErrorCode::OK);

    const auto partial =
        reader.PollOnce(/*max_batches=*/1, /*serializable=*/true);

    EXPECT_EQ(partial.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(partial.applied_entries, 1u);
    EXPECT_EQ(partial.applied_batches, 1u);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 2u);
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->last_seq, 2u);
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 2u);

    const auto rest =
        reader.PollOnce(/*max_batches=*/1, /*serializable=*/false);

    EXPECT_EQ(rest.disposition, OpLogBatchStandbyPollDisposition::OK);
    EXPECT_EQ(rest.applied_entries, 1u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 4u);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 3u);
}

}  // namespace mooncake::test
