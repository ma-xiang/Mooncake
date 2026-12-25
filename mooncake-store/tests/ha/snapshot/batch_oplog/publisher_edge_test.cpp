// Edge-case unit tests for BatchOpLogSnapshotPublisher
// (ha/snapshot/batch_oplog/batch_oplog_snapshot_publisher.{h,cpp}): the
// parameter guards, descriptor and pointer decoding failures, the cursor
// comparisons against both pointers, the maintenance-lock and pointer
// compares emitted into the transaction, and the expected-fallback output in
// every pointer combination. No etcd, network, Transfer Engine or master
// process is needed: the backend is an in-memory fake and the lease comes
// from SnapshotMaintenanceLease::MakeForTesting.

#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_publisher.h"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "ha/kv/ha_kv_backend.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/snapshot_maintenance_lease.h"

namespace mooncake::test {
namespace {

constexpr char kCluster[] = "cluster";
constexpr char kOwner[] = "101";

std::string MaintenanceKey() {
    return ha::BuildBatchOpLogSnapshotMaintenanceKey(kCluster);
}

std::string LatestKey() {
    return ha::BuildBatchOpLogSnapshotLatestKey(kCluster);
}

std::string FallbackKey() {
    return ha::BuildBatchOpLogSnapshotFallbackKey(kCluster);
}

// In-memory backend with the knobs the publisher paths need: per-key read
// failures, transaction failures, a racer that mutates one key right before
// the compares run, a lease that is dropped while the pointers are read, a
// transaction-support switch, and the last transaction for inspection.
class FakeBackend final : public HaKvBackend {
   public:
    ErrorCode DeleteRange(std::string_view, std::string_view) override {
        return ErrorCode::INVALID_PARAMS;
    }

    ErrorCode Get(std::string_view key, std::string& value) override {
        ++get_count;
        if (lease_to_release != nullptr && key == release_key) {
            lease_to_release->Release();
        }
        const auto failure = get_errors.find(std::string(key));
        if (failure != get_errors.end()) {
            return failure->second;
        }
        const auto it = values.find(std::string(key));
        if (it == values.end()) return ErrorCode::ETCD_KEY_NOT_EXIST;
        value = it->second;
        return ErrorCode::OK;
    }

    ErrorCode Put(std::string_view key, std::string_view value) override {
        const std::string owned_key(key);
        values[owned_key] = std::string(value);
        if (!create_revisions.contains(owned_key)) {
            create_revisions[owned_key] = next_create_revision++;
        }
        return ErrorCode::OK;
    }

    ErrorCode Range(std::string_view, std::string_view, size_t,
                    std::vector<KvPair>&) override {
        return ErrorCode::OK;
    }

    bool SupportsTxn() const override { return supports_txn; }

    ErrorCode Txn(const KvTxn& txn) override {
        ++txn_count;
        last_txn = txn;
        if (!mutate_key.empty()) {
            values[mutate_key] = mutate_value;
            mutate_key.clear();
        }
        if (next_txn_error != ErrorCode::OK) {
            const auto error = next_txn_error;
            next_txn_error = ErrorCode::OK;
            return error;
        }
        for (const auto& compare : txn.compares) {
            const auto it = values.find(compare.key);
            if (compare.kind == KvCompareKind::kKeyNotExists) {
                if (it != values.end()) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            } else if (compare.kind == KvCompareKind::kCreateRevisionEquals) {
                const auto revision = create_revisions.find(compare.key);
                if (revision == create_revisions.end() ||
                    revision->second != compare.expected_revision) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            } else if (it == values.end() ||
                       it->second != compare.expected_value) {
                return ErrorCode::ETCD_TRANSACTION_FAIL;
            }
        }
        for (const auto& put : txn.puts) {
            values[put.key] = put.value;
            if (!create_revisions.contains(put.key)) {
                create_revisions[put.key] = next_create_revision++;
            }
        }
        return ErrorCode::OK;
    }

    std::map<std::string, std::string> values;
    std::map<std::string, EtcdRevisionId> create_revisions;
    std::map<std::string, ErrorCode> get_errors;
    ErrorCode next_txn_error{ErrorCode::OK};
    std::string mutate_key;
    std::string mutate_value;
    std::string release_key;
    SnapshotMaintenanceLease* lease_to_release{nullptr};
    bool supports_txn{true};
    size_t get_count{0};
    size_t txn_count{0};
    EtcdRevisionId next_create_revision{1};
    KvTxn last_txn;
};

ha::BatchOpLogSnapshotDescriptor MakeDescriptorStruct(
    uint64_t batch_id, int64_t lease_id = 101, ViewVersionId view = 7) {
    ha::BatchOpLogSnapshotDescriptor descriptor;
    descriptor.snapshot_id = ha::BuildBatchOpLogSnapshotId(batch_id, lease_id);
    descriptor.last_included_seq = batch_id * 10;
    descriptor.last_included_batch_id = batch_id;
    descriptor.producer_view_version = view;
    descriptor.manifest_key =
        "snapshots/batch-oplog/" + descriptor.snapshot_id + "/manifest.json";
    descriptor.manifest_size = 1;
    descriptor.created_at_ms = 1234;
    return descriptor;
}

std::string MakeDescriptor(uint64_t batch_id, int64_t lease_id = 101,
                           ViewVersionId view = 7) {
    return ha::EncodeBatchOpLogSnapshotDescriptor(
        MakeDescriptorStruct(batch_id, lease_id, view));
}

// Encodes a descriptor whose snapshot_id is supplied verbatim, so the id can
// embed an owner token other than the publishing lease's.
std::string MakeDescriptorWithSnapshotId(uint64_t batch_id,
                                         std::string snapshot_id,
                                         ViewVersionId view = 7) {
    auto descriptor = MakeDescriptorStruct(batch_id, 101, view);
    descriptor.snapshot_id = std::move(snapshot_id);
    descriptor.manifest_key =
        "snapshots/batch-oplog/" + descriptor.snapshot_id + "/manifest.json";
    return ha::EncodeBatchOpLogSnapshotDescriptor(descriptor);
}

// Returns the first compare the publisher emitted for `key` and `kind`, or
// nullptr when the transaction does not contain one.
const KvCompare* FindCompare(const KvTxn& txn, const std::string& key,
                             KvCompareKind kind) {
    for (const auto& compare : txn.compares) {
        if (compare.key == key && compare.kind == kind) return &compare;
    }
    return nullptr;
}

// ---------------------------------------------------------------------------
// Parameter guards
// ---------------------------------------------------------------------------

TEST(BatchOpLogSnapshotPublisherEdgeTest, RejectsBackendWithoutTransactionSupport) {
    FakeBackend backend;
    backend.supports_txn = false;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
    BatchOpLogSnapshotPublisher publisher(backend, kCluster);

    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              publisher.Publish(*lease, MakeDescriptor(1)));
    EXPECT_EQ(0u, backend.get_count);
    EXPECT_EQ(0u, backend.txn_count);
    EXPECT_FALSE(backend.values.contains(LatestKey()));
    EXPECT_FALSE(backend.values.contains(FallbackKey()));
}

TEST(BatchOpLogSnapshotPublisherEdgeTest, RejectsEmptyClusterId) {
    FakeBackend backend;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
    BatchOpLogSnapshotPublisher publisher(backend, "");

    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              publisher.Publish(*lease, MakeDescriptor(1)));
    EXPECT_EQ(0u, backend.get_count);
    EXPECT_EQ(0u, backend.txn_count);
    EXPECT_FALSE(backend.values.contains(LatestKey()));
    EXPECT_FALSE(backend.values.contains(FallbackKey()));
}

TEST(BatchOpLogSnapshotPublisherEdgeTest, RejectsClusterIdThatCannotBuildKeys) {
    FakeBackend backend;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
    // A cluster id carrying a path separator is not a valid component, so
    // every control key builder returns an empty key.
    ASSERT_TRUE(ha::BuildBatchOpLogSnapshotLatestKey("bad/cluster").empty());
    ASSERT_TRUE(ha::BuildBatchOpLogSnapshotFallbackKey("bad/cluster").empty());
    ASSERT_TRUE(
        ha::BuildBatchOpLogSnapshotMaintenanceKey("bad/cluster").empty());
    BatchOpLogSnapshotPublisher publisher(backend, "bad/cluster");

    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              publisher.Publish(*lease, MakeDescriptor(1)));
    EXPECT_EQ(0u, backend.get_count);
    EXPECT_EQ(0u, backend.txn_count);
    EXPECT_FALSE(backend.values.contains(LatestKey()));
}

TEST(BatchOpLogSnapshotPublisherEdgeTest,
     RejectsEmptyOwnerTokenBeforeReadingPointers) {
    FakeBackend backend;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, "");
    ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
    BatchOpLogSnapshotPublisher publisher(backend, kCluster);

    // A lease without an owner token is not held, so Publish stops before the
    // owner-token guard inside PublishImpl.
    EXPECT_FALSE(lease->IsHeld());
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              publisher.Publish(*lease, MakeDescriptor(1)));
    EXPECT_EQ(0u, backend.get_count);
    EXPECT_EQ(0u, backend.txn_count);
    EXPECT_FALSE(backend.values.contains(LatestKey()));
}

TEST(BatchOpLogSnapshotPublisherEdgeTest, RejectsLeaseFromAnotherCluster) {
    FakeBackend backend;
    auto lease =
        SnapshotMaintenanceLease::MakeForTesting("other-cluster", kOwner);
    ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
    BatchOpLogSnapshotPublisher publisher(backend, kCluster);
    ASSERT_NE(lease->lock_key(), MaintenanceKey());

    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              publisher.Publish(*lease, MakeDescriptor(1)));
    EXPECT_EQ(2u, backend.get_count);
    EXPECT_EQ(0u, backend.txn_count);
    EXPECT_FALSE(backend.values.contains(LatestKey()));
    EXPECT_FALSE(backend.values.contains(FallbackKey()));
}

TEST(BatchOpLogSnapshotPublisherEdgeTest,
     RejectsSourceScopedPublisherWithUnscopedLease) {
    FakeBackend backend;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    const auto source_maintenance =
        ha::BuildBatchOpLogSnapshotMaintenanceKey(kCluster, "standby-a");
    ASSERT_EQ(ErrorCode::OK, backend.Put(source_maintenance, kOwner));
    BatchOpLogSnapshotPublisher publisher(backend, kCluster, "standby-a");
    // MakeForTesting always locks the cluster-wide maintenance key, so a
    // source-scoped publisher never matches the lease it is handed.
    ASSERT_NE(lease->lock_key(), source_maintenance);
    ASSERT_NE(ha::BuildBatchOpLogSnapshotLatestKey(kCluster),
              ha::BuildBatchOpLogSnapshotLatestKey(kCluster, "standby-a"));

    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              publisher.Publish(*lease, MakeDescriptor(1)));
    // Both pointer reads used the source-scoped keys.
    EXPECT_EQ(2u, backend.get_count);
    EXPECT_EQ(0u, backend.txn_count);
    EXPECT_FALSE(backend.values.contains(
        ha::BuildBatchOpLogSnapshotLatestKey(kCluster, "standby-a")));
    EXPECT_FALSE(backend.values.contains(
        ha::BuildBatchOpLogSnapshotFallbackKey(kCluster, "standby-a")));
    EXPECT_FALSE(backend.values.contains(LatestKey()));
}

// ---------------------------------------------------------------------------
// Candidate descriptor validation
// ---------------------------------------------------------------------------

TEST(BatchOpLogSnapshotPublisherEdgeTest, RejectsDescriptorsThatDoNotDecode) {
    struct DescriptorCase {
        const char* name;
        std::string json;
    };

    const auto valid = MakeDescriptorStruct(1);
    auto negative_view = valid;
    negative_view.producer_view_version = -1;
    auto zero_manifest = valid;
    zero_manifest.manifest_size = 0;
    auto negative_created = valid;
    negative_created.created_at_ms = -1;
    auto unsupported_version = valid;
    unsupported_version.schema_version = 99;
    auto unsupported_format = valid;
    unsupported_format.snapshot_format = "standby-oplog-materialized/v9";
    auto mismatched_cursors = valid;
    mismatched_cursors.last_included_seq = 0;
    auto zero_lease_id = valid;
    zero_lease_id.snapshot_id = "1-0";
    auto non_canonical_id = valid;
    non_canonical_id.snapshot_id = "01-101";

    const std::string missing_manifest_key =
        R"({"schema_version":1,"snapshot_format":"standby-oplog-materialized/v1",)"
        R"("snapshot_id":"1-101","last_included_seq":10,"last_included_batch_id":1,)"
        R"("producer_view_version":7,"manifest_size":1,"manifest_crc32c":0,)"
        R"("created_at_ms":1234})";

    const std::vector<DescriptorCase> cases{
        {"empty", ""},
        {"not json", "not-json"},
        {"json array", "[]"},
        {"json scalar", "42"},
        {"missing manifest key", missing_manifest_key},
        {"negative producer view",
         ha::EncodeBatchOpLogSnapshotDescriptor(negative_view)},
        {"zero manifest size",
         ha::EncodeBatchOpLogSnapshotDescriptor(zero_manifest)},
        {"negative created_at_ms",
         ha::EncodeBatchOpLogSnapshotDescriptor(negative_created)},
        {"unsupported schema version",
         ha::EncodeBatchOpLogSnapshotDescriptor(unsupported_version)},
        {"unsupported snapshot format",
         ha::EncodeBatchOpLogSnapshotDescriptor(unsupported_format)},
        {"mismatched cursors",
         ha::EncodeBatchOpLogSnapshotDescriptor(mismatched_cursors)},
        {"zero lease id in snapshot id",
         ha::EncodeBatchOpLogSnapshotDescriptor(zero_lease_id)},
        {"non canonical snapshot id",
         ha::EncodeBatchOpLogSnapshotDescriptor(non_canonical_id)},
    };

    for (const auto& test_case : cases) {
        SCOPED_TRACE(test_case.name);
        FakeBackend backend;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
        BatchOpLogSnapshotPublisher publisher(backend, kCluster);

        EXPECT_EQ(ErrorCode::INVALID_PARAMS,
                  publisher.Publish(*lease, test_case.json));
        EXPECT_EQ(0u, backend.get_count);
        EXPECT_EQ(0u, backend.txn_count);
        EXPECT_FALSE(backend.values.contains(LatestKey()));
        EXPECT_FALSE(backend.values.contains(FallbackKey()));
    }
}

TEST(BatchOpLogSnapshotPublisherEdgeTest,
     RejectsSnapshotIdWithoutCurrentOwnerToken) {
    // "1-999" decodes (the batch cursor matches and the lease id is
    // positive) but does not embed the token of the publishing lease.
    const auto foreign = MakeDescriptorWithSnapshotId(1, "1-999");
    ASSERT_TRUE(ha::DecodeBatchOpLogSnapshotDescriptor(foreign).has_value());

    FakeBackend backend;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
    BatchOpLogSnapshotPublisher publisher(backend, kCluster);
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, publisher.Publish(*lease, foreign));
    EXPECT_EQ(0u, backend.get_count);
    EXPECT_EQ(0u, backend.txn_count);
    EXPECT_FALSE(backend.values.contains(LatestKey()));

    // The very same descriptor publishes once the lease owns that token.
    FakeBackend matching;
    auto owning_lease =
        SnapshotMaintenanceLease::MakeForTesting(kCluster, "999");
    ASSERT_EQ(ErrorCode::OK, matching.Put(MaintenanceKey(), "999"));
    BatchOpLogSnapshotPublisher owning_publisher(matching, kCluster);
    EXPECT_EQ(ErrorCode::OK, owning_publisher.Publish(*owning_lease, foreign));
    EXPECT_EQ(foreign, matching.values.at(LatestKey()));
}

// ---------------------------------------------------------------------------
// Pointer reads
// ---------------------------------------------------------------------------

TEST(BatchOpLogSnapshotPublisherEdgeTest, PropagatesPointerReadErrors) {
    const std::vector<std::pair<std::string, std::string>> pointers{
        {LatestKey(), "latest"},
        {FallbackKey(), "fallback"},
    };
    for (const auto& [key, name] : pointers) {
        SCOPED_TRACE(name);
        for (const auto error :
             {ErrorCode::ETCD_OPERATION_ERROR, ErrorCode::ETCD_CTX_CANCELLED}) {
            SCOPED_TRACE(static_cast<int>(error));
            FakeBackend backend;
            backend.get_errors[key] = error;
            auto lease =
                SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
            ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
            BatchOpLogSnapshotPublisher publisher(backend, kCluster);
            std::optional<std::string> expected{std::string("sentinel")};

            EXPECT_EQ(error,
                      publisher.Publish(*lease, MakeDescriptor(1), &expected));
            ASSERT_TRUE(expected.has_value());
            EXPECT_EQ("sentinel", *expected);
            EXPECT_EQ(0u, backend.txn_count);
            EXPECT_FALSE(backend.values.contains(LatestKey()));
            EXPECT_FALSE(backend.values.contains(FallbackKey()));
        }
    }
}

TEST(BatchOpLogSnapshotPublisherEdgeTest, TreatsEmptyPointerValuesAsCorrupt) {
    // A present-but-empty fallback cannot be decoded: it is an internal
    // error, not a missing key.
    {
        FakeBackend backend;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
        ASSERT_EQ(ErrorCode::OK, backend.Put(FallbackKey(), ""));
        BatchOpLogSnapshotPublisher publisher(backend, kCluster);

        EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
                  publisher.Publish(*lease, MakeDescriptor(6)));
        EXPECT_EQ(0u, backend.txn_count);
        EXPECT_FALSE(backend.values.contains(LatestKey()));
        EXPECT_EQ("", backend.values.at(FallbackKey()));
    }
    // A present-but-empty latest is treated as unusable, so a valid fallback
    // still bounds the candidate and is reported as the expected fallback.
    {
        FakeBackend backend;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
        const auto fallback = MakeDescriptor(5);
        ASSERT_EQ(ErrorCode::OK, backend.Put(FallbackKey(), fallback));
        ASSERT_EQ(ErrorCode::OK, backend.Put(LatestKey(), ""));
        BatchOpLogSnapshotPublisher publisher(backend, kCluster);
        std::optional<std::string> expected;

        const auto candidate = MakeDescriptor(6);
        ASSERT_EQ(ErrorCode::OK,
                  publisher.Publish(*lease, candidate, &expected));
        ASSERT_TRUE(expected.has_value());
        EXPECT_EQ(fallback, *expected);
        EXPECT_EQ(candidate, backend.values.at(LatestKey()));
        EXPECT_EQ(fallback, backend.values.at(FallbackKey()));
        // The unusable latest was still fenced on its raw (empty) value.
        const auto* latest_compare = FindCompare(
            backend.last_txn, LatestKey(), KvCompareKind::kValueEquals);
        ASSERT_NE(nullptr, latest_compare);
        EXPECT_EQ("", latest_compare->expected_value);
    }
}

TEST(BatchOpLogSnapshotPublisherEdgeTest,
     RejectsCorruptFallbackEvenWhenLatestIsValid) {
    FakeBackend backend;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
    const auto latest = MakeDescriptor(1);
    ASSERT_EQ(ErrorCode::OK, backend.Put(LatestKey(), latest));
    ASSERT_EQ(ErrorCode::OK, backend.Put(FallbackKey(), "not-json"));
    BatchOpLogSnapshotPublisher publisher(backend, kCluster);

    // The fallback is decoded before the latest pointer is inspected, so a
    // usable latest does not rescue a corrupt fallback.
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
              publisher.Publish(*lease, MakeDescriptor(2)));
    EXPECT_EQ(0u, backend.txn_count);
    EXPECT_EQ(latest, backend.values.at(LatestKey()));
    EXPECT_EQ("not-json", backend.values.at(FallbackKey()));
}

// ---------------------------------------------------------------------------
// Cursor comparisons
// ---------------------------------------------------------------------------

TEST(BatchOpLogSnapshotPublisherEdgeTest,
     RejectsCandidatesAtOrBelowFallbackWhenLatestIsMissing) {
    // With no latest pointer the fallback is the only bound, and the bound
    // is inclusive.
    for (const uint64_t candidate_batch :
         {uint64_t{0}, uint64_t{4}, uint64_t{5}}) {
        SCOPED_TRACE(candidate_batch);
        FakeBackend backend;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
        const auto fallback = MakeDescriptor(5);
        ASSERT_EQ(ErrorCode::OK, backend.Put(FallbackKey(), fallback));
        BatchOpLogSnapshotPublisher publisher(backend, kCluster);

        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
                  publisher.Publish(*lease, MakeDescriptor(candidate_batch)));
        EXPECT_EQ(0u, backend.txn_count);
        EXPECT_FALSE(backend.values.contains(LatestKey()));
        EXPECT_EQ(fallback, backend.values.at(FallbackKey()));
    }

    // The zero cursor bounds a zero candidate too.
    {
        FakeBackend backend;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
        ASSERT_EQ(ErrorCode::OK, backend.Put(FallbackKey(), MakeDescriptor(0)));
        BatchOpLogSnapshotPublisher publisher(backend, kCluster);

        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
                  publisher.Publish(*lease, MakeDescriptor(0)));
        EXPECT_EQ(0u, backend.txn_count);
        EXPECT_FALSE(backend.values.contains(LatestKey()));
    }

    // One past the fallback cursor is accepted and the fallback is kept.
    {
        FakeBackend backend;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
        const auto fallback = MakeDescriptor(5);
        ASSERT_EQ(ErrorCode::OK, backend.Put(FallbackKey(), fallback));
        BatchOpLogSnapshotPublisher publisher(backend, kCluster);

        const auto candidate = MakeDescriptor(6);
        EXPECT_EQ(ErrorCode::OK, publisher.Publish(*lease, candidate));
        EXPECT_EQ(candidate, backend.values.at(LatestKey()));
        EXPECT_EQ(fallback, backend.values.at(FallbackKey()));
    }
}

TEST(BatchOpLogSnapshotPublisherEdgeTest,
     RejectsEqualBatchIdWithNewerProducerViewWhenSourceIsEmpty) {
    FakeBackend backend;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
    BatchOpLogSnapshotPublisher publisher(backend, kCluster);

    const auto first = MakeDescriptor(4, 101, 7);
    ASSERT_EQ(ErrorCode::OK, publisher.Publish(*lease, first));
    const auto txn_count = backend.txn_count;

    // Same cursor, newer view: the cluster-wide publisher (empty source id)
    // rejects it, because the view tie-break only applies to source scopes.
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              publisher.Publish(*lease, MakeDescriptor(4, 101, 99)));
    EXPECT_EQ(txn_count, backend.txn_count);
    EXPECT_EQ(first, backend.values.at(LatestKey()));

    // A strictly newer cursor is accepted even with an older view.
    EXPECT_EQ(ErrorCode::OK,
              publisher.Publish(*lease, MakeDescriptor(5, 101, 3)));
}

TEST(BatchOpLogSnapshotPublisherEdgeTest, AcceptsCandidateBetweenLatestAndFallback) {
    FakeBackend backend;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
    const auto latest = MakeDescriptor(1);
    const auto fallback = MakeDescriptor(5);
    ASSERT_EQ(ErrorCode::OK, backend.Put(LatestKey(), latest));
    ASSERT_EQ(ErrorCode::OK, backend.Put(FallbackKey(), fallback));
    BatchOpLogSnapshotPublisher publisher(backend, kCluster);

    const auto candidate = MakeDescriptor(3);
    ASSERT_EQ(ErrorCode::OK, publisher.Publish(*lease, candidate));
    // The fallback bound only applies when the latest pointer is unusable, so
    // the newer fallback is rotated away in favor of the previous latest.
    EXPECT_EQ(latest, backend.values.at(FallbackKey()));
    EXPECT_EQ(candidate, backend.values.at(LatestKey()));
}

TEST(BatchOpLogSnapshotPublisherEdgeTest, PublishesAcrossBatchCursorBoundaries) {
    FakeBackend backend;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
    BatchOpLogSnapshotPublisher publisher(backend, kCluster);

    const auto zero = MakeDescriptor(0);
    ASSERT_EQ(ErrorCode::OK, publisher.Publish(*lease, zero));
    EXPECT_EQ(zero, backend.values.at(LatestKey()));
    // Re-publishing the zero cursor is rejected: equal cursors never win.
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              publisher.Publish(*lease, zero));
    // One past zero is a strict advance.
    const auto one = MakeDescriptor(1);
    ASSERT_EQ(ErrorCode::OK, publisher.Publish(*lease, one));
    EXPECT_EQ(zero, backend.values.at(FallbackKey()));

    // A large cursor and its immediate successor.
    const uint64_t large = 4000000000000ULL;
    const auto large_descriptor = MakeDescriptor(large);
    ASSERT_EQ(ErrorCode::OK, publisher.Publish(*lease, large_descriptor));
    const auto next = MakeDescriptor(large + 1);
    ASSERT_EQ(ErrorCode::OK, publisher.Publish(*lease, next));
    EXPECT_EQ(large_descriptor, backend.values.at(FallbackKey()));
    EXPECT_EQ(next, backend.values.at(LatestKey()));
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              publisher.Publish(*lease, next));
}

// ---------------------------------------------------------------------------
// Transaction shape, fences and races
// ---------------------------------------------------------------------------

TEST(BatchOpLogSnapshotPublisherEdgeTest, EmitsFencesAndPointerComparesInOrder) {
    FakeBackend backend;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
    ASSERT_EQ(ErrorCode::OK, backend.Put("/fence/assignment", "owner"));
    BatchOpLogSnapshotPublisher publisher(backend, kCluster);
    const std::vector<KvCompare> fences{
        {"/fence/assignment", KvCompareKind::kValueEquals, "owner"}};

    const auto first = MakeDescriptor(1);
    ASSERT_EQ(ErrorCode::OK,
              publisher.Publish(*lease, first, nullptr, fences));
    ASSERT_EQ(5u, backend.last_txn.compares.size());
    // Caller fences come first, then the maintenance lock value and create
    // revision, then the two pointer compares.
    EXPECT_EQ("/fence/assignment", backend.last_txn.compares[0].key);
    EXPECT_EQ(KvCompareKind::kValueEquals, backend.last_txn.compares[0].kind);
    EXPECT_EQ("owner", backend.last_txn.compares[0].expected_value);
    EXPECT_EQ(MaintenanceKey(), backend.last_txn.compares[1].key);
    EXPECT_EQ(KvCompareKind::kValueEquals, backend.last_txn.compares[1].kind);
    EXPECT_EQ(kOwner, backend.last_txn.compares[1].expected_value);
    EXPECT_EQ(MaintenanceKey(), backend.last_txn.compares[2].key);
    EXPECT_EQ(KvCompareKind::kCreateRevisionEquals,
              backend.last_txn.compares[2].kind);
    EXPECT_EQ(lease->lock_create_revision(),
              backend.last_txn.compares[2].expected_revision);
    EXPECT_EQ(LatestKey(), backend.last_txn.compares[3].key);
    EXPECT_EQ(KvCompareKind::kKeyNotExists, backend.last_txn.compares[3].kind);
    EXPECT_EQ(FallbackKey(), backend.last_txn.compares[4].key);
    EXPECT_EQ(KvCompareKind::kKeyNotExists, backend.last_txn.compares[4].kind);
    ASSERT_EQ(1u, backend.last_txn.puts.size());
    EXPECT_EQ(LatestKey(), backend.last_txn.puts[0].key);
    EXPECT_EQ(first, backend.last_txn.puts[0].value);

    // The second publish fences the existing latest value and rotates it into
    // the fallback pointer, which is still absent.
    const auto second = MakeDescriptor(2);
    ASSERT_EQ(ErrorCode::OK,
              publisher.Publish(*lease, second, nullptr, fences));
    ASSERT_EQ(5u, backend.last_txn.compares.size());
    EXPECT_EQ(KvCompareKind::kValueEquals, backend.last_txn.compares[3].kind);
    EXPECT_EQ(first, backend.last_txn.compares[3].expected_value);
    EXPECT_EQ(KvCompareKind::kKeyNotExists, backend.last_txn.compares[4].kind);
    ASSERT_EQ(2u, backend.last_txn.puts.size());
    EXPECT_EQ(FallbackKey(), backend.last_txn.puts[0].key);
    EXPECT_EQ(first, backend.last_txn.puts[0].value);
    EXPECT_EQ(LatestKey(), backend.last_txn.puts[1].key);
    EXPECT_EQ(second, backend.last_txn.puts[1].value);
}

TEST(BatchOpLogSnapshotPublisherEdgeTest,
     HonorsCallerFencesForEveryCompareKind) {
    const auto publish =
        [](const std::vector<KvCompare>& fences,
           const std::map<std::string, std::string>& seeds) {
            FakeBackend backend;
            auto lease =
                SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
            (void)backend.Put(MaintenanceKey(), kOwner);
            for (const auto& [key, value] : seeds) {
                (void)backend.Put(key, value);
            }
            BatchOpLogSnapshotPublisher publisher(backend, kCluster);
            const auto result =
                publisher.Publish(*lease, MakeDescriptor(1), nullptr, fences);
            return std::make_pair(result, backend.values.contains(LatestKey()));
        };

    // kValueEquals: matching, changed and missing keys.
    {
        const auto [result, written] = publish(
            {{"/fence/value", KvCompareKind::kValueEquals, "expected"}},
            {{"/fence/value", "expected"}});
        EXPECT_EQ(ErrorCode::OK, result);
        EXPECT_TRUE(written);
    }
    {
        const auto [result, written] = publish(
            {{"/fence/value", KvCompareKind::kValueEquals, "expected"}},
            {{"/fence/value", "changed"}});
        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, result);
        EXPECT_FALSE(written);
    }
    {
        const auto [result, written] = publish(
            {{"/fence/value", KvCompareKind::kValueEquals, "expected"}}, {});
        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, result);
        EXPECT_FALSE(written);
    }
    // kKeyNotExists: absent and present keys.
    {
        const auto [result, written] =
            publish({{"/fence/absent", KvCompareKind::kKeyNotExists}}, {});
        EXPECT_EQ(ErrorCode::OK, result);
        EXPECT_TRUE(written);
    }
    {
        const auto [result, written] =
            publish({{"/fence/absent", KvCompareKind::kKeyNotExists}},
                    {{"/fence/absent", "created"}});
        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, result);
        EXPECT_FALSE(written);
    }

    // kCreateRevisionEquals: the recorded revision, a revision the backend
    // never assigned, and a key that does not exist at all.
    {
        FakeBackend backend;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
        ASSERT_EQ(ErrorCode::OK, backend.Put("/fence/leader", "registered"));
        const std::vector<KvCompare> fences{
            {"/fence/leader", KvCompareKind::kCreateRevisionEquals, {},
             backend.create_revisions.at("/fence/leader")}};
        BatchOpLogSnapshotPublisher publisher(backend, kCluster);
        EXPECT_EQ(ErrorCode::OK,
                  publisher.Publish(*lease, MakeDescriptor(1), nullptr, fences));
        EXPECT_TRUE(backend.values.contains(LatestKey()));
    }
    {
        FakeBackend backend;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
        ASSERT_EQ(ErrorCode::OK, backend.Put("/fence/leader", "registered"));
        const std::vector<KvCompare> fences{
            {"/fence/leader", KvCompareKind::kCreateRevisionEquals, {},
             backend.create_revisions.at("/fence/leader") + 1}};
        BatchOpLogSnapshotPublisher publisher(backend, kCluster);
        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
                  publisher.Publish(*lease, MakeDescriptor(1), nullptr, fences));
        EXPECT_FALSE(backend.values.contains(LatestKey()));
    }
    {
        FakeBackend backend;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
        const std::vector<KvCompare> fences{
            {"/fence/leader", KvCompareKind::kCreateRevisionEquals, {}, 1}};
        BatchOpLogSnapshotPublisher publisher(backend, kCluster);
        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
                  publisher.Publish(*lease, MakeDescriptor(1), nullptr, fences));
        EXPECT_FALSE(backend.values.contains(LatestKey()));
    }
}

TEST(BatchOpLogSnapshotPublisherEdgeTest, RejectsPublishWhenMaintenanceLockIsMissing) {
    FakeBackend backend;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    BatchOpLogSnapshotPublisher publisher(backend, kCluster);

    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              publisher.Publish(*lease, MakeDescriptor(1)));
    EXPECT_EQ(1u, backend.txn_count);
    EXPECT_FALSE(backend.values.contains(LatestKey()));
    EXPECT_FALSE(backend.values.contains(FallbackKey()));
    // Both maintenance compares are emitted even though the key is absent.
    EXPECT_NE(nullptr, FindCompare(backend.last_txn, MaintenanceKey(),
                                  KvCompareKind::kValueEquals));
    EXPECT_NE(nullptr, FindCompare(backend.last_txn, MaintenanceKey(),
                                  KvCompareKind::kCreateRevisionEquals));
}

TEST(BatchOpLogSnapshotPublisherEdgeTest,
     MatchesMaintenanceCreateRevisionInBothDirections) {
    struct RevisionCase {
        EtcdRevisionId lease_revision;
        EtcdRevisionId stored_revision;
        ErrorCode expected;
    };
    const std::vector<RevisionCase> cases{
        {5, 5, ErrorCode::OK},
        {5, 4, ErrorCode::ETCD_TRANSACTION_FAIL},
        {5, 6, ErrorCode::ETCD_TRANSACTION_FAIL},
    };
    for (const auto& test_case : cases) {
        SCOPED_TRACE(test_case.lease_revision);
        SCOPED_TRACE(test_case.stored_revision);
        FakeBackend backend;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(
            kCluster, kOwner, test_case.lease_revision);
        ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
        backend.create_revisions[MaintenanceKey()] = test_case.stored_revision;
        BatchOpLogSnapshotPublisher publisher(backend, kCluster);

        EXPECT_EQ(test_case.expected,
                  publisher.Publish(*lease, MakeDescriptor(1)));
        EXPECT_EQ(test_case.expected == ErrorCode::OK,
                  backend.values.contains(LatestKey()));
    }
}

TEST(BatchOpLogSnapshotPublisherEdgeTest,
     CreatesFallbackWhenLatestExistsWithoutFallback) {
    FakeBackend backend;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
    const auto latest = MakeDescriptor(1);
    ASSERT_EQ(ErrorCode::OK, backend.Put(LatestKey(), latest));
    BatchOpLogSnapshotPublisher publisher(backend, kCluster);

    const auto candidate = MakeDescriptor(2);
    std::optional<std::string> expected;
    ASSERT_EQ(ErrorCode::OK,
              publisher.Publish(*lease, candidate, &expected));
    EXPECT_EQ(latest, backend.values.at(FallbackKey()));
    EXPECT_EQ(candidate, backend.values.at(LatestKey()));
    ASSERT_TRUE(expected.has_value());
    EXPECT_EQ(latest, *expected);
    // The rotation asserted the fallback key was still absent.
    EXPECT_NE(nullptr, FindCompare(backend.last_txn, FallbackKey(),
                                  KvCompareKind::kKeyNotExists));
    ASSERT_EQ(2u, backend.last_txn.puts.size());
}

TEST(BatchOpLogSnapshotPublisherEdgeTest, AbortsWhenLeaseIsLostDuringPointerReads) {
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    FakeBackend backend;
    ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
    // The keepalive stops while the pointers are being read; the re-check
    // right before the transaction must stop the publish.
    backend.lease_to_release = lease.get();
    backend.release_key = FallbackKey();
    BatchOpLogSnapshotPublisher publisher(backend, kCluster);

    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              publisher.Publish(*lease, MakeDescriptor(1)));
    EXPECT_FALSE(lease->IsHeld());
    EXPECT_EQ(2u, backend.get_count);
    EXPECT_EQ(0u, backend.txn_count);
    EXPECT_FALSE(backend.values.contains(LatestKey()));
    EXPECT_FALSE(backend.values.contains(FallbackKey()));
}

TEST(BatchOpLogSnapshotPublisherEdgeTest, FencesCorruptLatestValueAgainstRacers) {
    FakeBackend backend;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
    ASSERT_EQ(ErrorCode::OK, backend.Put(LatestKey(), "not-json"));
    BatchOpLogSnapshotPublisher publisher(backend, kCluster);
    backend.mutate_key = LatestKey();
    backend.mutate_value = "still-not-json";

    // The unusable latest is fenced on the raw value that was read.
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              publisher.Publish(*lease, MakeDescriptor(1)));
    EXPECT_EQ(1u, backend.txn_count);
    EXPECT_EQ("still-not-json", backend.values.at(LatestKey()));
    EXPECT_FALSE(backend.values.contains(FallbackKey()));
}

TEST(BatchOpLogSnapshotPublisherEdgeTest,
     RejectsRacerThatCreatesLatestBeforeFirstPublish) {
    FakeBackend backend;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
    BatchOpLogSnapshotPublisher publisher(backend, kCluster);
    const auto racer = MakeDescriptor(9);
    backend.mutate_key = LatestKey();
    backend.mutate_value = racer;

    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              publisher.Publish(*lease, MakeDescriptor(1)));
    EXPECT_EQ(1u, backend.txn_count);
    EXPECT_EQ(racer, backend.values.at(LatestKey()));
    EXPECT_FALSE(backend.values.contains(FallbackKey()));
}

// ---------------------------------------------------------------------------
// Expected-fallback output
// ---------------------------------------------------------------------------

TEST(BatchOpLogSnapshotPublisherEdgeTest,
     PublishesWhenLatestIsCorruptAndFallbackIsAbsent) {
    FakeBackend backend;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
    ASSERT_EQ(ErrorCode::OK, backend.Put(LatestKey(), "not-json"));
    BatchOpLogSnapshotPublisher publisher(backend, kCluster);

    std::optional<std::string> expected{std::string("sentinel")};
    const auto candidate = MakeDescriptor(1);
    ASSERT_EQ(ErrorCode::OK,
              publisher.Publish(*lease, candidate, &expected));
    EXPECT_EQ(candidate, backend.values.at(LatestKey()));
    EXPECT_FALSE(backend.values.contains(FallbackKey()));
    // Neither pointer could be rotated, so nothing is reported as fallback.
    EXPECT_FALSE(expected.has_value());
    const auto* latest_compare =
        FindCompare(backend.last_txn, LatestKey(), KvCompareKind::kValueEquals);
    ASSERT_NE(nullptr, latest_compare);
    EXPECT_EQ("not-json", latest_compare->expected_value);
}

TEST(BatchOpLogSnapshotPublisherEdgeTest,
     ReportsFallbackPointerWhenLatestCannotBeUsed) {
    // Missing latest: the fallback pointer is reported verbatim.
    {
        FakeBackend backend;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
        const auto fallback = MakeDescriptor(5);
        ASSERT_EQ(ErrorCode::OK, backend.Put(FallbackKey(), fallback));
        BatchOpLogSnapshotPublisher publisher(backend, kCluster);
        std::optional<std::string> expected;

        const auto candidate = MakeDescriptor(6);
        ASSERT_EQ(ErrorCode::OK,
                  publisher.Publish(*lease, candidate, &expected));
        ASSERT_TRUE(expected.has_value());
        EXPECT_EQ(fallback, *expected);
        EXPECT_EQ(candidate, backend.values.at(LatestKey()));
        EXPECT_EQ(fallback, backend.values.at(FallbackKey()));
    }
    // Corrupt latest: the same fallback pointer is reported.
    {
        FakeBackend backend;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
        const auto fallback = MakeDescriptor(5);
        ASSERT_EQ(ErrorCode::OK, backend.Put(FallbackKey(), fallback));
        ASSERT_EQ(ErrorCode::OK, backend.Put(LatestKey(), "not-json"));
        BatchOpLogSnapshotPublisher publisher(backend, kCluster);
        std::optional<std::string> expected;

        const auto candidate = MakeDescriptor(6);
        ASSERT_EQ(ErrorCode::OK,
                  publisher.Publish(*lease, candidate, &expected));
        ASSERT_TRUE(expected.has_value());
        EXPECT_EQ(fallback, *expected);
        EXPECT_EQ(candidate, backend.values.at(LatestKey()));
        EXPECT_EQ(fallback, backend.values.at(FallbackKey()));
    }
}

TEST(BatchOpLogSnapshotPublisherEdgeTest,
     KeepsExpectedFallbackUntouchedWhenTransactionFails) {
    for (const auto error :
         {ErrorCode::ETCD_TRANSACTION_FAIL, ErrorCode::ETCD_OPERATION_ERROR}) {
        SCOPED_TRACE(static_cast<int>(error));
        FakeBackend backend;
        backend.next_txn_error = error;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
        BatchOpLogSnapshotPublisher publisher(backend, kCluster);
        std::optional<std::string> expected{std::string("sentinel")};

        EXPECT_EQ(error,
                  publisher.Publish(*lease, MakeDescriptor(1), &expected));
        ASSERT_TRUE(expected.has_value());
        EXPECT_EQ("sentinel", *expected);
        EXPECT_EQ(1u, backend.txn_count);
        EXPECT_FALSE(backend.values.contains(LatestKey()));
        EXPECT_FALSE(backend.values.contains(FallbackKey()));
    }

    // A failed rotation leaves the previous latest in place, creates no
    // fallback pointer, and writes no expected fallback.
    {
        FakeBackend backend;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        ASSERT_EQ(ErrorCode::OK, backend.Put(MaintenanceKey(), kOwner));
        BatchOpLogSnapshotPublisher publisher(backend, kCluster);
        const auto first = MakeDescriptor(1);
        ASSERT_EQ(ErrorCode::OK, publisher.Publish(*lease, first));

        backend.next_txn_error = ErrorCode::ETCD_OPERATION_ERROR;
        std::optional<std::string> expected;
        EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
                  publisher.Publish(*lease, MakeDescriptor(2), &expected));
        EXPECT_FALSE(expected.has_value());
        EXPECT_EQ(first, backend.values.at(LatestKey()));
        EXPECT_FALSE(backend.values.contains(FallbackKey()));
    }
}

}  // namespace
}  // namespace mooncake::test
