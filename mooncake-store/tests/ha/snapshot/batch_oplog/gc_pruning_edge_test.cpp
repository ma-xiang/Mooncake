// Edge-case unit tests for BatchOpLogSnapshotGc
// (ha/snapshot/batch_oplog/batch_oplog_snapshot_gc.{h,cpp}) and
// BatchOpLogPruningCoordinator
// (ha/snapshot/batch_oplog/batch_oplog_pruning_coordinator.{h,cpp}).
//
// GC: the pointer-state matrix (missing latest, missing / unexpected / changed
// fallback, undecodable pointers, backend read failures), the manifest and
// artifact verification failures of every manifest section, the readback path
// taken when the store reports no checksum, an empty listing, listing and
// prefix-delete failures, source-scoped namespaces, and the cancellation /
// lease-loss fences before the listing and before every destructive delete.
//
// Pruning: the parameter guards, pointer and floor read failures, the
// candidate-floor arithmetic (zero, capped by max_floor, equal to and behind
// the stored floor), cancellation and lease loss inside snapshot validation
// and between validation and the floor transaction, manifest identity and
// artifact-key mismatches for every section, v4 manifests, the caller fences
// appended to the floor transaction, and the post-transaction delete switch.
//
// No etcd, network, Transfer Engine or master process is needed: the backend
// and the object store are in-memory fakes and the lease comes from
// SnapshotMaintenanceLease::MakeForTesting.

#include "ha_metric_manager.h"
#include "ha/snapshot/batch_oplog/batch_oplog_pruning_coordinator.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_gc.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "crc32c.h"
#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_types.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha/snapshot/snapshot_maintenance_lease.h"

namespace mooncake::test {
namespace {

constexpr char kCluster[] = "cluster";
constexpr char kOwner[] = "101";
constexpr char kRoot[] = "snapshots";

std::string LatestKey(std::string_view source_id = {}) {
    return ha::BuildBatchOpLogSnapshotLatestKey(kCluster, source_id);
}

std::string FallbackKey(std::string_view source_id = {}) {
    return ha::BuildBatchOpLogSnapshotFallbackKey(kCluster, source_id);
}

std::string FloorKey() {
    return ha::BuildBatchOpLogSnapshotCompactionFloorKey(kCluster);
}

std::string LockKey() {
    return ha::BuildBatchOpLogSnapshotMaintenanceKey(kCluster);
}

// In-memory backend with the knobs the GC and pruning paths need: per-key read
// failures, transaction support and transaction failures, a hook after the
// transaction, and the last transaction for inspection.
class FakeBackend final : public HaKvBackend {
   public:
    ErrorCode DeleteRange(std::string_view begin_key,
                          std::string_view end_key) override {
        ++delete_count;
        deleted_ranges.emplace_back(std::string(begin_key),
                                    std::string(end_key));
        return delete_error;
    }

    ErrorCode Get(std::string_view key, std::string& value) override {
        ++get_count;
        const std::string owned_key(key);
        get_keys.push_back(owned_key);
        const auto failure = get_errors.find(owned_key);
        if (failure != get_errors.end()) return failure->second;
        const auto it = values.find(owned_key);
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
        if (next_txn_error != ErrorCode::OK) {
            const auto error = next_txn_error;
            next_txn_error = ErrorCode::OK;
            return error;
        }
        for (const auto& compare : txn.compares) {
            const auto it = values.find(compare.key);
            if (compare.kind == KvCompareKind::kKeyNotExists) {
                if (it != values.end()) return ErrorCode::ETCD_TRANSACTION_FAIL;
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
        if (after_txn) after_txn();
        return ErrorCode::OK;
    }

    std::map<std::string, std::string> values;
    std::map<std::string, ErrorCode> get_errors;
    std::map<std::string, EtcdRevisionId> create_revisions;
    std::vector<std::pair<std::string, std::string>> deleted_ranges;
    std::vector<std::string> get_keys;
    std::function<void()> after_txn;
    ErrorCode delete_error{ErrorCode::OK};
    ErrorCode next_txn_error{ErrorCode::OK};
    EtcdRevisionId next_create_revision{1};
    size_t get_count{0};
    size_t delete_count{0};
    size_t txn_count{0};
    bool supports_txn{true};
    KvTxn last_txn;
};

// In-memory object store with the knobs the verification paths need: optional
// backend checksums, a corrupted checksum, an unusable inspection, a failing or
// padded readback, listing failures, an empty listing, keys the listing
// reports outside the requested prefix, a failing prefix delete, and hooks
// fired on every inspection and delete.
class RecordingObjectStore final : public SnapshotObjectStore {
   public:
    tl::expected<void, std::string> UploadBuffer(
        const std::string& key, const std::vector<uint8_t>& bytes) override {
        objects[key] = bytes;
        return {};
    }

    tl::expected<void, std::string> DownloadBuffer(
        const std::string& key, std::vector<uint8_t>& bytes) override {
        ++buffer_downloads;
        downloaded_keys.push_back(key);
        if (key == failed_download_key) {
            return tl::make_unexpected("download failed");
        }
        const auto it = objects.find(key);
        if (it == objects.end()) return tl::make_unexpected("missing");
        bytes = it->second;
        if (key == padded_download_key) bytes.push_back('x');
        return {};
    }

    tl::expected<void, std::string> UploadString(
        const std::string& key, const std::string& value) override {
        return UploadBuffer(key, {value.begin(), value.end()});
    }

    tl::expected<void, std::string> DownloadString(
        const std::string& key, std::string& value) override {
        const auto it = objects.find(key);
        if (it == objects.end()) return tl::make_unexpected("missing");
        value.assign(it->second.begin(), it->second.end());
        return {};
    }

    tl::expected<void, std::string> DeleteObjectsWithPrefix(
        const std::string& prefix) override {
        deleted.push_back(prefix);
        if (on_delete) on_delete(prefix);
        if (delete_error) return tl::make_unexpected("delete failed");
        return {};
    }

    tl::expected<void, std::string> ListObjectsWithPrefix(
        const std::string& prefix, std::vector<std::string>& keys) override {
        ++list_count;
        if (list_error) return tl::make_unexpected("list failed");
        if (suppress_listing) return {};
        for (const auto& [key, _] : objects) {
            if (key.starts_with(prefix)) keys.push_back(key);
        }
        for (const auto& key : extra_listed_keys) keys.push_back(key);
        return {};
    }

    tl::expected<SnapshotObjectInspection, std::string> InspectObject(
        const std::string& key) override {
        ++inspect_count;
        inspected_keys.push_back(key);
        if (on_inspect) on_inspect(key);
        const auto it = objects.find(key);
        if (it == objects.end()) return tl::make_unexpected("missing");
        if (inspection_error) return tl::make_unexpected("unknown metadata");
        return SnapshotObjectInspection{
            .stored_size = it->second.size(),
            .crc32c = checksums ? std::optional<uint32_t>(Crc32cValue(
                                      it->second.data(), it->second.size()) ^
                                  (bad_checksum ? 1u : 0u))
                                : std::nullopt};
    }

    std::string GetConnectionInfo() const override { return "test"; }

    std::function<void(const std::string&)> on_inspect;
    std::function<void(const std::string&)> on_delete;
    std::vector<std::string> inspected_keys;
    std::vector<std::string> downloaded_keys;
    std::vector<std::string> deleted;
    std::vector<std::string> extra_listed_keys;
    std::map<std::string, std::vector<uint8_t>> objects;
    std::string failed_download_key;
    std::string padded_download_key;
    size_t buffer_downloads{0};
    size_t inspect_count{0};
    size_t list_count{0};
    bool checksums{true};
    bool bad_checksum{false};
    bool inspection_error{false};
    bool list_error{false};
    bool suppress_listing{false};
    bool delete_error{false};
};

std::vector<uint8_t> Bytes(std::string_view text) {
    return {text.begin(), text.end()};
}

// Shape of one snapshot attempt. The schema version and format follow from the
// sections that are present, because the manifest decoder only accepts the
// four known (version, format) pairs.
struct SnapshotSpec {
    uint64_t batch_id{10};
    int64_t lease_id{101};
    std::string root{kRoot};
    uint64_t chunk_count{1};
    bool weights{false};
    bool objects{false};
    bool vsegments{false};
};

SnapshotSpec Spec(uint64_t batch_id) {
    SnapshotSpec spec;
    spec.batch_id = batch_id;
    return spec;
}

SnapshotSpec WeightSpec(uint64_t batch_id) {
    SnapshotSpec spec = Spec(batch_id);
    spec.weights = true;
    return spec;
}

SnapshotSpec ObjectSpec(uint64_t batch_id) {
    SnapshotSpec spec = WeightSpec(batch_id);
    spec.objects = true;
    return spec;
}

SnapshotSpec VSegmentSpec(uint64_t batch_id) {
    SnapshotSpec spec = Spec(batch_id);
    spec.vsegments = true;
    return spec;
}

struct BuiltSnapshot {
    std::string root;
    ha::BatchOpLogSnapshotDescriptor descriptor;
    ha::BatchOpLogSnapshotManifest manifest;
    std::string manifest_json;
    std::string pointer;
};

BuiltSnapshot BuildSnapshot(const SnapshotSpec& spec) {
    BuiltSnapshot built;
    built.root = spec.root;
    auto& manifest = built.manifest;
    manifest.snapshot_id =
        ha::BuildBatchOpLogSnapshotId(spec.batch_id, spec.lease_id);
    manifest.last_included_batch_id = spec.batch_id;
    manifest.last_included_seq = spec.batch_id == 0 ? 0 : spec.batch_id * 10;
    manifest.producer_view_version = 7;
    manifest.segments = {ha::BuildBatchOpLogSnapshotSegmentsKey(
                             spec.root, manifest.snapshot_id),
                         1, Crc32cValue("s", 1)};
    for (uint64_t index = 0; index < spec.chunk_count; ++index) {
        manifest.object_chunks.push_back(
            {index,
             ha::BuildBatchOpLogSnapshotObjectChunkKey(spec.root,
                                                      manifest.snapshot_id,
                                                      index),
             1, 1, Crc32cValue("c", 1)});
    }
    const bool with_weights = spec.weights || spec.objects;
    if (spec.vsegments) {
        manifest.schema_version = ha::kBatchOpLogVSegmentSnapshotSchemaVersion;
        manifest.snapshot_format = ha::kBatchOpLogVSegmentSnapshotFormat;
    } else if (spec.objects) {
        manifest.schema_version = ha::kBatchOpLogObjectSnapshotSchemaVersion;
        manifest.snapshot_format = ha::kBatchOpLogObjectSnapshotFormat;
    } else if (with_weights) {
        manifest.schema_version = ha::kBatchOpLogWeightSnapshotSchemaVersion;
        manifest.snapshot_format = ha::kBatchOpLogWeightSnapshotFormat;
    }
    if (with_weights) {
        manifest.weight_metadata = ha::BatchOpLogSnapshotObjectDescriptor{
            ha::BuildBatchOpLogSnapshotWeightMetadataKey(spec.root,
                                                        manifest.snapshot_id),
            1, Crc32cValue("w", 1)};
    }
    if (spec.objects) {
        manifest.object_storage = ha::BatchOpLogSnapshotObjectDescriptor{
            ha::BuildBatchOpLogSnapshotObjectStorageKey(spec.root,
                                                       manifest.snapshot_id),
            1, Crc32cValue("a", 1)};
    }
    if (spec.vsegments) {
        manifest.vsegment_partitions = ha::BatchOpLogSnapshotObjectDescriptor{
            ha::BuildBatchOpLogSnapshotVSegmentPartitionsKey(
                spec.root, manifest.snapshot_id),
            1, Crc32cValue("v", 1)};
    }
    built.manifest_json = ha::EncodeBatchOpLogSnapshotManifest(manifest);

    auto& descriptor = built.descriptor;
    descriptor.schema_version = manifest.schema_version;
    descriptor.snapshot_format = manifest.snapshot_format;
    descriptor.snapshot_id = manifest.snapshot_id;
    descriptor.last_included_batch_id = manifest.last_included_batch_id;
    descriptor.last_included_seq = manifest.last_included_seq;
    descriptor.producer_view_version = manifest.producer_view_version;
    descriptor.manifest_key =
        ha::BuildBatchOpLogSnapshotManifestKey(spec.root, manifest.snapshot_id);
    descriptor.manifest_size = built.manifest_json.size();
    descriptor.manifest_crc32c =
        Crc32cValue(built.manifest_json.data(), built.manifest_json.size());
    descriptor.created_at_ms = 1;
    built.pointer = ha::EncodeBatchOpLogSnapshotDescriptor(descriptor);
    return built;
}

// Writes every artifact the snapshot references, including the raw descriptor
// bytes pruning reads back.
void StoreSnapshot(RecordingObjectStore& store, const BuiltSnapshot& built) {
    const auto& manifest = built.manifest;
    store.objects[built.descriptor.manifest_key] = Bytes(built.manifest_json);
    store.objects[manifest.segments.key] = Bytes("s");
    for (const auto& chunk : manifest.object_chunks) {
        store.objects[chunk.key] = Bytes("c");
    }
    if (manifest.weight_metadata) {
        store.objects[manifest.weight_metadata->key] = Bytes("w");
    }
    if (manifest.object_storage) {
        store.objects[manifest.object_storage->key] = Bytes("a");
    }
    if (manifest.vsegment_partitions) {
        store.objects[manifest.vsegment_partitions->key] = Bytes("v");
    }
    store.objects[ha::BuildBatchOpLogSnapshotDescriptorKey(
        built.root, built.descriptor.snapshot_id)] = Bytes(built.pointer);
}

BuiltSnapshot PublishSnapshot(FakeBackend& backend, RecordingObjectStore& store,
                              const std::string& pointer_key,
                              const SnapshotSpec& spec) {
    auto built = BuildSnapshot(spec);
    StoreSnapshot(store, built);
    backend.values[pointer_key] = built.pointer;
    return built;
}

// Re-encodes the manifest after `mutate` and republishes a pointer whose
// manifest size and CRC still match, so validation reaches the manifest
// identity comparison instead of the size and CRC guards.
std::string RewriteManifest(
    FakeBackend& backend, RecordingObjectStore& store,
    const std::string& pointer_key, BuiltSnapshot& built,
    const std::function<void(ha::BatchOpLogSnapshotManifest&)>& mutate) {
    mutate(built.manifest);
    built.manifest_json = ha::EncodeBatchOpLogSnapshotManifest(built.manifest);
    built.descriptor.manifest_size = built.manifest_json.size();
    built.descriptor.manifest_crc32c =
        Crc32cValue(built.manifest_json.data(), built.manifest_json.size());
    built.pointer = ha::EncodeBatchOpLogSnapshotDescriptor(built.descriptor);
    store.objects[built.descriptor.manifest_key] = Bytes(built.manifest_json);
    store.objects[ha::BuildBatchOpLogSnapshotDescriptorKey(
        built.root, built.descriptor.snapshot_id)] = Bytes(built.pointer);
    backend.values[pointer_key] = built.pointer;
    return built.pointer;
}

// Re-encodes the descriptor after `mutate` and republishes it as both the
// pointer and the raw descriptor object.
std::string RewriteDescriptor(
    FakeBackend& backend, RecordingObjectStore& store,
    const std::string& pointer_key, BuiltSnapshot& built,
    const std::function<void(ha::BatchOpLogSnapshotDescriptor&)>& mutate) {
    mutate(built.descriptor);
    built.pointer = ha::EncodeBatchOpLogSnapshotDescriptor(built.descriptor);
    store.objects[ha::BuildBatchOpLogSnapshotDescriptorKey(
        built.root, built.descriptor.snapshot_id)] = Bytes(built.pointer);
    backend.values[pointer_key] = built.pointer;
    return built.pointer;
}

// Publishes arbitrary manifest bytes with a matching size and CRC, so the
// manifest decoder is what rejects them.
std::string PublishManifestBytes(FakeBackend& backend,
                                 RecordingObjectStore& store,
                                 const std::string& pointer_key,
                                 BuiltSnapshot& built,
                                 const std::string& manifest_bytes) {
    built.manifest_json = manifest_bytes;
    built.descriptor.manifest_size = manifest_bytes.size();
    built.descriptor.manifest_crc32c =
        Crc32cValue(manifest_bytes.data(), manifest_bytes.size());
    built.pointer = ha::EncodeBatchOpLogSnapshotDescriptor(built.descriptor);
    store.objects[built.descriptor.manifest_key] = Bytes(manifest_bytes);
    store.objects[ha::BuildBatchOpLogSnapshotDescriptorKey(
        built.root, built.descriptor.snapshot_id)] = Bytes(built.pointer);
    backend.values[pointer_key] = built.pointer;
    return built.pointer;
}

// Every artifact the manifest references, in verification order.
std::vector<std::string> ArtifactKeys(const BuiltSnapshot& built) {
    std::vector<std::string> keys{built.manifest.segments.key};
    for (const auto& chunk : built.manifest.object_chunks) {
        keys.push_back(chunk.key);
    }
    if (built.manifest.weight_metadata) {
        keys.push_back(built.manifest.weight_metadata->key);
    }
    if (built.manifest.object_storage) {
        keys.push_back(built.manifest.object_storage->key);
    }
    if (built.manifest.vsegment_partitions) {
        keys.push_back(built.manifest.vsegment_partitions->key);
    }
    return keys;
}

HAMetricManager::SnapshotOperationStats GcStats() {
    return HAMetricManager::instance().get_snapshot_operation(
        HAMetricManager::SnapshotOperation::Gc);
}

HAMetricManager::SnapshotOperationStats PruneStats() {
    return HAMetricManager::instance().get_snapshot_operation(
        HAMetricManager::SnapshotOperation::Prune);
}

// A GC run over a fresh backend/store pair: `latest` is always published and
// `fallback` only when a fallback spec is supplied.
struct GcHarness {
    explicit GcHarness(const SnapshotSpec& latest_spec = SnapshotSpec{},
                       const std::optional<SnapshotSpec>& fallback_spec = {}) {
        latest = PublishSnapshot(backend, store, LatestKey(), latest_spec);
        if (fallback_spec.has_value()) {
            fallback =
                PublishSnapshot(backend, store, FallbackKey(), *fallback_spec);
        }
    }

    std::optional<std::string> ExpectedFallback() const {
        if (!fallback.has_value()) return std::nullopt;
        return fallback->pointer;
    }

    FakeBackend backend;
    RecordingObjectStore store;
    std::unique_ptr<SnapshotMaintenanceLease> lease =
        SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    BuiltSnapshot latest;
    std::optional<BuiltSnapshot> fallback;
};

// ---------------------------------------------------------------------------
// BatchOpLogSnapshotGc: pointer state
// ---------------------------------------------------------------------------

TEST(BatchOpLogSnapshotGcEdgeTest, MissingLatestPointerStopsBeforeListing) {
    HAMetricManager::instance().reset_snapshot_runtime(true);
    FakeBackend backend;
    RecordingObjectStore store;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    const auto before = GcStats();
    BatchOpLogSnapshotGc gc(backend, store, kCluster, kRoot);

    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              gc.Run(*lease, "published", std::nullopt));
    EXPECT_EQ(0u, store.list_count);
    EXPECT_TRUE(store.deleted.empty());
    EXPECT_EQ(before.total + 1, GcStats().total);
    EXPECT_EQ(before.errors + 1, GcStats().errors);
}

TEST(BatchOpLogSnapshotGcEdgeTest, MissingFallbackStopsOnlyWhenOneIsExpected) {
    GcHarness harness(Spec(20));
    BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

    // Without an expected fallback the single published snapshot is the whole
    // protected set and the run succeeds.
    EXPECT_EQ(ErrorCode::OK,
              gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
    EXPECT_TRUE(harness.store.deleted.empty());
    EXPECT_EQ(1u, harness.store.list_count);

    // The same state is fatal once the publisher expects a fallback pointer.
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              gc.Run(*harness.lease, harness.latest.pointer,
                     std::optional<std::string>("expected")));
    EXPECT_TRUE(harness.store.deleted.empty());
    EXPECT_EQ(1u, harness.store.list_count);
}

TEST(BatchOpLogSnapshotGcEdgeTest, UnexpectedOrChangedFallbackPointerStops) {
    GcHarness harness(Spec(20), Spec(10));
    BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

    // A fallback pointer exists although the publication expected none.
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
    // A fallback pointer exists but is not the expected one.
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              gc.Run(*harness.lease, harness.latest.pointer,
                     std::optional<std::string>(harness.fallback->pointer +
                                                " ")));
    EXPECT_TRUE(harness.store.deleted.empty());
    EXPECT_EQ(0u, harness.store.list_count);
}

TEST(BatchOpLogSnapshotGcEdgeTest, ProtectsBothPointersAndSkipsNonAttemptKeys) {
    HAMetricManager::instance().reset_snapshot_runtime(true);
    GcHarness harness(Spec(20), Spec(10));
    const auto stale_prefix =
        ha::BuildBatchOpLogSnapshotArtifactPrefix(kRoot, "5-101");
    harness.store.objects[stale_prefix + "marker"] = Bytes("stale");
    // A key directly under the namespace prefix is not an attempt prefix.
    harness.store.objects[std::string(kRoot) + "/batch-oplog/marker"] =
        Bytes("flat");
    // A key the listing reports although it is outside the namespace prefix.
    harness.store.extra_listed_keys.push_back("elsewhere/7-101/manifest.json");
    BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);
    const auto before = GcStats();

    EXPECT_EQ(ErrorCode::OK, gc.Run(*harness.lease, harness.latest.pointer,
                                    harness.ExpectedFallback()));
    ASSERT_EQ(1u, harness.store.deleted.size());
    EXPECT_EQ(stale_prefix, harness.store.deleted.front());
    const auto runtime = HAMetricManager::instance().get_snapshot_runtime();
    EXPECT_EQ(1u, runtime.gc_orphan_prefixes);
    EXPECT_EQ(1u, runtime.gc_deleted_prefixes);
    EXPECT_EQ(before.total + 1, GcStats().total);
    EXPECT_EQ(before.errors, GcStats().errors);

    // An empty cancellation hook behaves like the three-argument overload.
    EXPECT_EQ(ErrorCode::OK, gc.Run(*harness.lease, harness.latest.pointer,
                                    harness.ExpectedFallback(), {}));
    EXPECT_EQ(2u, harness.store.deleted.size());
}

TEST(BatchOpLogSnapshotGcEdgeTest, PropagatesBackendReadFailures) {
    for (const auto& key : {LatestKey(), FallbackKey()}) {
        SCOPED_TRACE(key);
        GcHarness harness(Spec(20), Spec(10));
        harness.backend.get_errors[key] = ErrorCode::ETCD_OPERATION_ERROR;
        BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

        EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
                  gc.Run(*harness.lease, harness.latest.pointer,
                         harness.ExpectedFallback()));
        EXPECT_TRUE(harness.store.deleted.empty());
        EXPECT_EQ(0u, harness.store.list_count);
    }
}

TEST(BatchOpLogSnapshotGcEdgeTest, RejectsUndecodablePointers) {
    // A latest pointer that matches `published` but does not decode.
    {
        GcHarness harness(Spec(20));
        harness.backend.values[LatestKey()] = "not-json";
        BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

        EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
                  gc.Run(*harness.lease, "not-json", std::nullopt));
        EXPECT_EQ(0u, harness.store.inspect_count);
        EXPECT_TRUE(harness.store.deleted.empty());
    }
    // An expected fallback pointer that does not decode.
    {
        GcHarness harness(Spec(20), Spec(10));
        harness.backend.values[FallbackKey()] = "not-json";
        BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

        EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
                  gc.Run(*harness.lease, harness.latest.pointer,
                         std::optional<std::string>("not-json")));
        EXPECT_TRUE(harness.store.deleted.empty());
        EXPECT_EQ(0u, harness.store.list_count);
    }
}

// ---------------------------------------------------------------------------
// BatchOpLogSnapshotGc: manifest and artifact verification
// ---------------------------------------------------------------------------

TEST(BatchOpLogSnapshotGcEdgeTest, RejectsSnapshotRootThatBuildsNoPrefix) {
    GcHarness harness(Spec(20));
    ASSERT_TRUE(ha::BuildBatchOpLogSnapshotArtifactPrefix("", "20-101").empty());
    BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, "");

    EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
              gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
    EXPECT_EQ(0u, harness.store.inspect_count);
    EXPECT_EQ(0u, harness.store.list_count);
    EXPECT_TRUE(harness.store.deleted.empty());
}

TEST(BatchOpLogSnapshotGcEdgeTest, RejectsManifestKeyOutsideTheSnapshotRoot) {
    GcHarness harness(Spec(20));
    RewriteDescriptor(harness.backend, harness.store, LatestKey(),
                      harness.latest,
                      [](ha::BatchOpLogSnapshotDescriptor& descriptor) {
                          descriptor.manifest_key = "elsewhere/manifest.json";
                      });
    BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

    EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
              gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
    EXPECT_EQ(0u, harness.store.inspect_count);
    EXPECT_TRUE(harness.store.deleted.empty());
}

TEST(BatchOpLogSnapshotGcEdgeTest, RejectsUnreadableOrCorruptManifest) {
    struct Case {
        const char* name;
        std::function<void(GcHarness&)> apply;
    };
    const std::vector<Case> cases{
        {"missing manifest",
         [](GcHarness& harness) {
             harness.store.objects.erase(
                 harness.latest.descriptor.manifest_key);
         }},
        {"manifest size mismatch",
         [](GcHarness& harness) {
             harness.store.objects[harness.latest.descriptor.manifest_key]
                 .push_back('x');
         }},
        {"manifest checksum mismatch",
         [](GcHarness& harness) {
             harness.store.objects[harness.latest.descriptor.manifest_key][0] ^=
                 1;
         }},
        {"undecodable manifest",
         [](GcHarness& harness) {
             PublishManifestBytes(harness.backend, harness.store, LatestKey(),
                                  harness.latest,
                                  R"({"schema_version":1})");
         }},
    };

    for (const auto& test_case : cases) {
        SCOPED_TRACE(test_case.name);
        GcHarness harness(Spec(20));
        test_case.apply(harness);
        BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

        EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
                  gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
        EXPECT_TRUE(harness.store.deleted.empty());
        EXPECT_EQ(0u, harness.store.list_count);
    }
}

TEST(BatchOpLogSnapshotGcEdgeTest, RejectsManifestIdentityMismatch) {
    struct Case {
        const char* name;
        SnapshotSpec spec;
        std::function<void(GcHarness&)> apply;
    };
    const std::vector<Case> cases{
        {"schema version",
         WeightSpec(20),
         [](GcHarness& harness) {
             RewriteDescriptor(
                 harness.backend, harness.store, LatestKey(), harness.latest,
                 [](ha::BatchOpLogSnapshotDescriptor& descriptor) {
                     descriptor.schema_version =
                         ha::kBatchOpLogSnapshotSchemaVersion;
                     descriptor.snapshot_format =
                         ha::kBatchOpLogSnapshotFormat;
                 });
         }},
        {"snapshot id",
         Spec(20),
         [](GcHarness& harness) {
             RewriteManifest(
                 harness.backend, harness.store, LatestKey(), harness.latest,
                 [](ha::BatchOpLogSnapshotManifest& manifest) {
                     manifest.snapshot_id = "99-101";
                     manifest.last_included_batch_id = 99;
                     manifest.last_included_seq = 990;
                 });
         }},
        {"segments key",
         Spec(20),
         [](GcHarness& harness) {
             RewriteManifest(
                 harness.backend, harness.store, LatestKey(), harness.latest,
                 [](ha::BatchOpLogSnapshotManifest& manifest) {
                     manifest.segments.key =
                         ha::BuildBatchOpLogSnapshotSegmentsKey(
                             "other", manifest.snapshot_id);
                 });
         }},
    };

    for (const auto& test_case : cases) {
        SCOPED_TRACE(test_case.name);
        GcHarness harness(test_case.spec);
        test_case.apply(harness);
        BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

        EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
                  gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
        EXPECT_TRUE(harness.store.deleted.empty());
        EXPECT_EQ(0u, harness.store.list_count);
    }
}

TEST(BatchOpLogSnapshotGcEdgeTest, RejectsArtifactKeyMismatchInEverySection) {
    struct Case {
        const char* name;
        SnapshotSpec spec;
        std::function<void(GcHarness&)> apply;
    };
    const std::vector<Case> cases{
        {"object chunk",
         Spec(20),
         [](GcHarness& harness) {
             RewriteManifest(
                 harness.backend, harness.store, LatestKey(), harness.latest,
                 [](ha::BatchOpLogSnapshotManifest& manifest) {
                     manifest.object_chunks[0].key =
                         ha::BuildBatchOpLogSnapshotObjectChunkKey(
                             "other", manifest.snapshot_id, 0);
                 });
         }},
        {"weight metadata",
         WeightSpec(20),
         [](GcHarness& harness) {
             RewriteManifest(
                 harness.backend, harness.store, LatestKey(), harness.latest,
                 [](ha::BatchOpLogSnapshotManifest& manifest) {
                     manifest.weight_metadata->key =
                         ha::BuildBatchOpLogSnapshotWeightMetadataKey(
                             "other", manifest.snapshot_id);
                 });
         }},
        {"object storage",
         ObjectSpec(20),
         [](GcHarness& harness) {
             RewriteManifest(
                 harness.backend, harness.store, LatestKey(), harness.latest,
                 [](ha::BatchOpLogSnapshotManifest& manifest) {
                     manifest.object_storage->key =
                         ha::BuildBatchOpLogSnapshotObjectStorageKey(
                             "other", manifest.snapshot_id);
                 });
         }},
        {"vsegment partitions",
         VSegmentSpec(20),
         [](GcHarness& harness) {
             RewriteManifest(
                 harness.backend, harness.store, LatestKey(), harness.latest,
                 [](ha::BatchOpLogSnapshotManifest& manifest) {
                     manifest.vsegment_partitions->key =
                         ha::BuildBatchOpLogSnapshotVSegmentPartitionsKey(
                             "other", manifest.snapshot_id);
                 });
         }},
    };

    for (const auto& test_case : cases) {
        SCOPED_TRACE(test_case.name);
        GcHarness harness(test_case.spec);
        test_case.apply(harness);
        BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

        EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
                  gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
        EXPECT_TRUE(harness.store.deleted.empty());
        EXPECT_EQ(0u, harness.store.list_count);
    }
}

TEST(BatchOpLogSnapshotGcEdgeTest, ReadsArtifactsBackWhenTheStoreHasNoChecksums) {
    SnapshotSpec spec = ObjectSpec(20);
    spec.chunk_count = 2;
    spec.vsegments = true;
    GcHarness harness(spec);
    harness.store.checksums = false;
    const auto stale_prefix =
        ha::BuildBatchOpLogSnapshotArtifactPrefix(kRoot, "5-101");
    harness.store.objects[stale_prefix + "marker"] = Bytes("stale");
    BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

    ASSERT_EQ(ErrorCode::OK,
              gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
    const std::vector<std::string> expected{
        harness.latest.manifest.segments.key,
        harness.latest.manifest.object_chunks[0].key,
        harness.latest.manifest.object_chunks[1].key,
        harness.latest.manifest.object_storage->key,
        harness.latest.manifest.weight_metadata->key,
        harness.latest.manifest.vsegment_partitions->key};
    EXPECT_EQ(expected, harness.store.downloaded_keys);
    ASSERT_EQ(1u, harness.store.deleted.size());
    EXPECT_EQ(stale_prefix, harness.store.deleted.front());

    // A failed readback and a readback of the wrong size both stop the run.
    for (const auto& key :
         {harness.latest.manifest.segments.key,
          harness.latest.manifest.object_chunks[1].key}) {
        SCOPED_TRACE(key);
        harness.store.failed_download_key = key;
        EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
                  gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
        harness.store.failed_download_key.clear();
        harness.store.padded_download_key = key;
        EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
                  gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
        harness.store.padded_download_key.clear();
    }

    // A readback whose bytes no longer match the recorded CRC stops the run.
    auto& chunk_bytes =
        harness.store.objects[harness.latest.manifest.object_chunks[0].key];
    const auto original = chunk_bytes;
    chunk_bytes[0] ^= 1;
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
              gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
    chunk_bytes = original;
    EXPECT_EQ(ErrorCode::OK,
              gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
}

TEST(BatchOpLogSnapshotGcEdgeTest, RejectsArtifactSizeAndChecksumMismatch) {
    SnapshotSpec spec = ObjectSpec(20);
    spec.chunk_count = 2;
    spec.vsegments = true;
    GcHarness harness(spec);
    BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);
    ASSERT_EQ(ErrorCode::OK,
              gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));

    for (const auto& key : ArtifactKeys(harness.latest)) {
        SCOPED_TRACE(key);
        const auto original = harness.store.objects.at(key);
        harness.store.objects[key].push_back('x');
        EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
                  gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
        harness.store.objects[key] = original;
        harness.store.objects[key][0] ^= 1;
        EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
                  gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
        harness.store.objects[key] = original;
    }
    EXPECT_TRUE(harness.store.deleted.empty());
}

// ---------------------------------------------------------------------------
// BatchOpLogSnapshotGc: listing, deletes and fences
// ---------------------------------------------------------------------------

TEST(BatchOpLogSnapshotGcEdgeTest, ReportsListingFailure) {
    GcHarness harness(Spec(20));
    harness.store.list_error = true;
    BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

    EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
              gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
    EXPECT_EQ(1u, harness.store.list_count);
    EXPECT_TRUE(harness.store.deleted.empty());
}

TEST(BatchOpLogSnapshotGcEdgeTest, HandlesEmptyArtifactListing) {
    HAMetricManager::instance().reset_snapshot_runtime(true);
    GcHarness harness(Spec(20));
    const auto stale_prefix =
        ha::BuildBatchOpLogSnapshotArtifactPrefix(kRoot, "5-101");
    harness.store.objects[stale_prefix + "marker"] = Bytes("stale");
    harness.store.suppress_listing = true;
    BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

    EXPECT_EQ(ErrorCode::OK,
              gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
    EXPECT_TRUE(harness.store.deleted.empty());
    const auto runtime = HAMetricManager::instance().get_snapshot_runtime();
    EXPECT_EQ(0u, runtime.gc_orphan_prefixes);
    EXPECT_EQ(0u, runtime.gc_deleted_prefixes);
}

TEST(BatchOpLogSnapshotGcEdgeTest, StopsWhenAPrefixDeleteFails) {
    HAMetricManager::instance().reset_snapshot_runtime(true);
    GcHarness harness(Spec(20));
    const auto first =
        ha::BuildBatchOpLogSnapshotArtifactPrefix(kRoot, "5-101");
    const auto second =
        ha::BuildBatchOpLogSnapshotArtifactPrefix(kRoot, "6-101");
    harness.store.objects[first + "marker"] = Bytes("a");
    harness.store.objects[second + "marker"] = Bytes("b");
    harness.store.delete_error = true;
    BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

    EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
              gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
    // The failing delete stops the sweep. Candidates are unordered, so only
    // the attempt count is deterministic.
    EXPECT_EQ(1u, harness.store.deleted.size());
    auto runtime = HAMetricManager::instance().get_snapshot_runtime();
    EXPECT_EQ(2u, runtime.gc_orphan_prefixes);
    EXPECT_EQ(0u, runtime.gc_deleted_prefixes);

    harness.store.delete_error = false;
    EXPECT_EQ(ErrorCode::OK,
              gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
    EXPECT_EQ(3u, harness.store.deleted.size());
    runtime = HAMetricManager::instance().get_snapshot_runtime();
    EXPECT_EQ(2u, runtime.gc_orphan_prefixes);
    EXPECT_EQ(2u, runtime.gc_deleted_prefixes);
}

TEST(BatchOpLogSnapshotGcEdgeTest, StopsWhenCancelledOrLeaseLostAtEveryFence) {
    // Cancelled before the pointers are read.
    {
        GcHarness harness(Spec(20));
        BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
                  gc.Run(*harness.lease, harness.latest.pointer, std::nullopt,
                         [] { return true; }));
        EXPECT_EQ(0u, harness.store.list_count);
        EXPECT_TRUE(harness.store.deleted.empty());
    }
    // A testing lease without an owner token is not held.
    {
        GcHarness harness(Spec(20));
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, "");
        ASSERT_FALSE(lease->IsHeld());
        BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
                  gc.Run(*lease, harness.latest.pointer, std::nullopt));
        EXPECT_EQ(0u, harness.store.list_count);
    }
    // Cancelled between artifact validation and the listing: the second fence.
    {
        GcHarness harness(Spec(20));
        size_t fences = 0;
        BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
                  gc.Run(*harness.lease, harness.latest.pointer, std::nullopt,
                         [&fences] { return ++fences == 2; }));
        EXPECT_EQ(0u, harness.store.list_count);
        EXPECT_TRUE(harness.store.deleted.empty());
    }
    // The lease is lost while the last artifact is verified.
    {
        GcHarness harness(VSegmentSpec(20));
        const auto last_key =
            harness.latest.manifest.vsegment_partitions->key;
        harness.store.on_inspect = [&](const std::string& key) {
            if (key == last_key) harness.lease->Release();
        };
        BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
                  gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
        EXPECT_EQ(0u, harness.store.list_count);
        EXPECT_TRUE(harness.store.deleted.empty());
    }
    // Cancelled before the first destructive delete.
    {
        GcHarness harness(Spec(20));
        harness.store
            .objects[ha::BuildBatchOpLogSnapshotArtifactPrefix(kRoot, "5-101") +
                     "marker"] = Bytes("a");
        BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
                  gc.Run(*harness.lease, harness.latest.pointer, std::nullopt,
                         [&harness] { return harness.store.list_count > 0; }));
        EXPECT_EQ(1u, harness.store.list_count);
        EXPECT_TRUE(harness.store.deleted.empty());
    }
    // Cancelled after the first delete.
    {
        GcHarness harness(Spec(20));
        harness.store
            .objects[ha::BuildBatchOpLogSnapshotArtifactPrefix(kRoot, "5-101") +
                     "marker"] = Bytes("a");
        harness.store
            .objects[ha::BuildBatchOpLogSnapshotArtifactPrefix(kRoot, "6-101") +
                     "marker"] = Bytes("b");
        BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
                  gc.Run(*harness.lease, harness.latest.pointer, std::nullopt,
                         [&harness] {
                             return harness.store.deleted.size() >= 1;
                         }));
        EXPECT_EQ(1u, harness.store.deleted.size());
    }
    // The lease is lost after the first delete.
    {
        GcHarness harness(Spec(20));
        harness.store
            .objects[ha::BuildBatchOpLogSnapshotArtifactPrefix(kRoot, "5-101") +
                     "marker"] = Bytes("a");
        harness.store
            .objects[ha::BuildBatchOpLogSnapshotArtifactPrefix(kRoot, "6-101") +
                     "marker"] = Bytes("b");
        harness.store.on_delete = [&](const std::string&) {
            harness.lease->Release();
        };
        BatchOpLogSnapshotGc gc(harness.backend, harness.store, kCluster, kRoot);

        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
                  gc.Run(*harness.lease, harness.latest.pointer, std::nullopt));
        EXPECT_EQ(1u, harness.store.deleted.size());
    }
}

TEST(BatchOpLogSnapshotGcEdgeTest, ScopesTheNamespaceToTheSourceId) {
    const std::string source_id = "p/0";
    const std::string root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, source_id);
    ASSERT_EQ("mooncake_master_snapshot/cluster/p/0/snapshots", root);
    SnapshotSpec spec = Spec(20);
    spec.root = root;
    FakeBackend backend;
    RecordingObjectStore store;
    auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    const auto latest =
        PublishSnapshot(backend, store, LatestKey(source_id), spec);
    const auto stale_prefix =
        ha::BuildBatchOpLogSnapshotArtifactPrefix(root, "10-101");
    ASSERT_EQ(root + "/10-101/", stale_prefix);
    store.objects[stale_prefix + "marker"] = Bytes("stale");
    // A sibling source's attempt lives outside this namespace prefix.
    const std::string sibling_root =
        ha::BuildBatchOpLogSnapshotRoot(kCluster, "p/1");
    store.objects[sibling_root + "/9-101/marker"] = Bytes("sibling");
    BatchOpLogSnapshotGc gc(backend, store, kCluster, root, source_id);

    EXPECT_EQ(ErrorCode::OK, gc.Run(*lease, latest.pointer, std::nullopt));
    const std::vector<std::string> expected_reads{LatestKey(source_id),
                                                  FallbackKey(source_id)};
    EXPECT_EQ(expected_reads, backend.get_keys);
    ASSERT_EQ(1u, store.deleted.size());
    EXPECT_EQ(stale_prefix, store.deleted.front());
}

// ---------------------------------------------------------------------------
// BatchOpLogPruningCoordinator
// ---------------------------------------------------------------------------

class PruningEdgeTest : public ::testing::Test {
   protected:
    void SetUp() override {
        HAMetricManager::instance().reset_snapshot_runtime(true);
        ASSERT_EQ(ErrorCode::OK, backend.Put(LockKey(), kOwner));
    }

    void SeedPair(const SnapshotSpec& latest_spec,
                  const SnapshotSpec& fallback_spec) {
        latest = PublishSnapshot(backend, store, LatestKey(), latest_spec);
        fallback = PublishSnapshot(backend, store, FallbackKey(), fallback_spec);
    }

    void SeedDefaultPair() { SeedPair(Spec(20), Spec(10)); }

    ErrorCode Run(const std::function<bool()>& cancelled = {},
                  uint64_t max_floor = UINT64_MAX,
                  const std::vector<KvCompare>& fences = {},
                  bool delete_batches = true) {
        return pruning.Run(*lease, cancelled, max_floor, fences, delete_batches);
    }

    FakeBackend backend;
    RecordingObjectStore store;
    std::unique_ptr<SnapshotMaintenanceLease> lease =
        SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
    BatchOpLogPruningCoordinator pruning{backend, store, kCluster, kRoot};
    BuiltSnapshot latest;
    BuiltSnapshot fallback;
};

TEST(BatchOpLogPruningEdgeTest, RejectsGuardsBeforeReadingPointers) {
    // A cluster id that cannot build control keys.
    {
        FakeBackend backend;
        RecordingObjectStore store;
        auto lease =
            SnapshotMaintenanceLease::MakeForTesting("bad/cluster", kOwner);
        ASSERT_TRUE(ha::BuildBatchOpLogSnapshotLatestKey("bad/cluster").empty());
        BatchOpLogPruningCoordinator pruning(backend, store, "bad/cluster",
                                            kRoot);

        EXPECT_EQ(ErrorCode::INVALID_PARAMS, pruning.Run(*lease));
        EXPECT_EQ(0u, backend.get_count);
    }
    // An empty cluster id.
    {
        FakeBackend backend;
        RecordingObjectStore store;
        auto lease = SnapshotMaintenanceLease::MakeForTesting("", kOwner);
        BatchOpLogPruningCoordinator pruning(backend, store, "", kRoot);

        EXPECT_EQ(ErrorCode::INVALID_PARAMS, pruning.Run(*lease));
        EXPECT_EQ(0u, backend.get_count);
    }
    // An empty snapshot root.
    {
        FakeBackend backend;
        RecordingObjectStore store;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        BatchOpLogPruningCoordinator pruning(backend, store, kCluster, "");

        EXPECT_EQ(ErrorCode::INVALID_PARAMS, pruning.Run(*lease));
        EXPECT_EQ(0u, backend.get_count);
    }
    // A lease that locks another cluster's maintenance key.
    {
        FakeBackend backend;
        RecordingObjectStore store;
        auto lease = SnapshotMaintenanceLease::MakeForTesting("other", kOwner);
        BatchOpLogPruningCoordinator pruning(backend, store, kCluster, kRoot);

        EXPECT_EQ(ErrorCode::INVALID_PARAMS, pruning.Run(*lease));
        EXPECT_EQ(0u, backend.get_count);
    }
    // A source-scoped coordinator never matches the cluster-wide testing
    // lease, because MakeForTesting always locks the unscoped key.
    {
        FakeBackend backend;
        RecordingObjectStore store;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        ASSERT_NE(lease->lock_key(),
                  ha::BuildBatchOpLogSnapshotMaintenanceKey(kCluster, "p/0"));
        BatchOpLogPruningCoordinator pruning(backend, store, kCluster, kRoot,
                                            "p/0");

        EXPECT_EQ(ErrorCode::INVALID_PARAMS, pruning.Run(*lease));
        EXPECT_EQ(0u, backend.get_count);
    }
    // A backend without transaction support.
    {
        FakeBackend backend;
        backend.supports_txn = false;
        RecordingObjectStore store;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        BatchOpLogPruningCoordinator pruning(backend, store, kCluster, kRoot);

        EXPECT_EQ(ErrorCode::INVALID_PARAMS, pruning.Run(*lease));
        EXPECT_EQ(0u, backend.get_count);
    }
}

TEST_F(PruningEdgeTest, PropagatesPointerAndFloorReadFailures) {
    SeedDefaultPair();
    const auto latest_pointer = backend.values.at(LatestKey());

    backend.get_errors[LatestKey()] = ErrorCode::ETCD_OPERATION_ERROR;
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, Run());
    backend.get_errors.clear();

    // A missing latest pointer is reported, not treated like a first snapshot.
    backend.values.erase(LatestKey());
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, Run());
    EXPECT_EQ(HAMetricManager::SnapshotSkipReason::None,
              HAMetricManager::instance().get_snapshot_runtime().skip_reason);
    backend.values[LatestKey()] = latest_pointer;

    backend.get_errors[FallbackKey()] = ErrorCode::ETCD_OPERATION_ERROR;
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, Run());
    backend.get_errors.clear();

    backend.get_errors[FloorKey()] = ErrorCode::ETCD_OPERATION_ERROR;
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, Run());
    backend.get_errors.clear();

    EXPECT_EQ(0u, backend.txn_count);
    EXPECT_EQ(0u, backend.delete_count);
    EXPECT_FALSE(backend.values.contains(FloorKey()));
}

TEST_F(PruningEdgeTest, SkipsWhenTheCandidateFloorIsZero) {
    SeedDefaultPair();
    // A zero limit leaves nothing to prune.
    EXPECT_EQ(ErrorCode::OK, Run({}, 0));
    EXPECT_EQ(0u, backend.txn_count);
    EXPECT_EQ(0u, backend.delete_count);
    auto runtime = HAMetricManager::instance().get_snapshot_runtime();
    EXPECT_EQ(HAMetricManager::SnapshotSkipReason::InvalidPair,
              runtime.skip_reason);
    EXPECT_EQ(0u, runtime.candidate_floor);

    // A fallback snapshot at batch zero produces the same candidate.
    SeedPair(Spec(20), Spec(0));
    EXPECT_EQ(ErrorCode::OK, Run());
    EXPECT_EQ(0u, backend.txn_count);
    EXPECT_EQ(0u, backend.delete_count);
    EXPECT_FALSE(backend.values.contains(FloorKey()));
}

TEST_F(PruningEdgeTest, CapsTheCandidateFloorAtTheRequestedLimit) {
    SeedDefaultPair();
    const auto before =
        HAMetricManager::instance().get_snapshot_runtime().floor_advances_total;
    for (const uint64_t max_floor : {uint64_t{5}, uint64_t{10}, UINT64_MAX}) {
        SCOPED_TRACE(max_floor);
        backend.values.erase(FloorKey());
        backend.delete_count = 0;
        backend.deleted_ranges.clear();
        ASSERT_EQ(ErrorCode::OK, Run({}, max_floor));
        const uint64_t expected = max_floor < 10 ? max_floor : 10;
        EXPECT_EQ(std::to_string(expected), backend.values.at(FloorKey()));
        EXPECT_EQ(expected,
                  HAMetricManager::instance().get_snapshot_runtime()
                      .candidate_floor);
        ASSERT_EQ(1u, backend.delete_count);
        ASSERT_EQ(1u, backend.deleted_ranges.size());
        EXPECT_EQ(BuildBatchRecordKey(kCluster, 0),
                  backend.deleted_ranges.front().first);
        EXPECT_EQ(BuildBatchRecordRange(kCluster, expected).begin_key,
                  backend.deleted_ranges.front().second);
        EXPECT_LT(backend.deleted_ranges.front().first,
                  backend.deleted_ranges.front().second);
    }
    EXPECT_EQ(before + 3,
              HAMetricManager::instance().get_snapshot_runtime()
                  .floor_advances_total);
}

TEST_F(PruningEdgeTest, SkipsWhenTheStoredFloorIsAheadOfTheCandidate) {
    SeedDefaultPair();
    ASSERT_EQ(ErrorCode::OK, backend.Put(FloorKey(), "100"));
    EXPECT_EQ(ErrorCode::OK, Run({}, 10));
    const auto runtime = HAMetricManager::instance().get_snapshot_runtime();
    EXPECT_EQ(HAMetricManager::SnapshotSkipReason::FloorAhead,
              runtime.skip_reason);
    EXPECT_EQ(10u, runtime.candidate_floor);
    EXPECT_EQ(100u, runtime.compaction_floor);
    EXPECT_EQ(0u, backend.txn_count);
    EXPECT_EQ(0u, backend.delete_count);
    EXPECT_EQ("100", backend.values.at(FloorKey()));
}

TEST_F(PruningEdgeTest, ReusesTheStoredFloorCompareWhenTheFloorIsUnchanged) {
    SeedDefaultPair();
    ASSERT_EQ(ErrorCode::OK, backend.Put(FloorKey(), "10"));
    const auto before =
        HAMetricManager::instance().get_snapshot_runtime().floor_advances_total;
    ASSERT_EQ(ErrorCode::OK, Run());
    ASSERT_EQ(5u, backend.last_txn.compares.size());
    EXPECT_EQ(FloorKey(), backend.last_txn.compares[4].key);
    EXPECT_EQ(KvCompareKind::kValueEquals, backend.last_txn.compares[4].kind);
    EXPECT_EQ("10", backend.last_txn.compares[4].expected_value);
    EXPECT_EQ("10", backend.values.at(FloorKey()));
    EXPECT_EQ(1u, backend.delete_count);
    const auto runtime = HAMetricManager::instance().get_snapshot_runtime();
    EXPECT_EQ(before, runtime.floor_advances_total);
    EXPECT_EQ(10u, runtime.candidate_floor);
    EXPECT_EQ(10u, runtime.compaction_floor);
}

TEST_F(PruningEdgeTest, PublishesTheFloorWithoutDeletingWhenDeletionIsDisabled) {
    SeedDefaultPair();
    EXPECT_EQ(ErrorCode::OK, Run({}, UINT64_MAX, {}, false));
    EXPECT_EQ("10", backend.values.at(FloorKey()));
    EXPECT_EQ(1u, backend.txn_count);
    EXPECT_EQ(0u, backend.delete_count);
}

TEST_F(PruningEdgeTest, KeepsTheFloorWhenTheLeaseIsLostAfterTheTransaction) {
    SeedDefaultPair();
    backend.after_txn = [this] { lease->Release(); };
    EXPECT_EQ(ErrorCode::OK, Run());
    EXPECT_EQ("10", backend.values.at(FloorKey()));
    EXPECT_EQ(0u, backend.delete_count);
}

TEST_F(PruningEdgeTest, StopsWhenCancelledOrLeaseLostInsideValidation) {
    SeedDefaultPair();
    // A cancellation that only becomes true on entry of the first snapshot.
    {
        size_t calls = 0;
        EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
                  Run([&calls] { return ++calls == 2; }));
    }
    // The chunk loop notices a cancellation raised while the segments are
    // inspected.
    {
        bool stop = false;
        const auto segments_key = latest.manifest.segments.key;
        store.on_inspect = [&](const std::string& key) {
            if (key == segments_key) stop = true;
        };
        EXPECT_EQ(ErrorCode::INTERNAL_ERROR, Run([&stop] { return stop; }));
        store.on_inspect = {};
    }
    // The final check notices a cancellation raised by the last artifact.
    {
        bool stop = false;
        const auto chunk_key = latest.manifest.object_chunks.back().key;
        store.on_inspect = [&](const std::string& key) {
            if (key == chunk_key) stop = true;
        };
        EXPECT_EQ(ErrorCode::INTERNAL_ERROR, Run([&stop] { return stop; }));
        store.on_inspect = {};
    }
    // A cancellation that only becomes true after both snapshots validated
    // stops the run before the floor transaction. Each v1 snapshot with one
    // chunk asks once on entry, once per chunk and once on exit, and Run asks
    // once on entry, so the fence after validation is the eighth call.
    {
        size_t calls = 0;
        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
                  Run([&calls] { return ++calls == 8; }));
    }
    // The final check also notices a lost lease.
    {
        const auto chunk_key = latest.manifest.object_chunks.back().key;
        store.on_inspect = [&](const std::string& key) {
            if (key == chunk_key) lease->Release();
        };
        EXPECT_EQ(ErrorCode::INTERNAL_ERROR, Run());
        store.on_inspect = {};
    }
    EXPECT_EQ(0u, backend.txn_count);
    EXPECT_EQ(0u, backend.delete_count);
    EXPECT_FALSE(backend.values.contains(FloorKey()));
}

TEST(BatchOpLogPruningEdgeTest, RejectsManifestIdentityAndArtifactKeyMismatch) {
    struct Case {
        const char* name;
        SnapshotSpec spec;
        std::function<void(FakeBackend&, RecordingObjectStore&, BuiltSnapshot&)>
            apply;
    };
    const std::vector<Case> cases{
        {"manifest schema version",
         WeightSpec(20),
         [](FakeBackend& backend, RecordingObjectStore& store,
            BuiltSnapshot& built) {
             RewriteDescriptor(
                 backend, store, LatestKey(), built,
                 [](ha::BatchOpLogSnapshotDescriptor& descriptor) {
                     descriptor.schema_version =
                         ha::kBatchOpLogSnapshotSchemaVersion;
                     descriptor.snapshot_format =
                         ha::kBatchOpLogSnapshotFormat;
                 });
         }},
        {"manifest snapshot id",
         Spec(20),
         [](FakeBackend& backend, RecordingObjectStore& store,
            BuiltSnapshot& built) {
             RewriteManifest(backend, store, LatestKey(), built,
                             [](ha::BatchOpLogSnapshotManifest& manifest) {
                                 manifest.snapshot_id = "99-101";
                                 manifest.last_included_batch_id = 99;
                                 manifest.last_included_seq = 990;
                             });
         }},
        {"manifest producer view",
         Spec(20),
         [](FakeBackend& backend, RecordingObjectStore& store,
            BuiltSnapshot& built) {
             RewriteManifest(backend, store, LatestKey(), built,
                             [](ha::BatchOpLogSnapshotManifest& manifest) {
                                 manifest.producer_view_version = 8;
                             });
         }},
        {"manifest segments key",
         Spec(20),
         [](FakeBackend& backend, RecordingObjectStore& store,
            BuiltSnapshot& built) {
             RewriteManifest(backend, store, LatestKey(), built,
                             [](ha::BatchOpLogSnapshotManifest& manifest) {
                                 manifest.segments.key =
                                     ha::BuildBatchOpLogSnapshotSegmentsKey(
                                         "other", manifest.snapshot_id);
                             });
         }},
        {"manifest chunk key",
         Spec(20),
         [](FakeBackend& backend, RecordingObjectStore& store,
            BuiltSnapshot& built) {
             RewriteManifest(backend, store, LatestKey(), built,
                             [](ha::BatchOpLogSnapshotManifest& manifest) {
                                 manifest.object_chunks[0].key =
                                     ha::BuildBatchOpLogSnapshotObjectChunkKey(
                                         "other", manifest.snapshot_id, 0);
                             });
         }},
        {"manifest weight key",
         WeightSpec(20),
         [](FakeBackend& backend, RecordingObjectStore& store,
            BuiltSnapshot& built) {
             RewriteManifest(backend, store, LatestKey(), built,
                             [](ha::BatchOpLogSnapshotManifest& manifest) {
                                 manifest.weight_metadata->key =
                                     ha::BuildBatchOpLogSnapshotWeightMetadataKey(
                                         "other", manifest.snapshot_id);
                             });
         }},
        {"manifest object key",
         ObjectSpec(20),
         [](FakeBackend& backend, RecordingObjectStore& store,
            BuiltSnapshot& built) {
             RewriteManifest(backend, store, LatestKey(), built,
                             [](ha::BatchOpLogSnapshotManifest& manifest) {
                                 manifest.object_storage->key =
                                     ha::BuildBatchOpLogSnapshotObjectStorageKey(
                                         "other", manifest.snapshot_id);
                             });
         }},
        {"manifest vsegment key",
         VSegmentSpec(20),
         [](FakeBackend& backend, RecordingObjectStore& store,
            BuiltSnapshot& built) {
             RewriteManifest(backend, store, LatestKey(), built,
                             [](ha::BatchOpLogSnapshotManifest& manifest) {
                                 manifest.vsegment_partitions->key =
                                     ha::BuildBatchOpLogSnapshotVSegmentPartitionsKey(
                                         "other", manifest.snapshot_id);
                             });
         }},
        {"descriptor manifest key",
         Spec(20),
         [](FakeBackend& backend, RecordingObjectStore& store,
            BuiltSnapshot& built) {
             RewriteDescriptor(
                 backend, store, LatestKey(), built,
                 [](ha::BatchOpLogSnapshotDescriptor& descriptor) {
                     descriptor.manifest_key = "elsewhere/manifest.json";
                 });
         }},
        {"undecodable manifest",
         Spec(20),
         [](FakeBackend& backend, RecordingObjectStore& store,
            BuiltSnapshot& built) {
             PublishManifestBytes(backend, store, LatestKey(), built,
                                  R"({"schema_version":1})");
         }},
    };

    for (const auto& test_case : cases) {
        SCOPED_TRACE(test_case.name);
        FakeBackend backend;
        RecordingObjectStore store;
        auto lease = SnapshotMaintenanceLease::MakeForTesting(kCluster, kOwner);
        ASSERT_EQ(ErrorCode::OK, backend.Put(LockKey(), kOwner));
        auto latest = PublishSnapshot(backend, store, LatestKey(), test_case.spec);
        PublishSnapshot(backend, store, FallbackKey(), Spec(10));
        test_case.apply(backend, store, latest);
        BatchOpLogPruningCoordinator pruning(backend, store, kCluster, kRoot);

        EXPECT_EQ(ErrorCode::INTERNAL_ERROR, pruning.Run(*lease));
        EXPECT_EQ(0u, backend.txn_count);
        EXPECT_EQ(0u, backend.delete_count);
        EXPECT_FALSE(backend.values.contains(FloorKey()));
    }
}

TEST_F(PruningEdgeTest, ValidatesVSegmentSnapshotsAndReadbackSizes) {
    // A v4 pair with mandatory vsegment partitions prunes normally.
    SeedPair(VSegmentSpec(20), VSegmentSpec(10));
    EXPECT_EQ(ErrorCode::OK, Run());
    EXPECT_EQ("10", backend.values.at(FloorKey()));
    EXPECT_EQ(1u, backend.delete_count);
    EXPECT_TRUE(store.downloaded_keys.empty());

    // A missing vsegment artifact stops the run and keeps the floor.
    {
        const auto key = latest.manifest.vsegment_partitions->key;
        const auto bytes = store.objects.at(key);
        store.objects.erase(key);
        EXPECT_EQ(ErrorCode::INTERNAL_ERROR, Run());
        EXPECT_EQ("10", backend.values.at(FloorKey()));
        store.objects[key] = bytes;
    }

    // An object-storage readback of the wrong size stops the run.
    {
        SeedPair(ObjectSpec(20), ObjectSpec(10));
        store.checksums = false;
        store.padded_download_key = latest.manifest.object_storage->key;
        EXPECT_EQ(ErrorCode::INTERNAL_ERROR, Run());
        EXPECT_EQ(1u, backend.delete_count);
        store.padded_download_key.clear();
        store.checksums = true;
    }
}

TEST_F(PruningEdgeTest, AppendsCallerFencesToTheFloorTransaction) {
    SeedDefaultPair();
    ASSERT_EQ(ErrorCode::OK, backend.Put("/fence/value", "expected"));
    ASSERT_EQ(ErrorCode::OK, backend.Put("/fence/revision", "x"));
    ASSERT_EQ(ErrorCode::OK, backend.Put("/fence/present", "present"));
    const std::vector<KvCompare> fences{
        {.key = "/fence/missing", .kind = KvCompareKind::kKeyNotExists},
        {.key = "/fence/value",
         .kind = KvCompareKind::kValueEquals,
         .expected_value = "expected"},
        {.key = "/fence/revision",
         .kind = KvCompareKind::kCreateRevisionEquals,
         .expected_value = "",
         .expected_revision =
             backend.create_revisions.at("/fence/revision")}};

    ASSERT_EQ(ErrorCode::OK, Run({}, UINT64_MAX, fences));
    const auto& txn = backend.last_txn;
    ASSERT_EQ(5u + fences.size(), txn.compares.size());
    EXPECT_EQ(LockKey(), txn.compares[0].key);
    EXPECT_EQ(KvCompareKind::kValueEquals, txn.compares[0].kind);
    EXPECT_EQ(kOwner, txn.compares[0].expected_value);
    EXPECT_EQ(LockKey(), txn.compares[1].key);
    EXPECT_EQ(KvCompareKind::kCreateRevisionEquals, txn.compares[1].kind);
    EXPECT_EQ(lease->lock_create_revision(),
              txn.compares[1].expected_revision);
    EXPECT_EQ(LatestKey(), txn.compares[2].key);
    EXPECT_EQ(KvCompareKind::kValueEquals, txn.compares[2].kind);
    EXPECT_EQ(latest.pointer, txn.compares[2].expected_value);
    EXPECT_EQ(FallbackKey(), txn.compares[3].key);
    EXPECT_EQ(KvCompareKind::kValueEquals, txn.compares[3].kind);
    EXPECT_EQ(fallback.pointer, txn.compares[3].expected_value);
    EXPECT_EQ(FloorKey(), txn.compares[4].key);
    EXPECT_EQ(KvCompareKind::kKeyNotExists, txn.compares[4].kind);
    EXPECT_EQ("", txn.compares[4].expected_value);
    for (size_t index = 0; index < fences.size(); ++index) {
        const auto& expected = fences[index];
        const auto& actual = txn.compares[5 + index];
        EXPECT_EQ(expected.key, actual.key);
        EXPECT_EQ(expected.kind, actual.kind);
        EXPECT_EQ(expected.expected_value, actual.expected_value);
        EXPECT_EQ(expected.expected_revision, actual.expected_revision);
    }
    ASSERT_EQ(1u, txn.puts.size());
    EXPECT_EQ(FloorKey(), txn.puts[0].key);
    EXPECT_EQ("10", txn.puts[0].value);
    EXPECT_EQ(1u, backend.delete_count);

    // Any fence that does not hold stops the transaction and the delete.
    const std::vector<KvCompare> present_fence{
        {.key = "/fence/present", .kind = KvCompareKind::kKeyNotExists}};
    const std::vector<KvCompare> value_fence{
        {.key = "/fence/value",
         .kind = KvCompareKind::kValueEquals,
         .expected_value = "changed"}};
    const std::vector<KvCompare> revision_fence{
        {.key = "/fence/revision",
         .kind = KvCompareKind::kCreateRevisionEquals,
         .expected_revision =
             backend.create_revisions.at("/fence/revision") + 1}};
    for (const auto* fence : {&present_fence, &value_fence, &revision_fence}) {
        const auto values = backend.values;
        const auto delete_count = backend.delete_count;
        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
                  Run({}, UINT64_MAX, *fence));
        EXPECT_EQ(delete_count, backend.delete_count);
        EXPECT_EQ(values, backend.values);
    }
}

TEST_F(PruningEdgeTest, DeletesAnEmptyBatchRangeAndPropagatesUnsupportedDeletes) {
    SeedDefaultPair();
    // No batch records exist, yet the floor is published and the bounded range
    // delete still runs over a non-empty key range.
    ASSERT_EQ(ErrorCode::OK, Run());
    ASSERT_EQ(1u, backend.deleted_ranges.size());
    EXPECT_EQ(BuildBatchRecordKey(kCluster, 0),
              backend.deleted_ranges.front().first);
    EXPECT_EQ(BuildBatchRecordRange(kCluster, 10).begin_key,
              backend.deleted_ranges.front().second);
    EXPECT_LT(backend.deleted_ranges.front().first,
              backend.deleted_ranges.front().second);

    // A backend that rejects range deletes keeps the published floor and
    // reports the delete error.
    backend.delete_error = ErrorCode::INVALID_PARAMS;
    const auto errors = PruneStats().errors;
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, Run());
    EXPECT_EQ("10", backend.values.at(FloorKey()));
    EXPECT_EQ(errors + 1, PruneStats().errors);
}

}  // namespace
}  // namespace mooncake::test
