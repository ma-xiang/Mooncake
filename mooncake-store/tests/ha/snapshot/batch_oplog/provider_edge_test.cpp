// Edge-case unit tests for BatchOpLogSnapshotProvider
// (ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.{h,cpp}): the
// descriptor-object and manifest identity checks, the verified read of every
// artifact, the optional manifest sections, the chunk and entry validation,
// the pointer order and minimum-batch gate, the full-replay fallback,
// cancellation at every checkpoint, and the split between invalid snapshots
// and infrastructure failures. No etcd, network, Transfer Engine or master
// process is needed: the backend is an in-memory fake and the artifacts live in
// a local-file object store.

#include "ha_metric_manager.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"

#include <gtest/gtest.h>
#include <cstdlib>
#include <filesystem>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ylt/struct_json/json_writer.h>
#include <ylt/struct_pack.hpp>

#include "crc32c.h"
#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_types.h"
#include "ha/snapshot/batch_oplog/codec.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/backends/local/local_file_snapshot_object_store.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "vsegment/vsegment_ha.h"
#include "vsegment/vsegment_manager.h"

namespace mooncake::test {
namespace {

constexpr char kCluster[] = "clusterA";
constexpr char kSource[] = "p/3";
constexpr char kRoot[] = "snapshots";

// In-memory backend with the knobs the provider paths need: a per-key read
// failure, a failing range page, and a range counter for tests that assert a
// poll happened before the restore gave up.
class EmptyBackend final : public HaKvBackend {
   public:
    ErrorCode DeleteRange(std::string_view, std::string_view) override {
        return ErrorCode::INVALID_PARAMS;
    }

    ErrorCode Get(std::string_view key, std::string& value) override {
        if (key == fail_get_key) return ErrorCode::ETCD_OPERATION_ERROR;
        auto it = values_.find(std::string(key));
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

    ErrorCode Range(std::string_view begin, std::string_view end, size_t limit,
                    std::vector<KvPair>& output) override {
        ++range_calls;
        if (begin == fail_range_begin) return ErrorCode::ETCD_OPERATION_ERROR;
        output.clear();
        for (const auto& [key, value] : values_) {
            if (key >= begin && key < end &&
                (limit == 0 || output.size() < limit)) {
                output.push_back({key, value});
            }
        }
        return ErrorCode::OK;
    }

    bool SupportsTxn() const override { return true; }

    ErrorCode Txn(const KvTxn& txn) override {
        for (const auto& put : txn.puts) {
            values_[put.key] = put.value;
        }
        return ErrorCode::OK;
    }

    std::string fail_range_begin;
    std::string fail_get_key;
    size_t range_calls{0};

   private:
    std::map<std::string, std::string> values_;
};

// Delegates to a real store while injecting the failures a local-file backend
// cannot produce on demand: transport errors on inspect and download, and a
// backend-verified CRC in the inspection result.
class FaultyObjectStore final : public SnapshotObjectStore {
   public:
    explicit FaultyObjectStore(SnapshotObjectStore& inner) : inner_(inner) {}

    tl::expected<void, std::string> UploadBuffer(
        const std::string& key, const std::vector<uint8_t>& buffer) override {
        return inner_.UploadBuffer(key, buffer);
    }

    tl::expected<void, std::string> DownloadBuffer(
        const std::string& key, std::vector<uint8_t>& buffer) override {
        if (key == fail_download_key) {
            return tl::make_unexpected(std::string(download_error));
        }
        return inner_.DownloadBuffer(key, buffer);
    }

    tl::expected<void, std::string> UploadString(
        const std::string& key, const std::string& data) override {
        return inner_.UploadString(key, data);
    }

    tl::expected<void, std::string> DownloadString(
        const std::string& key, std::string& data) override {
        return inner_.DownloadString(key, data);
    }

    tl::expected<void, std::string> DeleteObjectsWithPrefix(
        const std::string& prefix) override {
        return inner_.DeleteObjectsWithPrefix(prefix);
    }

    tl::expected<void, std::string> ListObjectsWithPrefix(
        const std::string& prefix,
        std::vector<std::string>& object_keys) override {
        return inner_.ListObjectsWithPrefix(prefix, object_keys);
    }

    tl::expected<SnapshotObjectInspection, std::string> InspectObject(
        const std::string& key) override {
        if (key == fail_inspect_key) {
            return tl::make_unexpected(
                std::string("injected inspect failure"));
        }
        auto inspection = inner_.InspectObject(key);
        if (inspection && key == verified_crc_key) {
            inspection->crc32c = verified_crc;
        }
        return inspection;
    }

    bool IsNotFoundError(const std::string& error) const override {
        return inner_.IsNotFoundError(error);
    }

    std::string GetConnectionInfo() const override {
        return inner_.GetConnectionInfo();
    }

    std::string fail_inspect_key;
    std::string fail_download_key;
    std::string download_error{"injected download failure"};
    std::string verified_crc_key;
    std::optional<uint32_t> verified_crc;

   private:
    SnapshotObjectStore& inner_;
};

// A single-entry batch record. The batch codec recomputes the entry checksum
// on decode, so hand-built entries need none of their own.
OpLogBatchRecord MakeBatch(uint64_t batch_id, uint64_t sequence_id,
                           OpType op_type, const std::string& tenant,
                           const std::string& key,
                           const std::string& payload = {}) {
    OpLogEntry entry;
    entry.sequence_id = sequence_id;
    entry.op_type = op_type;
    entry.tenant_id = tenant;
    entry.object_key = key;
    entry.payload = payload;
    OpLogBatchRecord batch;
    batch.batch_id = batch_id;
    batch.first_seq = sequence_id;
    batch.last_seq = sequence_id;
    batch.entries.push_back(std::move(entry));
    return batch;
}

void PutBatch(HaKvBackend& backend, const OpLogBatchRecord& batch,
              const std::string& source = {}) {
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey(kCluster, batch.batch_id, source),
                          EncodeOpLogBatchRecord(batch)));
}

void SeedDurablePrefix(HaKvBackend& backend, uint64_t batch_id,
                       uint64_t last_seq, const std::string& source = {}) {
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey(kCluster, source),
                          EncodeDurablePrefix(
                              {.batch_id = batch_id, .last_seq = last_seq})));
}

// A chunk entry whose replicas carry the given ids.
StandbyObjectEntry MakeEntry(const std::string& tenant, const std::string& key,
                             std::vector<ReplicaID> replica_ids = {}) {
    StandbyObjectEntry entry;
    entry.tenant_id = tenant;
    entry.key = key;
    for (const ReplicaID id : replica_ids) {
        Replica::Descriptor replica{};
        replica.id = id;
        replica.status = ReplicaStatus::COMPLETE;
        entry.metadata.replicas.push_back(replica);
    }
    return entry;
}

// A hand-built snapshot. Every artifact is published as-is so that a single
// artifact can be corrupted or dropped afterwards.
struct SnapshotDraft {
    std::string root{kRoot};
    std::string snapshot_id{"1-7"};
    uint64_t batch_id{1};
    uint64_t last_seq{1};
    ViewVersionId view{7};
    int64_t created_at_ms{1000};
    uint32_t schema_version{ha::kBatchOpLogSnapshotSchemaVersion};
    std::string snapshot_format{ha::kBatchOpLogSnapshotFormat};
    std::vector<StandbySegmentInfo> segments;
    std::vector<std::vector<StandbyObjectEntry>> chunks;
    std::optional<WeightMetadataSnapshot> weights;
    std::optional<ObjectReplicaSnapshot> objects;
    std::vector<vsegment::PartitionVSegmentSnapshot> vsegments;
};

struct PublishedSnapshot {
    ha::BatchOpLogSnapshotManifest manifest;
    std::string manifest_key;
    std::string manifest_bytes;
    std::string segments_key;
    std::vector<uint8_t> segments_bytes;
    std::vector<std::string> chunk_keys;
    std::vector<std::vector<uint8_t>> chunk_bytes;
    std::string descriptor_key;
};

ha::BatchOpLogSnapshotObjectDescriptor DescribeObject(
    const std::string& key, const std::vector<uint8_t>& bytes) {
    return {.key = key,
            .stored_size = bytes.size(),
            .crc32c = Crc32cValue(bytes.data(), bytes.size())};
}

// Uploads every artifact except the descriptor object.
PublishedSnapshot PublishSnapshot(SnapshotObjectStore& store,
                                  const SnapshotDraft& draft) {
    PublishedSnapshot published;
    published.manifest.schema_version = draft.schema_version;
    published.manifest.snapshot_format = draft.snapshot_format;
    published.manifest.snapshot_id = draft.snapshot_id;
    published.manifest.last_included_seq = draft.last_seq;
    published.manifest.last_included_batch_id = draft.batch_id;
    published.manifest.producer_view_version = draft.view;

    published.segments_key =
        ha::BuildBatchOpLogSnapshotSegmentsKey(draft.root, draft.snapshot_id);
    published.segments_bytes = EncodeBatchOpLogSnapshotSegments(draft.segments);
    EXPECT_TRUE(
        store.UploadBuffer(published.segments_key, published.segments_bytes));
    published.manifest.segments =
        DescribeObject(published.segments_key, published.segments_bytes);

    if (draft.weights) {
        const std::string key = ha::BuildBatchOpLogSnapshotWeightMetadataKey(
            draft.root, draft.snapshot_id);
        const auto bytes = EncodeBatchOpLogSnapshotWeightMetadata(*draft.weights);
        EXPECT_TRUE(store.UploadBuffer(key, bytes));
        published.manifest.weight_metadata = DescribeObject(key, bytes);
    }
    if (draft.objects) {
        const std::string key = ha::BuildBatchOpLogSnapshotObjectStorageKey(
            draft.root, draft.snapshot_id);
        const auto bytes =
            struct_pack::serialize<std::vector<uint8_t>>(*draft.objects);
        EXPECT_TRUE(store.UploadBuffer(key, bytes));
        published.manifest.object_storage = DescribeObject(key, bytes);
    }
    if (!draft.vsegments.empty()) {
        const std::string key = ha::BuildBatchOpLogSnapshotVSegmentPartitionsKey(
            draft.root, draft.snapshot_id);
        const auto bytes =
            EncodeBatchOpLogSnapshotVSegmentPartitions(draft.vsegments);
        EXPECT_TRUE(store.UploadBuffer(key, bytes));
        published.manifest.vsegment_partitions = DescribeObject(key, bytes);
    }
    for (size_t index = 0; index < draft.chunks.size(); ++index) {
        const std::string key = ha::BuildBatchOpLogSnapshotObjectChunkKey(
            draft.root, draft.snapshot_id, index);
        const auto bytes =
            EncodeBatchOpLogSnapshotObjectChunk(index, draft.chunks[index]);
        EXPECT_TRUE(store.UploadBuffer(key, bytes));
        published.manifest.object_chunks.push_back(
            ha::BatchOpLogSnapshotChunkDescriptor{
                .chunk_index = index,
                .key = key,
                .object_count = draft.chunks[index].size(),
                .stored_size = bytes.size(),
                .crc32c = Crc32cValue(bytes.data(), bytes.size())});
        published.chunk_keys.push_back(key);
        published.chunk_bytes.push_back(bytes);
    }

    published.manifest_key =
        ha::BuildBatchOpLogSnapshotManifestKey(draft.root, draft.snapshot_id);
    published.manifest_bytes =
        ha::EncodeBatchOpLogSnapshotManifest(published.manifest);
    EXPECT_TRUE(store.UploadString(published.manifest_key,
                                  published.manifest_bytes));
    published.descriptor_key =
        ha::BuildBatchOpLogSnapshotDescriptorKey(draft.root, draft.snapshot_id);
    return published;
}

// A descriptor that matches the manifest bytes as published.
ha::BatchOpLogSnapshotDescriptor DescriptorFor(
    const SnapshotDraft& draft, const PublishedSnapshot& published) {
    ha::BatchOpLogSnapshotDescriptor descriptor;
    descriptor.schema_version = draft.schema_version;
    descriptor.snapshot_format = draft.snapshot_format;
    descriptor.snapshot_id = draft.snapshot_id;
    descriptor.last_included_seq = draft.last_seq;
    descriptor.last_included_batch_id = draft.batch_id;
    descriptor.producer_view_version = draft.view;
    descriptor.manifest_key = published.manifest_key;
    descriptor.manifest_size = published.manifest_bytes.size();
    descriptor.manifest_crc32c = Crc32cValue(published.manifest_bytes.data(),
                                             published.manifest_bytes.size());
    descriptor.created_at_ms = draft.created_at_ms;
    return descriptor;
}

// Uploads the descriptor object and points `latest` or `fallback` at the
// encoded descriptor. `object_bytes` overrides the stored descriptor object
// while the pointer keeps the encoded descriptor.
void PublishPointer(SnapshotObjectStore& store, HaKvBackend& backend,
                    const std::string& source, const std::string& root,
                    bool latest,
                    const ha::BatchOpLogSnapshotDescriptor& descriptor,
                    const std::string& object_bytes = {}) {
    const std::string pointer_bytes =
        ha::EncodeBatchOpLogSnapshotDescriptor(descriptor);
    ASSERT_TRUE(store.UploadString(
        ha::BuildBatchOpLogSnapshotDescriptorKey(root, descriptor.snapshot_id),
        object_bytes.empty() ? pointer_bytes : object_bytes));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(latest
                              ? ha::BuildBatchOpLogSnapshotLatestKey(kCluster,
                                                                     source)
                              : ha::BuildBatchOpLogSnapshotFallbackKey(kCluster,
                                                                       source),
                          pointer_bytes));
}

// Re-uploads a mutated manifest and re-points the pointer at a descriptor that
// matches its new bytes.
void RepublishManifest(SnapshotObjectStore& store, HaKvBackend& backend,
                       const std::string& source, const SnapshotDraft& draft,
                       PublishedSnapshot& published, bool latest) {
    published.manifest_bytes =
        ha::EncodeBatchOpLogSnapshotManifest(published.manifest);
    ASSERT_TRUE(store.UploadString(published.manifest_key,
                                  published.manifest_bytes));
    PublishPointer(store, backend, source, draft.root, latest,
                   DescriptorFor(draft, published));
}

// Publishes a draft as a complete snapshot and points one pointer at it.
PublishedSnapshot PublishAndPoint(SnapshotObjectStore& store,
                                  HaKvBackend& backend,
                                  const SnapshotDraft& draft, bool latest,
                                  const std::string& source = {}) {
    PublishedSnapshot published = PublishSnapshot(store, draft);
    PublishPointer(store, backend, source, draft.root, latest,
                   DescriptorFor(draft, published));
    return published;
}

// Drops a published artifact, as if it disappeared between publication and
// restore.
void RemoveArtifact(const std::string& base_path, const std::string& key) {
    ASSERT_TRUE(std::filesystem::remove(std::filesystem::path(base_path) / key));
}

// Requires the restore to reject the snapshot and to leave no state behind.
void ExpectRejected(BatchOpLogSnapshotProvider& provider,
                    StandbyMetadataStore& metadata,
                    StandbySegmentRegistry& registry,
                    uint64_t minimum_snapshot_batch = 1) {
    const auto result = provider.RestoreBaseline(metadata, registry, nullptr,
                                                 minimum_snapshot_batch);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error());
    EXPECT_EQ(0u, metadata.GetKeyCount());
    EXPECT_TRUE(registry.GetAllSegments().empty());
}

// Runs one restore through a store with an injected failure and requires the
// classified error.
void ExpectStoreFailure(SnapshotObjectStore& inner, HaKvBackend& backend,
                        StandbyMetadataStore& metadata,
                        StandbySegmentRegistry& registry,
                        const std::function<void(FaultyObjectStore&)>& configure,
                        ErrorCode expected) {
    FaultyObjectStore faulty(inner);
    configure(faulty);
    BatchOpLogSnapshotProvider provider(kCluster, backend, faulty, kRoot);
    const auto result =
        provider.RestoreBaseline(metadata, registry, nullptr, 1);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(expected, result.error());
}

class BatchOpLogSnapshotProviderEdgeTest : public ::testing::Test {
   protected:
    void SetUp() override {
        HAMetricManager::instance().reset_snapshot_runtime(true);
        char pattern[] = "/tmp/mooncake-provider-edge-XXXXXX";
        const char* root = mkdtemp(pattern);
        ASSERT_NE(nullptr, root);
        root_ = root;
    }
    void TearDown() override { std::filesystem::remove_all(root_); }
    std::string root_;
};

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       LatestPointerWinsOverAnOlderFallback) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 2, 2);

    SnapshotDraft latest;
    latest.snapshot_id = "2-8";
    latest.batch_id = 2;
    latest.last_seq = 2;
    latest.view = 8;
    latest.created_at_ms = 2000;
    PublishAndPoint(store, backend, latest, /*latest=*/true);

    SnapshotDraft fallback;
    fallback.created_at_ms = 1000;
    PublishAndPoint(store, backend, fallback, /*latest=*/false);

    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;
    const auto result = provider.RestoreBaseline(metadata, registry);

    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(2u, result->last_included_batch_id);
    EXPECT_EQ(2u, result->last_included_seq);
    EXPECT_EQ(2u, result->last_applied_batch_id);
    EXPECT_EQ(8, result->producer_view_version);
    // The fallback pointer is never read once the latest snapshot restores.
    const auto runtime = HAMetricManager::instance().get_snapshot_runtime();
    EXPECT_EQ(2u, runtime.latest_batch);
    EXPECT_EQ(0u, runtime.fallback_batch);
    ASSERT_TRUE(runtime.latest_created_at_ms.has_value());
    EXPECT_EQ(2000, *runtime.latest_created_at_ms);
    EXPECT_FALSE(runtime.fallback_created_at_ms.has_value());
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest, DescriptorObjectDefectsAreRejected) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 1, 1);
    SnapshotDraft draft;
    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;

    // The pointer exists but its descriptor object was never published.
    const auto published = PublishSnapshot(store, draft);
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(ha::BuildBatchOpLogSnapshotLatestKey(kCluster),
                          ha::EncodeBatchOpLogSnapshotDescriptor(
                              DescriptorFor(draft, published))));
    ExpectRejected(provider, metadata, registry);

    // The descriptor object has a different length than the pointer bytes.
    auto descriptor = DescriptorFor(draft, published);
    descriptor.created_at_ms = 1000000;
    PublishPointer(store, backend, "", draft.root, /*latest=*/true,
                   DescriptorFor(draft, published),
                   ha::EncodeBatchOpLogSnapshotDescriptor(descriptor));
    ExpectRejected(provider, metadata, registry);

    // The descriptor object has the pointer's length but different bytes.
    descriptor.created_at_ms = 1001;
    PublishPointer(store, backend, "", draft.root, /*latest=*/true,
                   DescriptorFor(draft, published),
                   ha::EncodeBatchOpLogSnapshotDescriptor(descriptor));
    ExpectRejected(provider, metadata, registry);

    // Repairing the descriptor object makes the same snapshot restorable.
    PublishPointer(store, backend, "", draft.root, /*latest=*/true,
                   DescriptorFor(draft, published));
    const auto result = provider.RestoreBaseline(metadata, registry, nullptr, 1);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(1u, result->last_included_batch_id);
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       ManifestKeyOutsideTheSnapshotIsRejected) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 1, 1);
    SnapshotDraft draft;
    const auto published = PublishSnapshot(store, draft);
    auto descriptor = DescriptorFor(draft, published);
    descriptor.manifest_key =
        ha::BuildBatchOpLogSnapshotManifestKey(draft.root, "2-8");
    PublishPointer(store, backend, "", draft.root, /*latest=*/true, descriptor);

    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;
    ExpectRejected(provider, metadata, registry);
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest, ManifestDefectsAreRejected) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 1, 1);
    SnapshotDraft draft;
    const auto published = PublishSnapshot(store, draft);
    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;

    // The descriptor claims a manifest size the object does not have.
    auto descriptor = DescriptorFor(draft, published);
    descriptor.manifest_size += 1;
    PublishPointer(store, backend, "", draft.root, /*latest=*/true, descriptor);
    ExpectRejected(provider, metadata, registry);

    // The descriptor claims a CRC the manifest bytes do not have.
    descriptor = DescriptorFor(draft, published);
    descriptor.manifest_crc32c ^= 0x1u;
    PublishPointer(store, backend, "", draft.root, /*latest=*/true, descriptor);
    ExpectRejected(provider, metadata, registry);

    // The manifest object holds a JSON document that is not a manifest.
    const std::string not_a_manifest = "{}";
    ASSERT_TRUE(store.UploadString(published.manifest_key, not_a_manifest));
    descriptor = DescriptorFor(draft, published);
    descriptor.manifest_size = not_a_manifest.size();
    descriptor.manifest_crc32c =
        Crc32cValue(not_a_manifest.data(), not_a_manifest.size());
    PublishPointer(store, backend, "", draft.root, /*latest=*/true, descriptor);
    ExpectRejected(provider, metadata, registry);
    ASSERT_TRUE(store.UploadString(published.manifest_key,
                                  published.manifest_bytes));

    // The descriptor and the manifest disagree about the producer view.
    descriptor = DescriptorFor(draft, published);
    descriptor.producer_view_version = 8;
    PublishPointer(store, backend, "", draft.root, /*latest=*/true, descriptor);
    ExpectRejected(provider, metadata, registry);

    // ... and about the sequence cursor.
    descriptor = DescriptorFor(draft, published);
    descriptor.last_included_seq = 2;
    PublishPointer(store, backend, "", draft.root, /*latest=*/true, descriptor);
    ExpectRejected(provider, metadata, registry);

    // The unmodified snapshot restores.
    PublishPointer(store, backend, "", draft.root, /*latest=*/true,
                   DescriptorFor(draft, published));
    const auto result = provider.RestoreBaseline(metadata, registry, nullptr, 1);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(7, result->producer_view_version);
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest, SegmentsDefectsAreRejected) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 1, 1);
    SnapshotDraft draft;
    draft.segments = {{.segment_name = "segment-1",
                       .transport_endpoint = "127.0.0.1:10001",
                       .capacity = 4096,
                       .is_memory_segment = true,
                       .file_path = ""}};
    auto published = PublishSnapshot(store, draft);
    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;

    // The manifest points at a segments object outside the snapshot.
    published.manifest.segments.key =
        ha::BuildBatchOpLogSnapshotSegmentsKey(draft.root, "2-8");
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);
    published.manifest.segments.key = published.segments_key;

    // The segments object is gone.
    RemoveArtifact(root_, published.segments_key);
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);

    // The segments object was replaced by different bytes of the same length.
    auto corrupt = published.segments_bytes;
    corrupt.back() ^= 0xFF;
    ASSERT_TRUE(store.UploadBuffer(published.segments_key, corrupt));
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);

    // The segments object verifies but cannot be decoded.
    auto truncated = published.segments_bytes;
    truncated.pop_back();
    ASSERT_TRUE(store.UploadBuffer(published.segments_key, truncated));
    published.manifest.segments =
        DescribeObject(published.segments_key, truncated);
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);

    // The unmodified snapshot restores its registry.
    ASSERT_TRUE(store.UploadBuffer(published.segments_key,
                                  published.segments_bytes));
    published.manifest.segments =
        DescribeObject(published.segments_key, published.segments_bytes);
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    const auto result = provider.RestoreBaseline(metadata, registry, nullptr, 1);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(1u, registry.GetAllSegments().size());
    EXPECT_TRUE(registry.HasSegment("127.0.0.1:10001"));
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest, InvalidSegmentRegistryIsRejected) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 1, 1);
    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;

    // Two segments share one transport endpoint.
    SnapshotDraft duplicate;
    duplicate.segments = {{.segment_name = "segment-1",
                           .transport_endpoint = "127.0.0.1:10001",
                           .capacity = 1,
                           .is_memory_segment = true,
                           .file_path = ""},
                          {.segment_name = "segment-2",
                           .transport_endpoint = "127.0.0.1:10001",
                           .capacity = 2,
                           .is_memory_segment = true,
                           .file_path = ""}};
    PublishAndPoint(store, backend, duplicate, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);

    // A segment has no transport endpoint.
    SnapshotDraft empty_endpoint;
    empty_endpoint.segments = {{.segment_name = "segment-1",
                                .transport_endpoint = "",
                                .capacity = 1,
                                .is_memory_segment = true,
                                .file_path = ""}};
    PublishAndPoint(store, backend, empty_endpoint, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest, ObjectChunkDefectsAreRejected) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 1, 1);
    SnapshotDraft draft;
    draft.chunks = {{MakeEntry("tenant-a", "key-1", {3})},
                    {MakeEntry("tenant-b", "key-2", {4})}};
    auto published = PublishSnapshot(store, draft);
    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;

    // The manifest skips chunk index zero.
    published.manifest.object_chunks[0].chunk_index = 1;
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);
    published.manifest.object_chunks[0].chunk_index = 0;

    // The manifest points the first chunk at another chunk object.
    published.manifest.object_chunks[0].key = published.chunk_keys[1];
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);
    published.manifest.object_chunks[0].key = published.chunk_keys[0];

    // The first chunk object is gone.
    RemoveArtifact(root_, published.chunk_keys[0]);
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);

    // The first chunk object was replaced by different bytes of the same
    // length.
    auto corrupt = published.chunk_bytes[0];
    corrupt.back() ^= 0xFF;
    ASSERT_TRUE(store.UploadBuffer(published.chunk_keys[0], corrupt));
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);

    // The manifest promises more objects than the chunk carries.
    ASSERT_TRUE(
        store.UploadBuffer(published.chunk_keys[0], published.chunk_bytes[0]));
    published.manifest.object_chunks[0].object_count = 2;
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);
    published.manifest.object_chunks[0].object_count = 1;

    // The unmodified snapshot restores both chunks.
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    const auto result = provider.RestoreBaseline(metadata, registry, nullptr, 1);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(2u, metadata.GetKeyCount());
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest, InvalidChunkEntriesAreRejected) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 1, 1);
    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;

    // An entry without a key.
    SnapshotDraft empty_key;
    empty_key.chunks = {{MakeEntry("tenant-a", "")}};
    PublishAndPoint(store, backend, empty_key, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);

    // An entry whose tenant id is reserved.
    SnapshotDraft invalid_tenant;
    invalid_tenant.chunks = {{MakeEntry("_reserved", "key-1")}};
    PublishAndPoint(store, backend, invalid_tenant, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);

    // An entry with a replica id of zero.
    SnapshotDraft zero_replica;
    zero_replica.chunks = {{MakeEntry("tenant-a", "key-1", {0})}};
    PublishAndPoint(store, backend, zero_replica, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);

    // An entry that repeats a replica id.
    SnapshotDraft duplicate_replica;
    duplicate_replica.chunks = {{MakeEntry("tenant-a", "key-1", {5, 5})}};
    PublishAndPoint(store, backend, duplicate_replica, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);

    // Two entries that claim the same tenant and key.
    SnapshotDraft duplicate_key;
    duplicate_key.chunks = {{MakeEntry("tenant-a", "key-1", {5}),
                             MakeEntry("tenant-a", "key-1", {6})}};
    PublishAndPoint(store, backend, duplicate_key, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest, ReservedReplicaIdIsRejected) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 1, 1);
    SnapshotDraft draft;
    draft.chunks = {
        {MakeEntry("tenant-a", "key-1", {std::numeric_limits<ReplicaID>::max()})}};
    PublishAndPoint(store, backend, draft, /*latest=*/true);

    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;
    // The entry passes the per-entry check and only the final replica-id sweep
    // rejects the restored metadata.
    ExpectRejected(provider, metadata, registry);
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       ObjectStorageSectionDefectsAreRejected) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 1, 1);
    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;

    SnapshotDraft draft;
    draft.schema_version = ha::kBatchOpLogObjectSnapshotSchemaVersion;
    draft.snapshot_format = ha::kBatchOpLogObjectSnapshotFormat;
    draft.weights = WeightMetadataSnapshot{};
    const ObjectReplicaTarget target{.provider = "s3",
                                    .endpoint = "https://s3.example",
                                    .bucket = "bucket",
                                    .region = "us-east-1",
                                    .prefix = "prefix"};
    draft.objects = ObjectReplicaSnapshot{.target = target, .records = {}};
    auto published = PublishAndPoint(store, backend, draft, /*latest=*/true);
    const std::string objects_key =
        ha::BuildBatchOpLogSnapshotObjectStorageKey(draft.root,
                                                   draft.snapshot_id);

    // The manifest points at an object storage section outside the snapshot.
    published.manifest.object_storage->key =
        ha::BuildBatchOpLogSnapshotObjectStorageKey(draft.root, "2-8");
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);
    published.manifest.object_storage->key = objects_key;

    // The section verifies but cannot be decoded.
    auto truncated =
        struct_pack::serialize<std::vector<uint8_t>>(*draft.objects);
    truncated.pop_back();
    ASSERT_TRUE(store.UploadBuffer(objects_key, truncated));
    published.manifest.object_storage = DescribeObject(objects_key, truncated);
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);

    // The section decodes into a snapshot the metadata store rejects.
    ObjectReplicaSnapshot invalid;
    invalid.target = ObjectReplicaTarget{.provider = "gcs",
                                         .endpoint = "https://gcs.example",
                                         .bucket = "bucket",
                                         .region = "us-east-1",
                                         .prefix = "prefix"};
    const auto invalid_bytes =
        struct_pack::serialize<std::vector<uint8_t>>(invalid);
    ASSERT_TRUE(store.UploadBuffer(objects_key, invalid_bytes));
    published.manifest.object_storage =
        DescribeObject(objects_key, invalid_bytes);
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       WeightMetadataSectionDefectsAreRejected) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 1, 1);
    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;

    SnapshotDraft draft;
    draft.schema_version = ha::kBatchOpLogWeightSnapshotSchemaVersion;
    draft.snapshot_format = ha::kBatchOpLogWeightSnapshotFormat;
    draft.weights = WeightMetadataSnapshot{};
    auto published = PublishAndPoint(store, backend, draft, /*latest=*/true);
    const std::string weights_key =
        ha::BuildBatchOpLogSnapshotWeightMetadataKey(draft.root,
                                                     draft.snapshot_id);

    // The manifest points at a weight section outside the snapshot.
    published.manifest.weight_metadata->key =
        ha::BuildBatchOpLogSnapshotWeightMetadataKey(draft.root, "2-8");
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);
    published.manifest.weight_metadata->key = weights_key;

    // The section verifies but cannot be decoded.
    auto truncated = EncodeBatchOpLogSnapshotWeightMetadata(*draft.weights);
    truncated.pop_back();
    ASSERT_TRUE(store.UploadBuffer(weights_key, truncated));
    published.manifest.weight_metadata = DescribeObject(weights_key, truncated);
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);

    // The section decodes into a snapshot the metadata store rejects.
    WeightMetadataSnapshot invalid;
    invalid.next_lease_id = 0;
    const auto invalid_bytes =
        EncodeBatchOpLogSnapshotWeightMetadata(invalid);
    ASSERT_TRUE(store.UploadBuffer(weights_key, invalid_bytes));
    published.manifest.weight_metadata =
        DescribeObject(weights_key, invalid_bytes);
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest, VSegmentSectionDefectsAreRejected) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 1, 1);
    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;

    SnapshotDraft draft;
    draft.schema_version = ha::kBatchOpLogVSegmentSnapshotSchemaVersion;
    draft.snapshot_format = ha::kBatchOpLogVSegmentSnapshotFormat;
    vsegment::PartitionVSegmentSnapshot partition;
    partition.partition_id = "partition-a";
    partition.metadata_revision = 2;
    draft.vsegments = {partition};
    auto published = PublishAndPoint(store, backend, draft, /*latest=*/true);
    const std::string vsegments_key =
        ha::BuildBatchOpLogSnapshotVSegmentPartitionsKey(draft.root,
                                                         draft.snapshot_id);

    // The manifest points at a vsegment section outside the snapshot.
    published.manifest.vsegment_partitions->key =
        ha::BuildBatchOpLogSnapshotVSegmentPartitionsKey(draft.root, "2-8");
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);
    published.manifest.vsegment_partitions->key = vsegments_key;

    // The section verifies but cannot be decoded.
    auto truncated =
        EncodeBatchOpLogSnapshotVSegmentPartitions(draft.vsegments);
    truncated.pop_back();
    ASSERT_TRUE(store.UploadBuffer(vsegments_key, truncated));
    published.manifest.vsegment_partitions =
        DescribeObject(vsegments_key, truncated);
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);

    // A partition without an id.
    draft.vsegments[0].partition_id.clear();
    PublishAndPoint(store, backend, draft, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);

    // Two partitions that claim the same id.
    draft.vsegments = {partition, partition};
    PublishAndPoint(store, backend, draft, /*latest=*/true);
    ExpectRejected(provider, metadata, registry);
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       RestoresEveryManifestSectionAndReplaysTheSuffix) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 2, 2);
    PutBatch(backend,
             MakeBatch(2, 2, OpType::PUT_END, "tenant-b", "replayed",
                       struct_pack::serialize<std::string>(MetadataPayload{})));

    SnapshotDraft draft;
    draft.schema_version = ha::kBatchOpLogVSegmentSnapshotSchemaVersion;
    draft.snapshot_format = ha::kBatchOpLogVSegmentSnapshotFormat;
    draft.segments = {
        {.segment_name = "segment-1",
         .transport_endpoint = "127.0.0.1:10001",
         .capacity = 4096,
         .is_memory_segment = true,
         .file_path = ""},
        {.segment_name = "segment-2",
         .transport_endpoint = "127.0.0.1:10002",
         .capacity = 8192,
         .is_memory_segment = false,
         .file_path = "/tmp/segment-2"}};
    draft.chunks = {{MakeEntry("tenant-a", "key-1", {3}),
                     MakeEntry("tenant-b", "key-2", {4})}};
    WeightMetadataSnapshot weights;
    weights.next_lease_id = 5;
    draft.weights = weights;
    const ObjectReplicaTarget target{.provider = "s3",
                                    .endpoint = "https://s3.example",
                                    .bucket = "bucket",
                                    .region = "us-east-1",
                                    .prefix = "prefix"};
    ObjectUploadRecord upload;
    upload.target = target;
    upload.tenant_id = "tenant-a";
    upload.key = "key-1";
    upload.writer = {1, 2};
    upload.replica_id = 9;
    upload.object = {.object_key = "objects/9", .object_size = 128};
    upload.phase = ObjectUploadPhase::AUTHORIZED;
    draft.objects = ObjectReplicaSnapshot{.target = target, .records = {upload}};
    vsegment::PartitionVSegmentSnapshot second;
    second.partition_id = "partition-b";
    second.metadata_revision = 4;
    vsegment::PartitionVSegmentSnapshot first;
    first.partition_id = "partition-a";
    first.metadata_revision = 2;
    draft.vsegments = {second, first};

    const auto published =
        PublishAndPoint(store, backend, draft, /*latest=*/true);
    const auto descriptor = DescriptorFor(draft, published);
    const std::string pointer_bytes =
        ha::EncodeBatchOpLogSnapshotDescriptor(descriptor);

    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;
    OpLogApplier applier(&metadata, kCluster);
    const auto result =
        provider.RestoreBaseline(metadata, registry, &applier, 1);

    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(1u, result->last_included_seq);
    EXPECT_EQ(1u, result->last_included_batch_id);
    EXPECT_EQ(2u, result->last_applied_seq);
    EXPECT_EQ(2u, result->last_applied_batch_id);
    EXPECT_EQ(7, result->producer_view_version);
    EXPECT_EQ(9u, result->max_replica_id);

    // The chunk objects plus the entry replayed from the suffix.
    EXPECT_EQ(3u, metadata.GetKeyCount());
    EXPECT_TRUE(metadata.Exists("tenant-a", "key-1"));
    EXPECT_TRUE(metadata.Exists("tenant-b", "key-2"));
    EXPECT_TRUE(metadata.Exists("tenant-b", "replayed"));

    // The segment registry is copied out of the applier.
    EXPECT_EQ(2u, registry.GetAllSegments().size());
    EXPECT_TRUE(registry.HasSegment("127.0.0.1:10001"));
    EXPECT_TRUE(registry.HasSegment("127.0.0.1:10002"));

    // The optional sections were applied.
    EXPECT_EQ(5u, metadata.SnapshotWeightMetadata().next_lease_id);
    ASSERT_TRUE(metadata.HasObjectReplicaState());
    EXPECT_EQ(1u, metadata.SnapshotObjectReplicas().records.size());

    // Partitions are exported in partition-id order.
    ASSERT_EQ(2u, result->vsegment_partitions.size());
    EXPECT_EQ("partition-a", result->vsegment_partitions[0].partition_id);
    EXPECT_EQ(2u, result->vsegment_partitions[0].metadata_revision);
    EXPECT_EQ("partition-b", result->vsegment_partitions[1].partition_id);
    EXPECT_EQ(4u, result->vsegment_partitions[1].metadata_revision);

    // Metrics account for every artifact of the snapshot.
    const auto runtime = HAMetricManager::instance().get_snapshot_runtime();
    const auto& manifest = published.manifest;
    EXPECT_EQ(1u, runtime.chunk_count);
    EXPECT_EQ(manifest.object_chunks[0].stored_size, runtime.chunk_bytes);
    EXPECT_EQ(1u, runtime.suffix_batches);
    EXPECT_EQ(2u, runtime.durable_batch);
    EXPECT_EQ(manifest.object_chunks[0].stored_size +
                  manifest.segments.stored_size +
                  manifest.weight_metadata->stored_size +
                  manifest.object_storage->stored_size +
                  manifest.vsegment_partitions->stored_size +
                  published.manifest_bytes.size() + pointer_bytes.size(),
              runtime.snapshot_bytes);
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       ReplaysVSegmentStateRecordsOntoTheSnapshot) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 3, 3);

    SnapshotDraft draft;
    draft.schema_version = ha::kBatchOpLogVSegmentSnapshotSchemaVersion;
    draft.snapshot_format = ha::kBatchOpLogVSegmentSnapshotFormat;
    vsegment::PartitionVSegmentSnapshot base;
    base.partition_id = "partition-a";
    base.route_epoch = 2;
    base.metadata_revision = 2;
    draft.vsegments = {base};
    PublishAndPoint(store, backend, draft, /*latest=*/true);

    // A full checkpoint for a partition the snapshot does not know yet.
    vsegment::VSegmentOpLogRecord fresh;
    fresh.partition_id = "partition-b";
    fresh.route_epoch = 3;
    fresh.metadata_revision = 1;
    fresh.mutation = "upsert";
    fresh.full_state = true;
    fresh.state.partition_id = "partition-b";
    fresh.state.route_epoch = 3;
    fresh.state.metadata_revision = 1;
    fresh.state.config_generation = 5;
    std::string fresh_payload;
    struct_json::to_json(fresh, fresh_payload);
    PutBatch(backend, MakeBatch(2, 2, OpType::VSEGMENT_STATE, "default",
                                "partition-b", fresh_payload));

    // The next revision of a partition the snapshot already carries.
    vsegment::VSegmentOpLogRecord advanced;
    advanced.partition_id = "partition-a";
    advanced.route_epoch = 4;
    advanced.metadata_revision = 3;
    advanced.mutation = "upsert";
    advanced.full_state = true;
    advanced.state.partition_id = "partition-a";
    advanced.state.route_epoch = 4;
    advanced.state.metadata_revision = 3;
    std::string advanced_payload;
    struct_json::to_json(advanced, advanced_payload);
    PutBatch(backend, MakeBatch(3, 3, OpType::VSEGMENT_STATE, "default",
                                "partition-a", advanced_payload));

    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;
    OpLogApplier applier(&metadata, kCluster);
    const auto result =
        provider.RestoreBaseline(metadata, registry, &applier, 1);

    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(3u, result->last_applied_seq);
    ASSERT_EQ(2u, result->vsegment_partitions.size());
    EXPECT_EQ("partition-a", result->vsegment_partitions[0].partition_id);
    EXPECT_EQ(3u, result->vsegment_partitions[0].metadata_revision);
    EXPECT_EQ(4u, result->vsegment_partitions[0].route_epoch);
    EXPECT_EQ("partition-b", result->vsegment_partitions[1].partition_id);
    EXPECT_EQ(1u, result->vsegment_partitions[1].metadata_revision);
    EXPECT_EQ(5u, result->vsegment_partitions[1].config_generation);

    // The provider removed its replay handler before returning, so the
    // caller's applier no longer accepts vsegment records.
    OpLogEntry rejected;
    rejected.sequence_id = applier.GetExpectedSequenceId();
    rejected.op_type = OpType::VSEGMENT_STATE;
    rejected.object_key = "partition-a";
    rejected.payload = advanced_payload;
    rejected.checksum = ComputeOpLogChecksum(rejected.payload);
    EXPECT_FALSE(applier.ApplyOpLogEntry(rejected));
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       RejectsVSegmentStateRecordsThatCannotBeReplayed) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 2, 2);
    PutBatch(backend, MakeBatch(2, 2, OpType::VSEGMENT_STATE, "default",
                                "partition-a", "not-json"));
    SnapshotDraft draft;
    PublishAndPoint(store, backend, draft, /*latest=*/true);

    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;
    ExpectRejected(provider, metadata, registry);
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest, MinimumBatchGatesThePointers) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 2, 2);
    SnapshotDraft latest;
    latest.snapshot_id = "2-8";
    latest.batch_id = 2;
    latest.last_seq = 2;
    latest.view = 8;
    PublishAndPoint(store, backend, latest, /*latest=*/true);
    SnapshotDraft fallback;
    PublishAndPoint(store, backend, fallback, /*latest=*/false);

    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;

    // Both pointers are below the requested minimum.
    auto result = provider.RestoreBaseline(metadata, registry, nullptr, 3);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error());
    auto runtime = HAMetricManager::instance().get_snapshot_runtime();
    EXPECT_EQ(2u, runtime.latest_batch);
    EXPECT_EQ(1u, runtime.fallback_batch);

    // A minimum equal to the pointer batch still restores it.
    result = provider.RestoreBaseline(metadata, registry, nullptr, 2);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(2u, result->last_included_batch_id);

    // A compaction floor above both pointers gates them the same way.
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(ha::BuildBatchOpLogSnapshotCompactionFloorKey(kCluster),
                          "5"));
    result = provider.RestoreBaseline(metadata, registry);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error());
    runtime = HAMetricManager::instance().get_snapshot_runtime();
    EXPECT_EQ(5u, runtime.compaction_floor);
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       FallsBackToCompleteHistoryWhenTheSnapshotIsInvalid) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    PutBatch(backend,
             MakeBatch(1, 1, OpType::PUT_END, "tenant", "key-1",
                       struct_pack::serialize<std::string>(MetadataPayload{})));
    PutBatch(backend,
             MakeBatch(2, 2, OpType::PUT_END, "tenant", "key-2",
                       struct_pack::serialize<std::string>(MetadataPayload{})));
    SeedDurablePrefix(backend, 2, 2);

    // The latest pointer decodes but its manifest does not verify.
    SnapshotDraft draft;
    draft.snapshot_id = "2-8";
    draft.batch_id = 2;
    draft.last_seq = 2;
    const auto published = PublishSnapshot(store, draft);
    auto descriptor = DescriptorFor(draft, published);
    descriptor.manifest_crc32c ^= 0x1u;
    PublishPointer(store, backend, "", draft.root, /*latest=*/true, descriptor);

    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;
    OpLogApplier applier(&metadata, kCluster);
    const auto result = provider.RestoreBaseline(metadata, registry, &applier);

    ASSERT_TRUE(result.has_value());
    // The full replay reports the durable prefix it reached as both cursors.
    EXPECT_EQ(2u, result->last_included_seq);
    EXPECT_EQ(2u, result->last_included_batch_id);
    EXPECT_EQ(2u, result->last_applied_seq);
    EXPECT_EQ(2u, result->last_applied_batch_id);
    EXPECT_EQ(0, result->producer_view_version);
    EXPECT_EQ(0u, result->max_replica_id);
    EXPECT_TRUE(result->vsegment_partitions.empty());
    EXPECT_EQ(2u, metadata.GetKeyCount());
    EXPECT_TRUE(metadata.Exists("tenant", "key-1"));
    EXPECT_TRUE(metadata.Exists("tenant", "key-2"));
    EXPECT_EQ(3u, applier.GetExpectedSequenceId());
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       FullReplayFailureReportsTheReplayError) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;

    // Batch 1 is missing below the durable prefix.
    PutBatch(backend, MakeBatch(2, 2, OpType::REMOVE, "default", "missing"));
    SeedDurablePrefix(backend, 2, 2);
    auto result = provider.RestoreBaseline(metadata, registry);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error());
    EXPECT_EQ(0u, metadata.GetKeyCount());
    EXPECT_TRUE(registry.GetAllSegments().empty());

    // Batch 1 exists but cannot be decoded.
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey(kCluster, 1), "not-json"));
    result = provider.RestoreBaseline(metadata, registry);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, result.error());
    EXPECT_EQ(0u, metadata.GetKeyCount());
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       FullReplayPrefersAnInfrastructureError) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    // The latest pointer cannot be read and the history has a gap.
    backend.fail_get_key = ha::BuildBatchOpLogSnapshotLatestKey(kCluster);
    PutBatch(backend, MakeBatch(2, 2, OpType::REMOVE, "default", "missing"));
    SeedDurablePrefix(backend, 2, 2);

    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;
    const auto result = provider.RestoreBaseline(metadata, registry);

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, result.error());
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       MinimumAboveThePointersPrefersAnInfrastructureError) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    backend.fail_get_key = ha::BuildBatchOpLogSnapshotLatestKey(kCluster);

    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;
    const auto result = provider.RestoreBaseline(metadata, registry, nullptr, 1);

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, result.error());
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest, CompactionFloorFailuresAreFatal) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 1, 1);
    SnapshotDraft draft;
    PublishAndPoint(store, backend, draft, /*latest=*/true);
    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;
    const std::string floor_key =
        ha::BuildBatchOpLogSnapshotCompactionFloorKey(kCluster);

    // The floor cannot be read.
    backend.fail_get_key = floor_key;
    auto result = provider.RestoreBaseline(metadata, registry);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, result.error());
    backend.fail_get_key.clear();

    // The floor is not a number.
    ASSERT_EQ(ErrorCode::OK, backend.Put(floor_key, "not-a-number"));
    result = provider.RestoreBaseline(metadata, registry);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error());
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest, RejectsInvalidClusterAndRoot) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;

    BatchOpLogSnapshotProvider empty_root(kCluster, backend, store, "");
    auto result = empty_root.RestoreBaseline(metadata, registry);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, result.error());

    BatchOpLogSnapshotProvider bad_cluster("cluster/A", backend, store, kRoot);
    result = bad_cluster.RestoreBaseline(metadata, registry);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, result.error());

    BatchOpLogSnapshotProvider empty_cluster("", backend, store, kRoot);
    result = empty_cluster.RestoreBaseline(metadata, registry);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, result.error());

    // A trailing slash is normalized away and the cluster stays usable.
    BatchOpLogSnapshotProvider trailing_slash("clusterA/", backend, store,
                                              kRoot);
    result = trailing_slash.RestoreBaseline(metadata, registry);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(0u, result->last_applied_seq);
    std::string prefix;
    EXPECT_EQ(ErrorCode::OK,
              backend.Get(BuildDurablePrefixKey(kCluster), prefix));
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       CancelsBeforeAndInsideThePointerAttempt) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 1, 1);
    SnapshotDraft draft;
    PublishAndPoint(store, backend, draft, /*latest=*/true);
    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;

    // The second check (the store loop) cancels before the attempt starts.
    int calls = 0;
    auto result = provider.RestoreBaseline(metadata, registry, nullptr, 1,
                                           [&calls] { return ++calls >= 2; });
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED, result.error());

    // The third check (the attempt entry) cancels after the pointer was read.
    calls = 0;
    result = provider.RestoreBaseline(metadata, registry, nullptr, 1,
                                      [&calls] { return ++calls >= 3; });
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED, result.error());

    // Without cancellation the same snapshot restores.
    result = provider.RestoreBaseline(metadata, registry, nullptr, 1);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(1u, result->last_included_batch_id);
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       CancelsDuringChunkRestoreAndSuffixReplay) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 2, 2);
    PutBatch(backend,
             MakeBatch(2, 2, OpType::PUT_END, "tenant-b", "replayed",
                       struct_pack::serialize<std::string>(MetadataPayload{})));
    SnapshotDraft draft;
    draft.chunks = {{MakeEntry("tenant-a", "key-1", {3}),
                     MakeEntry("tenant-a", "key-2", {4})}};
    PublishAndPoint(store, backend, draft, /*latest=*/true);
    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;

    // Cancelling once the applier has been recovered stops before the first
    // chunk is read.
    {
        OpLogApplier applier(&metadata, kCluster);
        bool tripped = false;
        const auto result = provider.RestoreBaseline(
            metadata, registry, &applier, 1, [&] {
                if (!tripped && applier.GetExpectedSequenceId() > 1) {
                    tripped = true;
                }
                return tripped;
            });
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED, result.error());
        EXPECT_EQ(1u, applier.GetExpectedSequenceId());
    }

    // Cancelling after the first object was restored stops inside the chunk.
    {
        bool tripped = false;
        const auto result = provider.RestoreBaseline(
            metadata, registry, nullptr, 1, [&] {
                if (!tripped && metadata.GetKeyCount() >= 1) tripped = true;
                return tripped;
            });
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED, result.error());
        EXPECT_EQ(0u, metadata.GetKeyCount());
    }

    // An empty snapshot has no chunk loop. Cancel before the suffix can be
    // applied: the latest-pointer, member-store and RestorePointer checks all
    // precede the suffix replay loop, so the third check is guaranteed to
    // fire before RestoreBaseline can return a successful restore (a complete
    // suffix is applied in a single poll with no later check).
    SnapshotDraft replay_only;
    PublishAndPoint(store, backend, replay_only, /*latest=*/true);
    {
        int calls = 0;
        const auto result = provider.RestoreBaseline(
            metadata, registry, nullptr, 1, [&calls] { return ++calls >= 3; });
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED, result.error());
        EXPECT_EQ(0u, metadata.GetKeyCount());
    }
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       InvalidatesTheSuppliedApplierAfterAFailedAttempt) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 1, 1);
    SnapshotDraft draft;
    draft.segments = {{.segment_name = "segment-1",
                       .transport_endpoint = "127.0.0.1:10001",
                       .capacity = 4096,
                       .is_memory_segment = true,
                       .file_path = ""}};
    draft.chunks = {{MakeEntry("tenant-a", "key-1", {3})},
                    {MakeEntry("tenant-b", "key-2", {4})}};
    auto published = PublishSnapshot(store, draft);
    // The attempt fails after the applier loaded the baseline registry.
    published.manifest.object_chunks[0].key = published.chunk_keys[1];
    RepublishManifest(store, backend, "", draft, published, /*latest=*/true);

    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;
    OpLogApplier applier(&metadata, kCluster);
    const auto result =
        provider.RestoreBaseline(metadata, registry, &applier, 1);

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error());
    EXPECT_EQ(1u, applier.GetExpectedSequenceId());
    EXPECT_TRUE(applier.GetSegmentRegistry().GetAllSegments().empty());
    EXPECT_TRUE(registry.GetAllSegments().empty());
    EXPECT_EQ(0u, metadata.GetKeyCount());
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       WaitsForASerializableSuffixUntilCancelled) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    // Batch 2 is missing below durable prefix 3, so a serializable read of the
    // suffix waits for the gap to close instead of failing.
    PutBatch(backend, MakeBatch(3, 3, OpType::REMOVE, "default", "missing"),
             kSource);
    SeedDurablePrefix(backend, 3, 3, kSource);

    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot,
                                        kSource);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;
    // Checks: latest pointer, fallback pointer, after the loop, the full
    // replay, the first replay iteration, then the second iteration.
    int calls = 0;
    const auto result = provider.RestoreBaseline(
        metadata, registry, nullptr, 0, [&calls] { return ++calls >= 6; });

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED, result.error());
    EXPECT_GE(backend.range_calls, 1u);
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       DurablePrefixInitializationFailures) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;

    // A zero durable prefix cannot coexist with batch records.
    SeedDurablePrefix(backend, 0, 0);
    PutBatch(backend, MakeBatch(1, 1, OpType::REMOVE, "default", "missing"));
    auto result = provider.RestoreBaseline(metadata, registry);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, result.error());

    // The durable prefix cannot be read.
    EmptyBackend unreadable;
    unreadable.fail_get_key = BuildDurablePrefixKey(kCluster);
    BatchOpLogSnapshotProvider unreadable_provider(kCluster, unreadable, store,
                                                   kRoot);
    result = unreadable_provider.RestoreBaseline(metadata, registry);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, result.error());
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       SnapshotBaselineBeyondTheSequenceSpaceIsRejected) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SnapshotDraft draft;
    draft.snapshot_id = "18446744073709551615-1";
    draft.batch_id = std::numeric_limits<uint64_t>::max();
    draft.last_seq = std::numeric_limits<uint64_t>::max();
    PublishAndPoint(store, backend, draft, /*latest=*/true);

    BatchOpLogSnapshotProvider provider(kCluster, backend, store, kRoot);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;
    OpLogApplier applier(&metadata, kCluster);
    const auto result =
        provider.RestoreBaseline(metadata, registry, &applier, 1);

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error());
    EXPECT_EQ(1u, applier.GetExpectedSequenceId());
}

TEST_F(BatchOpLogSnapshotProviderEdgeTest,
       StoreFailuresAreClassifiedAsInvalidOrInfrastructure) {
    LocalFileSnapshotObjectStore store(root_);
    EmptyBackend backend;
    SeedDurablePrefix(backend, 1, 1);
    SnapshotDraft draft;
    const auto published =
        PublishAndPoint(store, backend, draft, /*latest=*/true);
    StandbyMetadataStore metadata;
    StandbySegmentRegistry registry;

    // An unreadable manifest is an infrastructure failure, not a bad snapshot.
    ExpectStoreFailure(
        store, backend, metadata, registry,
        [&](FaultyObjectStore& faulty) {
            faulty.fail_inspect_key = published.manifest_key;
        },
        ErrorCode::ETCD_OPERATION_ERROR);

    // The same holds for the descriptor object.
    ExpectStoreFailure(
        store, backend, metadata, registry,
        [&](FaultyObjectStore& faulty) {
            faulty.fail_inspect_key = published.descriptor_key;
        },
        ErrorCode::ETCD_OPERATION_ERROR);

    // A download that reports a missing object is an invalid snapshot.
    ExpectStoreFailure(
        store, backend, metadata, registry,
        [&](FaultyObjectStore& faulty) {
            faulty.fail_download_key = published.segments_key;
            faulty.download_error = "File not found: injected";
        },
        ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);

    // A download that fails for any other reason is an infrastructure failure.
    ExpectStoreFailure(
        store, backend, metadata, registry,
        [&](FaultyObjectStore& faulty) {
            faulty.fail_download_key = published.segments_key;
        },
        ErrorCode::ETCD_OPERATION_ERROR);

    // The descriptor object download is classified the same way.
    ExpectStoreFailure(
        store, backend, metadata, registry,
        [&](FaultyObjectStore& faulty) {
            faulty.fail_download_key = published.descriptor_key;
            faulty.download_error = "File not found: injected";
        },
        ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    ExpectStoreFailure(
        store, backend, metadata, registry,
        [&](FaultyObjectStore& faulty) {
            faulty.fail_download_key = published.descriptor_key;
        },
        ErrorCode::ETCD_OPERATION_ERROR);

    // A backend-verified CRC that disagrees with the descriptor is invalid.
    ExpectStoreFailure(
        store, backend, metadata, registry,
        [&](FaultyObjectStore& faulty) {
            faulty.verified_crc_key = published.manifest_key;
            faulty.verified_crc = 0x1u;
        },
        ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);

    // A backend-verified CRC that agrees lets the restore continue.
    {
        FaultyObjectStore faulty(store);
        faulty.verified_crc_key = published.manifest_key;
        faulty.verified_crc = Crc32cValue(published.manifest_bytes.data(),
                                          published.manifest_bytes.size());
        BatchOpLogSnapshotProvider provider(kCluster, backend, faulty, kRoot);
        const auto result =
            provider.RestoreBaseline(metadata, registry, nullptr, 1);
        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(1u, result->last_included_batch_id);
    }
}

}  // namespace
}  // namespace mooncake::test
