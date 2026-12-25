// Edge coverage for BatchOpLogSnapshotWriter: argument validation, chunk
// boundaries, the optional manifest sections, every cancellation checkpoint,
// upload/verification failures and the published descriptor fields.
//
// Everything runs against an in-memory object store and, for the
// HotStandbyService entry point, an in-memory KV backend: no etcd, no
// network, no Transfer Engine and no master process.

#include "ha_metric_manager.h"
#include "ha/snapshot/batch_oplog/writer.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ylt/struct_pack.hpp>

#include "crc32c.h"
#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_types.h"
#include "ha/oplog/oplog_types.h"
#include "ha/snapshot/batch_oplog/codec.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha/standby_metadata_store.h"
#include "hot_standby_service.h"
#include "metadata_store.h"
#include "storage/distributed/object_replica_state.h"
#include "types.h"
#include "vsegment/vsegment_manager.h"
#include "weight_management.h"

namespace mooncake::test {

namespace {

// Faults are scoped to one artifact key so a single write can exercise the
// verification step of exactly one manifest section.
enum class ObjectFault {
    kNone,
    kInspectFailure,
    kInspectSizeMismatch,
    kInspectChecksumMismatch,
    kDownloadFailure,
    kReadbackCorruption,
    kReadbackTruncation,
};

class FakeObjectStore final : public SnapshotObjectStore {
   public:
    tl::expected<void, std::string> UploadBuffer(
        const std::string& key, const std::vector<uint8_t>& buffer) override {
        ++upload_attempts;
        if (Matches(fail_upload_suffix, key)) {
            return tl::make_unexpected("injected upload failure");
        }
        objects_[key] = buffer;
        return {};
    }

    tl::expected<void, std::string> DownloadBuffer(
        const std::string& key, std::vector<uint8_t>& buffer) override {
        ++download_attempts;
        if (fail_download || Applies(ObjectFault::kDownloadFailure, key)) {
            return tl::make_unexpected("injected download failure");
        }
        auto it = objects_.find(key);
        if (it == objects_.end()) {
            return tl::make_unexpected("not found");
        }
        buffer = it->second;
        if (Applies(ObjectFault::kReadbackCorruption, key) && !buffer.empty()) {
            buffer.front() ^= 1;
        }
        if (Applies(ObjectFault::kReadbackTruncation, key) && !buffer.empty()) {
            buffer.pop_back();
        }
        return {};
    }

    tl::expected<void, std::string> UploadString(
        const std::string& key, const std::string& data) override {
        ++string_upload_attempts;
        return UploadBuffer(key, {data.begin(), data.end()});
    }

    tl::expected<void, std::string> DownloadString(const std::string& key,
                                                   std::string& data) override {
        std::vector<uint8_t> buffer;
        auto result = DownloadBuffer(key, buffer);
        if (!result) {
            return result;
        }
        data.assign(buffer.begin(), buffer.end());
        return {};
    }

    tl::expected<void, std::string> DeleteObjectsWithPrefix(
        const std::string& prefix) override {
        ++cleanup_attempts;
        if (fail_cleanup) {
            return tl::make_unexpected("injected cleanup failure");
        }
        for (auto it = objects_.begin(); it != objects_.end();) {
            if (it->first.starts_with(prefix)) {
                it = objects_.erase(it);
            } else {
                ++it;
            }
        }
        return {};
    }

    tl::expected<void, std::string> ListObjectsWithPrefix(
        const std::string& prefix,
        std::vector<std::string>& object_keys) override {
        ++list_attempts;
        if (fail_list) {
            return tl::make_unexpected("injected list failure");
        }
        object_keys.clear();
        for (const auto& [key, value] : objects_) {
            (void)value;
            if (key.starts_with(prefix)) {
                object_keys.push_back(key);
            }
        }
        return {};
    }

    tl::expected<SnapshotObjectInspection, std::string> InspectObject(
        const std::string& key) override {
        ++inspect_attempts;
        auto it = objects_.find(key);
        if (it == objects_.end()) {
            return tl::make_unexpected("not found");
        }
        if (Applies(ObjectFault::kInspectFailure, key)) {
            return tl::make_unexpected("injected inspect failure");
        }
        SnapshotObjectInspection inspection{.stored_size = it->second.size(),
                                            .crc32c = std::nullopt};
        if (Applies(ObjectFault::kInspectSizeMismatch, key)) {
            inspection.stored_size += 1;
        }
        if (provide_checksum) {
            inspection.crc32c =
                Crc32cValue(it->second.data(), it->second.size());
            if (Applies(ObjectFault::kInspectChecksumMismatch, key)) {
                *inspection.crc32c ^= 1;
            }
        }
        return inspection;
    }

    std::string GetConnectionInfo() const override { return "fake"; }

    void PutExisting(const std::string& key) { objects_[key] = {1}; }
    bool Contains(const std::string& key) const {
        return objects_.contains(key);
    }
    size_t size() const { return objects_.size(); }

    bool Applies(ObjectFault candidate, const std::string& key) const {
        return fault == candidate && Matches(fault_suffix, key);
    }

    static bool Matches(const std::string& suffix, const std::string& key) {
        return !suffix.empty() && key.ends_with(suffix);
    }

    bool provide_checksum{false};
    bool fail_download{false};
    bool fail_list{false};
    bool fail_cleanup{false};
    std::string fail_upload_suffix;
    ObjectFault fault{ObjectFault::kNone};
    std::string fault_suffix;
    size_t upload_attempts{0};
    size_t download_attempts{0};
    size_t inspect_attempts{0};
    size_t cleanup_attempts{0};
    size_t list_attempts{0};
    size_t string_upload_attempts{0};

   private:
    std::map<std::string, std::vector<uint8_t>> objects_;
};

class FakeHaKvBackend final : public HaKvBackend {
   public:
    ErrorCode DeleteRange(std::string_view, std::string_view) override {
        return ErrorCode::INVALID_PARAMS;
    }

    ErrorCode Get(std::string_view key, std::string& value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = values_.find(std::string(key));
        if (it == values_.end()) {
            return ErrorCode::ETCD_KEY_NOT_EXIST;
        }
        value = it->second;
        return ErrorCode::OK;
    }

    ErrorCode Put(std::string_view key, std::string_view value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        values_[std::string(key)] = std::string(value);
        return ErrorCode::OK;
    }

    ErrorCode Range(std::string_view begin_key, std::string_view end_key,
                    size_t limit, std::vector<KvPair>& kvs) override {
        std::lock_guard<std::mutex> lock(mutex_);
        kvs.clear();
        for (const auto& [key, value] : values_) {
            if (key >= begin_key && key < end_key) {
                kvs.push_back({key, value});
                if (limit != 0 && kvs.size() == limit) {
                    break;
                }
            }
        }
        return ErrorCode::OK;
    }

    bool SupportsTxn() const override { return true; }

    ErrorCode Txn(const KvTxn& txn) override {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& put : txn.puts) {
            values_[put.key] = put.value;
        }
        return ErrorCode::OK;
    }

   private:
    std::mutex mutex_;
    std::map<std::string, std::string> values_;
};

StandbyObjectMetadata MakeObjectMetadata(uint64_t size) {
    StandbyObjectMetadata metadata;
    metadata.client_id = {0, size};
    metadata.size = size;
    metadata.group_id = "group";
    metadata.hard_pinned = (size % 2 == 1);
    metadata.object_checksum = size * 7;
    return metadata;
}

void PutObjects(StandbyMetadataStore& metadata, const std::string& tenant,
                size_t count) {
    for (size_t i = 0; i < count; ++i) {
        ASSERT_TRUE(metadata.PutMetadata(
            tenant, "key-" + std::to_string(i), MakeObjectMetadata(1024 + i)));
    }
}

ObjectReplicaTarget MakeObjectTarget() {
    return ObjectReplicaTarget{"s3", "http://localhost:9000", "test",
                               "us-east-1", "objects/", true};
}

void AddObjectReplicaState(StandbyMetadataStore& metadata) {
    ASSERT_TRUE(metadata.RestoreObjectReplicas(
        {.target = MakeObjectTarget(), .records = {}}));
}

std::vector<vsegment::PartitionVSegmentSnapshot> MakeVSegments() {
    vsegment::PartitionVSegmentSnapshot partition;
    partition.partition_id = "p/0";
    partition.config_generation = 3;
    partition.route_epoch = 5;
    partition.metadata_revision = 7;
    return {partition};
}

// One object plus object-replica state plus vsegment state: every optional
// manifest section is produced by the writer.
void PopulateAllSections(
    StandbyMetadataStore& metadata,
    std::vector<vsegment::PartitionVSegmentSnapshot>& vsegments) {
    PutObjects(metadata, "default", 1);
    AddObjectReplicaState(metadata);
    vsegments = MakeVSegments();
}

OpLogBatchRecord MakeObjectBatch(size_t object_count) {
    OpLogBatchRecord batch;
    batch.batch_id = 1;
    batch.first_seq = 1;
    batch.last_seq = object_count;
    for (size_t i = 0; i < object_count; ++i) {
        MetadataPayload metadata;
        metadata.client_id = {0, i + 1};
        metadata.size = 1024 + i;
        auto encoded = struct_pack::serialize(metadata);

        OpLogEntry entry;
        entry.sequence_id = i + 1;
        entry.op_type = OpType::PUT_END;
        entry.tenant_id = "default";
        entry.object_key = "key-" + std::to_string(i);
        entry.payload.assign(encoded.begin(), encoded.end());
        entry.checksum = ComputeOpLogChecksum(entry.payload);
        batch.entries.push_back(std::move(entry));
    }
    return batch;
}

// A minimal valid initial revision: the first applied generation must be one
// and an importing revision needs no committed manifest.
WeightRevisionMetadata MakeImportingWeightMetadata() {
    WeightRevisionMetadata metadata;
    metadata.identity = {.tenant_id = "default",
                         .name_space = "production",
                         .resource_id = "llama-70b",
                         .revision = "step-100",
                         .weight_generation = 7};
    metadata.manifest.payload_group_id =
        MakeWeightPayloadGroupId(metadata.identity);
    metadata.availability = WeightAvailabilityState::IMPORTING;
    metadata.residency = WeightResidencyState::UNKNOWN;
    metadata.affinity_count = 2;
    metadata.affinity_digest = std::string(64, 'c');
    metadata.observed_hot_ratio = 0.0;
    metadata.metadata_generation = 1;
    metadata.created_at_ms = 100;
    metadata.updated_at_ms = 100;
    return metadata;
}

}  // namespace

class BatchOpLogSnapshotWriterEdgeTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("BatchOpLogSnapshotWriterEdgeTest");
        FLAGS_logtostderr = true;
        HAMetricManager::instance().reset_snapshot_runtime(true);
    }

    void TearDown() override {
        if (standby_) {
            standby_->Stop();
        }
        google::ShutdownGoogleLogging();
    }

    static constexpr char kClusterId[] = "n03-test";
    static constexpr char kRoot[] = "snapshots";

    // Materialized entry point under a fixed snapshot root.
    tl::expected<std::string, std::string> WriteCandidate(
        SnapshotObjectStore& store, const StandbyMetadataStore& metadata,
        const DurablePrefix& cursor, ViewVersionId owner_epoch,
        std::vector<vsegment::PartitionVSegmentSnapshot> vsegments,
        const std::string& snapshot_id, size_t chunk_object_count,
        int64_t created_at_ms = 1234,
        const std::function<bool()>& cancelled = {}) {
        BatchOpLogSnapshotWriter writer(store);
        return writer.WriteMaterialized(metadata, cursor, owner_epoch,
                                        std::move(vsegments), kRoot,
                                        snapshot_id, chunk_object_count,
                                        created_at_ms, cancelled);
    }

    // Standby entry point: one applied batch holding object entries and,
    // optionally, one weight metadata upsert.
    std::optional<BatchOpLogSnapshotCapture> StartCapture(
        size_t object_count, bool with_weight_metadata) {
        backend_ = std::make_shared<FakeHaKvBackend>();
        auto batch = MakeObjectBatch(object_count);
        if (with_weight_metadata) {
            const auto metadata = MakeImportingWeightMetadata();
            const WeightMetadataUpsertOp upsert{.metadata = metadata};
            const auto encoded = struct_pack::serialize(upsert);
            OpLogEntry entry;
            entry.sequence_id = ++batch.last_seq;
            entry.op_type = OpType::WEIGHT_METADATA_UPSERT;
            entry.tenant_id = "default";
            entry.object_key = MakeWeightRevisionMetadataKey(metadata.identity);
            entry.payload.assign(encoded.begin(), encoded.end());
            entry.checksum = ComputeOpLogChecksum(entry.payload);
            batch.entries.push_back(std::move(entry));
        }
        if (!batch.entries.empty()) {
            EXPECT_EQ(ErrorCode::OK,
                      backend_->Put(BuildBatchRecordKey(kClusterId, 1),
                                    EncodeOpLogBatchRecord(batch)));
        }
        EXPECT_EQ(ErrorCode::OK,
                  backend_->Put(
                      BuildDurablePrefixKey(kClusterId),
                      EncodeDurablePrefix(
                          {.batch_id = batch.entries.empty() ? 0u : 1u,
                           .last_seq = batch.last_seq})));
        EXPECT_EQ(ErrorCode::OK,
                  backend_->Put(BuildProducerViewKey(kClusterId), "7"));

        HotStandbyConfig config;
        config.enable_oplog_following = true;
        config.enable_verification = false;
        config.oplog_poll_interval_ms = 1;
        standby_ = std::make_unique<HotStandbyService>(config);
        standby_->SetCatchUpBatchKvBackendForTesting(backend_);
        EXPECT_EQ(ErrorCode::OK, standby_->Start("", "", kClusterId));
        standby_->SetBatchOpLogSnapshotCaptureReleasedCallback(
            [this] { ++released_captures_; });
        return standby_->BeginBatchOpLogSnapshotCapture();
    }

    // Declared before standby_ so the callback target outlives the service.
    std::atomic<size_t> released_captures_{0};
    std::shared_ptr<FakeHaKvBackend> backend_;
    std::unique_ptr<HotStandbyService> standby_;
};

TEST_F(BatchOpLogSnapshotWriterEdgeTest,
       RejectsInvalidArgumentsWithoutTouchingTheStore) {
    StandbyMetadataStore metadata;
    PutObjects(metadata, "default", 1);
    FakeObjectStore store;

    const auto expect_rejected = [&](const std::string& root,
                                     const std::string& snapshot_id,
                                     const DurablePrefix& cursor,
                                     ViewVersionId owner_epoch,
                                     size_t chunk_object_count,
                                     int64_t created_at_ms) {
        BatchOpLogSnapshotWriter writer(store);
        const auto result =
            writer.WriteMaterialized(metadata, cursor, owner_epoch, {}, root,
                                     snapshot_id, chunk_object_count,
                                     created_at_ms);
        ASSERT_FALSE(result);
        EXPECT_EQ("Invalid batch OpLog snapshot writer arguments", result.error());
        EXPECT_EQ(0u, store.list_attempts);
        EXPECT_EQ(0u, store.upload_attempts);
        EXPECT_EQ(0u, store.cleanup_attempts);
        EXPECT_EQ(0u, store.size());
    };

    // Empty or unparsable snapshot ids never produce an artifact prefix.
    expect_rejected(kRoot, "", {1, 1}, 7, 2, 1234);
    expect_rejected(kRoot, "1", {1, 1}, 7, 2, 1234);
    expect_rejected(kRoot, "1-0", {1, 1}, 7, 2, 1234);
    expect_rejected(kRoot, "01-7", {1, 1}, 7, 2, 1234);
    expect_rejected(kRoot, "1-2-3", {1, 1}, 7, 2, 1234);
    // An empty snapshot root normalizes away as well.
    expect_rejected("", "1-7", {1, 1}, 7, 2, 1234);
    expect_rejected("/", "1-7", {1, 1}, 7, 2, 1234);
    // The id must name the captured batch.
    expect_rejected(kRoot, "2-7", {1, 1}, 7, 2, 1234);
    // Sequence and batch cursors must both be zero or both non-zero.
    expect_rejected(kRoot, "1-7", {1, 0}, 7, 2, 1234);
    expect_rejected(kRoot, "0-7", {0, 3}, 7, 2, 1234);
    // Negative view version, empty chunk count and negative timestamp.
    expect_rejected(kRoot, "1-7", {1, 1}, -1, 2, 1234);
    expect_rejected(kRoot, "1-7", {1, 1}, 7, 0, 1234);
    expect_rejected(kRoot, "1-7", {1, 1}, 7, 2, -1);
}

TEST_F(BatchOpLogSnapshotWriterEdgeTest,
       CancellationPrecedesArgumentValidation) {
    StandbyMetadataStore metadata;
    PutObjects(metadata, "default", 1);
    FakeObjectStore store;
    BatchOpLogSnapshotWriter writer(store);

    // Every argument is invalid, yet cancellation wins and nothing is listed.
    const auto invalid =
        writer.WriteMaterialized(metadata, {1, 1}, 7, {}, kRoot, "not-an-id", 0,
                                 -1, [] { return true; });
    ASSERT_FALSE(invalid);
    EXPECT_EQ("Batch OpLog snapshot capture was cancelled", invalid.error());
    EXPECT_EQ(0u, store.list_attempts);
    EXPECT_EQ(0u, store.upload_attempts);
    EXPECT_EQ(0u, store.cleanup_attempts);

    const auto valid = writer.WriteMaterialized(metadata, {1, 1}, 7, {}, kRoot,
                                               "1-7", 2, 1234,
                                               [] { return true; });
    ASSERT_FALSE(valid);
    EXPECT_EQ("Batch OpLog snapshot capture was cancelled", valid.error());
    EXPECT_EQ(0u, store.list_attempts);
    EXPECT_EQ(0u, store.size());
}

TEST_F(BatchOpLogSnapshotWriterEdgeTest,
       RejectsUnlistableAndOccupiedCandidatePrefixes) {
    StandbyMetadataStore metadata;
    FakeObjectStore unlistable;
    unlistable.fail_list = true;
    const auto listed = WriteCandidate(unlistable, metadata, {1, 1}, 7, {},
                                       "1-7", 2);
    ASSERT_FALSE(listed);
    EXPECT_EQ("Failed to check snapshot candidate prefix: injected list failure",
              listed.error());
    EXPECT_EQ(1u, unlistable.list_attempts);
    EXPECT_EQ(0u, unlistable.cleanup_attempts);
    EXPECT_EQ(0u, unlistable.size());

    FakeObjectStore occupied;
    const auto prefix = ha::BuildBatchOpLogSnapshotArtifactPrefix(kRoot, "1-7");
    occupied.PutExisting(prefix + "segments.bin");
    const auto existing =
        WriteCandidate(occupied, metadata, {1, 1}, 7, {}, "1-7", 2);
    ASSERT_FALSE(existing);
    EXPECT_EQ("Snapshot candidate prefix already exists: " + prefix,
              existing.error());
    EXPECT_TRUE(occupied.Contains(prefix + "segments.bin"));
    EXPECT_EQ(0u, occupied.cleanup_attempts);
}

TEST_F(BatchOpLogSnapshotWriterEdgeTest,
       WritesEmptyMaterializedSnapshotWithDescriptorMetadata) {
    StandbyMetadataStore metadata;
    FakeObjectStore store;

    const auto result =
        WriteCandidate(store, metadata, {0, 0}, 7, {}, "0-7", 2, 4321);

    ASSERT_TRUE(result) << result.error();
    const auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(*result);
    ASSERT_TRUE(descriptor) << descriptor.error();
    EXPECT_EQ(ha::kBatchOpLogSnapshotSchemaVersion,
              descriptor->schema_version);
    EXPECT_EQ(ha::kBatchOpLogSnapshotFormat, descriptor->snapshot_format);
    EXPECT_EQ("0-7", descriptor->snapshot_id);
    EXPECT_EQ(0u, descriptor->last_included_seq);
    EXPECT_EQ(0u, descriptor->last_included_batch_id);
    EXPECT_EQ(7, descriptor->producer_view_version);
    EXPECT_EQ(4321, descriptor->created_at_ms);
    EXPECT_EQ(ha::BuildBatchOpLogSnapshotManifestKey(kRoot, "0-7"),
              descriptor->manifest_key);

    std::string manifest_json;
    ASSERT_TRUE(
        store.DownloadString(descriptor->manifest_key, manifest_json));
    EXPECT_EQ(manifest_json.size(), descriptor->manifest_size);
    EXPECT_EQ(Crc32cValue(manifest_json.data(), manifest_json.size()),
              descriptor->manifest_crc32c);

    const auto manifest = ha::DecodeBatchOpLogSnapshotManifest(manifest_json);
    ASSERT_TRUE(manifest) << manifest.error();
    EXPECT_TRUE(manifest->object_chunks.empty());
    EXPECT_FALSE(manifest->weight_metadata);
    EXPECT_FALSE(manifest->object_storage);
    EXPECT_FALSE(manifest->vsegment_partitions);
    EXPECT_EQ(ha::BuildBatchOpLogSnapshotSegmentsKey(kRoot, "0-7"),
              manifest->segments.key);
    const auto segments = EncodeBatchOpLogSnapshotSegments({});
    EXPECT_EQ(segments.size(), manifest->segments.stored_size);
    EXPECT_EQ(Crc32cValue(segments.data(), segments.size()),
              manifest->segments.crc32c);

    // The returned descriptor is byte-identical to the published artifact.
    std::string published;
    ASSERT_TRUE(store.DownloadString(
        ha::BuildBatchOpLogSnapshotDescriptorKey(kRoot, "0-7"), published));
    EXPECT_EQ(*result, published);
    EXPECT_EQ(2u, store.string_upload_attempts);
    EXPECT_EQ(3u, store.size());

    const auto metrics = HAMetricManager::instance().get_snapshot_runtime();
    EXPECT_EQ(0u, metrics.chunk_count);
    EXPECT_EQ(0u, metrics.chunk_bytes);
    EXPECT_EQ(manifest->segments.stored_size + manifest_json.size() +
                  result->size(),
              metrics.snapshot_bytes);
}

TEST_F(BatchOpLogSnapshotWriterEdgeTest,
       WritesSingleChunkWhenObjectsMatchChunkCount) {
    StandbyMetadataStore metadata;
    PutObjects(metadata, "default", 2);
    FakeObjectStore store;

    const auto result =
        WriteCandidate(store, metadata, {1, 2}, 7, {}, "1-7", 2);

    ASSERT_TRUE(result) << result.error();
    const auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(*result);
    ASSERT_TRUE(descriptor) << descriptor.error();
    std::string manifest_json;
    ASSERT_TRUE(store.DownloadString(descriptor->manifest_key, manifest_json));
    const auto manifest = ha::DecodeBatchOpLogSnapshotManifest(manifest_json);
    ASSERT_TRUE(manifest) << manifest.error();
    ASSERT_EQ(1u, manifest->object_chunks.size());
    const auto& chunk = manifest->object_chunks.front();
    EXPECT_EQ(0u, chunk.chunk_index);
    EXPECT_EQ(2u, chunk.object_count);
    EXPECT_EQ(ha::BuildBatchOpLogSnapshotObjectChunkKey(kRoot, "1-7", 0),
              chunk.key);
    EXPECT_FALSE(store.Contains(
        ha::BuildBatchOpLogSnapshotObjectChunkKey(kRoot, "1-7", 1)));

    std::vector<uint8_t> encoded;
    ASSERT_TRUE(store.DownloadBuffer(chunk.key, encoded));
    EXPECT_EQ(encoded.size(), chunk.stored_size);
    EXPECT_EQ(Crc32cValue(encoded.data(), encoded.size()), chunk.crc32c);
    const auto decoded = DecodeBatchOpLogSnapshotObjectChunk(
        encoded, chunk.chunk_index, chunk.object_count);
    ASSERT_TRUE(decoded) << decoded.error();
    std::set<std::string> keys;
    for (const auto& object : decoded->objects) {
        EXPECT_EQ(NormalizeTenantId("default"), object.tenant_id);
        keys.insert(object.key);
        const uint64_t index = object.key == "key-0" ? 0 : 1;
        const uint64_t size = 1024 + index;
        EXPECT_EQ(size, object.metadata.size);
        EXPECT_EQ(0u, object.metadata.client_id.first);
        EXPECT_EQ(size, object.metadata.client_id.second);
        EXPECT_EQ("group", object.metadata.group_id);
        EXPECT_EQ(size % 2 == 1, object.metadata.hard_pinned.value_or(false));
        EXPECT_EQ(size * 7, object.metadata.object_checksum.value_or(0));
    }
    EXPECT_EQ(std::set<std::string>({"key-0", "key-1"}), keys);
    EXPECT_EQ(4u, store.size());

    const auto metrics = HAMetricManager::instance().get_snapshot_runtime();
    EXPECT_EQ(1u, metrics.chunk_count);
    EXPECT_EQ(chunk.stored_size, metrics.chunk_bytes);
}

TEST_F(BatchOpLogSnapshotWriterEdgeTest,
       SplitsChunkCountPlusOneObjectsAcrossTwoChunks) {
    StandbyMetadataStore metadata;
    PutObjects(metadata, "tenant-a", 2);
    PutObjects(metadata, "tenant-b", 1);
    ASSERT_EQ(3u, metadata.GetKeyCount());
    FakeObjectStore store;

    const auto result =
        WriteCandidate(store, metadata, {1, 3}, 7, {}, "1-7", 2);

    ASSERT_TRUE(result) << result.error();
    const auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(*result);
    ASSERT_TRUE(descriptor) << descriptor.error();
    std::string manifest_json;
    ASSERT_TRUE(store.DownloadString(descriptor->manifest_key, manifest_json));
    const auto manifest = ha::DecodeBatchOpLogSnapshotManifest(manifest_json);
    ASSERT_TRUE(manifest) << manifest.error();
    ASSERT_EQ(2u, manifest->object_chunks.size());

    std::set<std::pair<std::string, std::string>> copied;
    uint64_t chunk_bytes = 0;
    for (size_t index = 0; index < manifest->object_chunks.size(); ++index) {
        const auto& chunk = manifest->object_chunks[index];
        EXPECT_EQ(index, chunk.chunk_index);
        EXPECT_EQ(ha::BuildBatchOpLogSnapshotObjectChunkKey(kRoot, "1-7",
                                                           index),
                  chunk.key);
        std::vector<uint8_t> encoded;
        ASSERT_TRUE(store.DownloadBuffer(chunk.key, encoded));
        EXPECT_EQ(encoded.size(), chunk.stored_size);
        EXPECT_EQ(Crc32cValue(encoded.data(), encoded.size()), chunk.crc32c);
        const auto decoded = DecodeBatchOpLogSnapshotObjectChunk(
            encoded, chunk.chunk_index, chunk.object_count);
        ASSERT_TRUE(decoded) << decoded.error();
        EXPECT_EQ(chunk.object_count, decoded->objects.size());
        for (const auto& object : decoded->objects) {
            copied.emplace(object.tenant_id, object.key);
        }
        chunk_bytes += chunk.stored_size;
    }
    EXPECT_EQ(2u, manifest->object_chunks[0].object_count);
    EXPECT_EQ(1u, manifest->object_chunks[1].object_count);
    const std::set<std::pair<std::string, std::string>> expected = {
        {NormalizeTenantId("tenant-a"), "key-0"},
        {NormalizeTenantId("tenant-a"), "key-1"},
        {NormalizeTenantId("tenant-b"), "key-0"},
    };
    EXPECT_EQ(expected, copied);
    EXPECT_EQ(5u, store.size());

    const auto metrics = HAMetricManager::instance().get_snapshot_runtime();
    EXPECT_EQ(2u, metrics.chunk_count);
    EXPECT_EQ(chunk_bytes, metrics.chunk_bytes);
    EXPECT_EQ(chunk_bytes + manifest->segments.stored_size +
                  manifest_json.size() + result->size(),
              metrics.snapshot_bytes);
}

TEST_F(BatchOpLogSnapshotWriterEdgeTest,
       WritesWeightAndObjectStorageSectionsForReplicaState) {
    StandbyMetadataStore metadata;
    AddObjectReplicaState(metadata);
    FakeObjectStore store;

    const auto result =
        WriteCandidate(store, metadata, {0, 0}, 7, {}, "0-7", 2);

    ASSERT_TRUE(result) << result.error();
    const auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(*result);
    ASSERT_TRUE(descriptor) << descriptor.error();
    EXPECT_EQ(ha::kBatchOpLogObjectSnapshotSchemaVersion,
              descriptor->schema_version);
    EXPECT_EQ(ha::kBatchOpLogObjectSnapshotFormat, descriptor->snapshot_format);
    std::string manifest_json;
    ASSERT_TRUE(store.DownloadString(descriptor->manifest_key, manifest_json));
    const auto manifest = ha::DecodeBatchOpLogSnapshotManifest(manifest_json);
    ASSERT_TRUE(manifest) << manifest.error();
    EXPECT_FALSE(manifest->vsegment_partitions);
    ASSERT_TRUE(manifest->weight_metadata);
    ASSERT_TRUE(manifest->object_storage);
    EXPECT_EQ(ha::BuildBatchOpLogSnapshotWeightMetadataKey(kRoot, "0-7"),
              manifest->weight_metadata->key);
    EXPECT_EQ(ha::BuildBatchOpLogSnapshotObjectStorageKey(kRoot, "0-7"),
              manifest->object_storage->key);

    std::vector<uint8_t> weights;
    ASSERT_TRUE(store.DownloadBuffer(manifest->weight_metadata->key, weights));
    EXPECT_EQ(weights.size(), manifest->weight_metadata->stored_size);
    EXPECT_EQ(Crc32cValue(weights.data(), weights.size()),
              manifest->weight_metadata->crc32c);
    const auto decoded_weights =
        DecodeBatchOpLogSnapshotWeightMetadata(weights);
    ASSERT_TRUE(decoded_weights) << decoded_weights.error();
    // The materialized entry point carries no weight metadata: the section is
    // published, and empty.
    EXPECT_EQ(WeightMetadataSnapshot{}, *decoded_weights);

    std::vector<uint8_t> objects;
    ASSERT_TRUE(store.DownloadBuffer(manifest->object_storage->key, objects));
    EXPECT_EQ(objects.size(), manifest->object_storage->stored_size);
    EXPECT_EQ(Crc32cValue(objects.data(), objects.size()),
              manifest->object_storage->crc32c);
    ObjectReplicaSnapshot decoded_objects;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(decoded_objects, objects));
    ASSERT_TRUE(decoded_objects.target.has_value());
    EXPECT_TRUE(*decoded_objects.target == MakeObjectTarget());
    EXPECT_TRUE(decoded_objects.records.empty());

    EXPECT_TRUE(manifest->object_chunks.empty());
    EXPECT_EQ(5u, store.size());
    const auto metrics = HAMetricManager::instance().get_snapshot_runtime();
    EXPECT_EQ(0u, metrics.chunk_count);
    EXPECT_EQ(manifest->segments.stored_size +
                  manifest->weight_metadata->stored_size +
                  manifest->object_storage->stored_size + manifest_json.size() +
                  result->size(),
              metrics.snapshot_bytes);
}

TEST_F(BatchOpLogSnapshotWriterEdgeTest,
       WritesVSegmentSectionWithoutWeightOrObjectState) {
    StandbyMetadataStore metadata;
    PutObjects(metadata, "default", 1);
    const auto vsegments = MakeVSegments();
    FakeObjectStore store;

    const auto result =
        WriteCandidate(store, metadata, {1, 1}, 7, vsegments, "1-7", 1);

    ASSERT_TRUE(result) << result.error();
    const auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(*result);
    ASSERT_TRUE(descriptor) << descriptor.error();
    EXPECT_EQ(ha::kBatchOpLogVSegmentSnapshotSchemaVersion,
              descriptor->schema_version);
    EXPECT_EQ(ha::kBatchOpLogVSegmentSnapshotFormat,
              descriptor->snapshot_format);
    std::string manifest_json;
    ASSERT_TRUE(store.DownloadString(descriptor->manifest_key, manifest_json));
    const auto manifest = ha::DecodeBatchOpLogSnapshotManifest(manifest_json);
    ASSERT_TRUE(manifest) << manifest.error();
    EXPECT_FALSE(manifest->weight_metadata);
    EXPECT_FALSE(manifest->object_storage);
    ASSERT_TRUE(manifest->vsegment_partitions);
    EXPECT_EQ(ha::BuildBatchOpLogSnapshotVSegmentPartitionsKey(kRoot, "1-7"),
              manifest->vsegment_partitions->key);

    std::vector<uint8_t> encoded;
    ASSERT_TRUE(
        store.DownloadBuffer(manifest->vsegment_partitions->key, encoded));
    EXPECT_EQ(encoded.size(), manifest->vsegment_partitions->stored_size);
    EXPECT_EQ(Crc32cValue(encoded.data(), encoded.size()),
              manifest->vsegment_partitions->crc32c);
    const auto decoded = DecodeBatchOpLogSnapshotVSegmentPartitions(encoded);
    ASSERT_TRUE(decoded) << decoded.error();
    ASSERT_EQ(1u, decoded->size());
    EXPECT_EQ("p/0", (*decoded)[0].partition_id);
    EXPECT_EQ(3u, (*decoded)[0].config_generation);
    EXPECT_EQ(5u, (*decoded)[0].route_epoch);
    EXPECT_EQ(7u, (*decoded)[0].metadata_revision);
    EXPECT_TRUE((*decoded)[0].vsegments.empty());
    EXPECT_TRUE((*decoded)[0].operation_vsegments.empty());

    ASSERT_EQ(1u, manifest->object_chunks.size());
    EXPECT_EQ(5u, store.size());
    const auto metrics = HAMetricManager::instance().get_snapshot_runtime();
    EXPECT_EQ(1u, metrics.chunk_count);
    EXPECT_EQ(manifest->object_chunks[0].stored_size +
                  manifest->segments.stored_size +
                  manifest->vsegment_partitions->stored_size +
                  manifest_json.size() + result->size(),
              metrics.snapshot_bytes);
}

TEST_F(BatchOpLogSnapshotWriterEdgeTest, WritesEveryOptionalSectionTogether) {
    StandbyMetadataStore metadata;
    std::vector<vsegment::PartitionVSegmentSnapshot> vsegments;
    PutObjects(metadata, "default", 3);
    AddObjectReplicaState(metadata);
    vsegments = MakeVSegments();
    FakeObjectStore store;
    // Backend-verified checksums take the CRC32C branch of verification.
    store.provide_checksum = true;

    const auto result =
        WriteCandidate(store, metadata, {1, 3}, 7, vsegments, "1-7", 2, 99);

    ASSERT_TRUE(result) << result.error();
    // Checksums came from the backend, so nothing was read back.
    EXPECT_EQ(0u, store.download_attempts);
    const auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(*result);
    ASSERT_TRUE(descriptor) << descriptor.error();
    EXPECT_EQ(ha::kBatchOpLogVSegmentSnapshotSchemaVersion,
              descriptor->schema_version);
    EXPECT_EQ(ha::kBatchOpLogVSegmentSnapshotFormat,
              descriptor->snapshot_format);
    EXPECT_EQ(99, descriptor->created_at_ms);
    std::string manifest_json;
    ASSERT_TRUE(store.DownloadString(descriptor->manifest_key, manifest_json));
    const auto manifest = ha::DecodeBatchOpLogSnapshotManifest(manifest_json);
    ASSERT_TRUE(manifest) << manifest.error();
    ASSERT_TRUE(manifest->weight_metadata);
    ASSERT_TRUE(manifest->object_storage);
    ASSERT_TRUE(manifest->vsegment_partitions);
    ASSERT_EQ(2u, manifest->object_chunks.size());
    EXPECT_EQ(2u, manifest->object_chunks[0].object_count);
    EXPECT_EQ(1u, manifest->object_chunks[1].object_count);
    EXPECT_EQ(8u, store.size());

    uint64_t chunk_bytes = 0;
    for (const auto& chunk : manifest->object_chunks) {
        chunk_bytes += chunk.stored_size;
    }
    const auto metrics = HAMetricManager::instance().get_snapshot_runtime();
    EXPECT_EQ(2u, metrics.chunk_count);
    EXPECT_EQ(chunk_bytes, metrics.chunk_bytes);
    EXPECT_EQ(chunk_bytes + manifest->segments.stored_size +
                  manifest->weight_metadata->stored_size +
                  manifest->object_storage->stored_size +
                  manifest->vsegment_partitions->stored_size +
                  manifest_json.size() + result->size(),
              metrics.snapshot_bytes);
}

TEST_F(BatchOpLogSnapshotWriterEdgeTest,
       CleansCandidateWhenAnyArtifactUploadFails) {
    const std::string snapshot_id = "1-7";
    const auto expect_upload_failure = [&](const std::string& suffix,
                                           const std::string& expected) {
        StandbyMetadataStore metadata;
        std::vector<vsegment::PartitionVSegmentSnapshot> vsegments;
        PopulateAllSections(metadata, vsegments);
        FakeObjectStore store;
        store.fail_upload_suffix = suffix;
        const auto result = WriteCandidate(store, metadata, {1, 1}, 7,
                                           vsegments, snapshot_id, 1);
        ASSERT_FALSE(result);
        EXPECT_EQ(expected, result.error());
        EXPECT_EQ(1u, store.cleanup_attempts);
        EXPECT_EQ(0u, store.size());
    };

    expect_upload_failure(
        "segments.bin",
        "Failed to upload snapshot segments: injected upload failure");
    expect_upload_failure(
        "weight_metadata.bin",
        "Failed to upload snapshot weight metadata: injected upload failure");
    expect_upload_failure(
        "object_storage.bin",
        "Failed to upload object storage state: injected upload failure");
    expect_upload_failure(
        "vsegment_partitions.bin",
        "Failed to upload snapshot vsegment partitions: injected upload "
        "failure");
    expect_upload_failure(
        "objects/0.bin",
        "Failed to upload snapshot object chunk: injected upload failure");
    expect_upload_failure(
        "manifest.json",
        "Failed to upload snapshot manifest: injected upload failure");
    expect_upload_failure(
        "descriptor.json",
        "Failed to upload snapshot descriptor: injected upload failure");
}

TEST_F(BatchOpLogSnapshotWriterEdgeTest,
       CleansCandidateWhenAnyArtifactVerificationFails) {
    const std::string snapshot_id = "1-7";
    const auto artifact = [&](const std::string& suffix) {
        return ha::BuildBatchOpLogSnapshotArtifactPrefix(kRoot, snapshot_id) +
               suffix;
    };
    const auto expect_verification_failure =
        [&](ObjectFault fault, const std::string& suffix, bool provide_checksum,
            const std::string& expected) {
            StandbyMetadataStore metadata;
            std::vector<vsegment::PartitionVSegmentSnapshot> vsegments;
            PopulateAllSections(metadata, vsegments);
            FakeObjectStore store;
            store.provide_checksum = provide_checksum;
            store.fault = fault;
            store.fault_suffix = suffix;
            const auto result = WriteCandidate(store, metadata, {1, 1}, 7,
                                               vsegments, snapshot_id, 1);
            ASSERT_FALSE(result);
            EXPECT_EQ(expected, result.error());
            EXPECT_EQ(1u, store.cleanup_attempts);
            EXPECT_EQ(0u, store.size());
        };

    expect_verification_failure(
        ObjectFault::kInspectSizeMismatch, "segments.bin", false,
        "Snapshot object size mismatch: " + artifact("segments.bin"));
    expect_verification_failure(
        ObjectFault::kInspectFailure, "object_storage.bin", false,
        "Failed to inspect snapshot object " + artifact("object_storage.bin") +
            ": injected inspect failure");
    expect_verification_failure(
        ObjectFault::kInspectChecksumMismatch, "weight_metadata.bin", true,
        "Snapshot object CRC32C mismatch: " +
            artifact("weight_metadata.bin"));
    expect_verification_failure(
        ObjectFault::kDownloadFailure, "vsegment_partitions.bin", false,
        "Failed to read back snapshot object " +
            artifact("vsegment_partitions.bin") +
            ": injected download failure");
    expect_verification_failure(
        ObjectFault::kReadbackCorruption, "objects/0.bin", false,
        "Snapshot object readback mismatch: " + artifact("objects/0.bin"));
    expect_verification_failure(
        ObjectFault::kReadbackTruncation, "manifest.json", false,
        "Snapshot object readback mismatch: " + artifact("manifest.json"));
    expect_verification_failure(
        ObjectFault::kInspectSizeMismatch, "descriptor.json", false,
        "Snapshot object size mismatch: " + artifact("descriptor.json"));
}

TEST_F(BatchOpLogSnapshotWriterEdgeTest,
       KeepsTheOriginalErrorWhenCleanupFails) {
    StandbyMetadataStore metadata;
    std::vector<vsegment::PartitionVSegmentSnapshot> vsegments;
    PopulateAllSections(metadata, vsegments);
    FakeObjectStore store;
    store.fail_upload_suffix = "objects/0.bin";
    store.fail_cleanup = true;

    const auto result =
        WriteCandidate(store, metadata, {1, 1}, 7, vsegments, "1-7", 1);

    ASSERT_FALSE(result);
    EXPECT_EQ("Failed to upload snapshot object chunk: injected upload failure",
              result.error());
    EXPECT_EQ(1u, store.cleanup_attempts);
    // The cleanup failure is logged, not promoted over the original error.
    EXPECT_TRUE(store.Contains(
        ha::BuildBatchOpLogSnapshotSegmentsKey(kRoot, "1-7")));
}

TEST_F(BatchOpLogSnapshotWriterEdgeTest, CancelsAtEveryCheckpoint) {
    // One object in one chunk: the canceller is consulted before validation,
    // before the chunk copy, before chunk verification and before the manifest.
    const auto expect_cancelled_at = [&](size_t cancel_at,
                                         const std::string& expected) {
        StandbyMetadataStore metadata;
        PutObjects(metadata, "default", 1);
        FakeObjectStore store;
        size_t calls = 0;
        const auto result = WriteCandidate(
            store, metadata, {1, 1}, 7, {}, "1-7", 1, 1234,
            [&calls, cancel_at] { return ++calls == cancel_at; });
        ASSERT_FALSE(result);
        EXPECT_EQ(expected, result.error());
        EXPECT_EQ(1u, store.cleanup_attempts);
        EXPECT_EQ(0u, store.size());
    };

    expect_cancelled_at(2, "Batch OpLog snapshot capture was cancelled");
    expect_cancelled_at(3, "Batch OpLog snapshot verification was cancelled");
    expect_cancelled_at(4,
                        "Batch OpLog snapshot metadata upload was cancelled");

    StandbyMetadataStore metadata;
    PutObjects(metadata, "default", 1);
    FakeObjectStore store;
    size_t calls = 0;
    const auto result = WriteCandidate(store, metadata, {1, 1}, 7, {}, "1-7", 1,
                                       1234, [&calls] {
                                           ++calls;
                                           return false;
                                       });
    ASSERT_TRUE(result) << result.error();
    EXPECT_EQ(4u, calls);
    EXPECT_EQ(0u, store.cleanup_attempts);
    EXPECT_EQ(4u, store.size());
}

TEST_F(BatchOpLogSnapshotWriterEdgeTest,
       RecordsUploadOperationOutcomeMetrics) {
    StandbyMetadataStore metadata;
    PutObjects(metadata, "default", 1);
    const auto upload_stats = [] {
        return HAMetricManager::instance().get_snapshot_operation(
            HAMetricManager::SnapshotOperation::Upload);
    };

    const auto before = upload_stats();
    FakeObjectStore store;
    const auto result =
        WriteCandidate(store, metadata, {1, 1}, 7, {}, "1-7", 1);
    ASSERT_TRUE(result) << result.error();
    const auto after_success = upload_stats();
    EXPECT_EQ(before.total + 1, after_success.total);
    EXPECT_EQ(before.errors, after_success.errors);

    FakeObjectStore failing;
    failing.fail_list = true;
    const auto rejected =
        WriteCandidate(failing, metadata, {1, 1}, 7, {}, "1-8", 1);
    ASSERT_FALSE(rejected);
    const auto after_failure = upload_stats();
    EXPECT_EQ(after_success.total + 1, after_failure.total);
    EXPECT_EQ(after_success.errors + 1, after_failure.errors);
}

TEST_F(BatchOpLogSnapshotWriterEdgeTest,
       WritesWeightOnlySnapshotFromTheStandbyCapture) {
    auto capture = StartCapture(1, true);
    ASSERT_TRUE(capture);
    ASSERT_EQ(1u, capture->weight_metadata.metadata.size());
    EXPECT_EQ(2u, capture->last_included_seq);
    EXPECT_EQ(1u, capture->last_included_batch_id);
    const std::string snapshot_id =
        std::to_string(capture->last_included_batch_id) + "-42";
    FakeObjectStore store;
    BatchOpLogSnapshotWriter writer(store);

    const auto result =
        writer.Write(*standby_, *capture, kRoot, snapshot_id, 2, 1234);

    ASSERT_TRUE(result) << result.error();
    EXPECT_EQ(1u, released_captures_.load());
    const auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(*result);
    ASSERT_TRUE(descriptor) << descriptor.error();
    EXPECT_EQ(ha::kBatchOpLogWeightSnapshotSchemaVersion,
              descriptor->schema_version);
    EXPECT_EQ(ha::kBatchOpLogWeightSnapshotFormat,
              descriptor->snapshot_format);
    EXPECT_EQ(2u, descriptor->last_included_seq);
    std::string manifest_json;
    ASSERT_TRUE(store.DownloadString(descriptor->manifest_key, manifest_json));
    const auto manifest = ha::DecodeBatchOpLogSnapshotManifest(manifest_json);
    ASSERT_TRUE(manifest) << manifest.error();
    ASSERT_TRUE(manifest->weight_metadata);
    EXPECT_FALSE(manifest->object_storage);
    EXPECT_FALSE(manifest->vsegment_partitions);
    EXPECT_EQ(
        ha::BuildBatchOpLogSnapshotWeightMetadataKey(kRoot, snapshot_id),
        manifest->weight_metadata->key);

    std::vector<uint8_t> weights;
    ASSERT_TRUE(store.DownloadBuffer(manifest->weight_metadata->key, weights));
    const auto decoded = DecodeBatchOpLogSnapshotWeightMetadata(weights);
    ASSERT_TRUE(decoded) << decoded.error();
    EXPECT_EQ(capture->weight_metadata, *decoded);

    ASSERT_EQ(1u, manifest->object_chunks.size());
    EXPECT_EQ(1u, manifest->object_chunks[0].object_count);
    EXPECT_EQ(5u, store.size());
}

TEST_F(BatchOpLogSnapshotWriterEdgeTest,
       FailsWhenTheStandbyCaptureIsNoLongerActive) {
    auto capture = StartCapture(1, false);
    ASSERT_TRUE(capture);
    // Releasing the lease out of band makes the next chunk copy fail.
    standby_->CancelBatchOpLogSnapshotCapture();
    const std::string snapshot_id =
        std::to_string(capture->last_included_batch_id) + "-43";
    FakeObjectStore store;
    BatchOpLogSnapshotWriter writer(store);

    const auto result =
        writer.Write(*standby_, *capture, kRoot, snapshot_id, 2, 1234);

    ASSERT_FALSE(result);
    EXPECT_EQ("Batch OpLog snapshot capture was cancelled", result.error());
    EXPECT_EQ(1u, store.cleanup_attempts);
    EXPECT_EQ(0u, store.size());
    EXPECT_EQ(1u, released_captures_.load());
}

TEST_F(BatchOpLogSnapshotWriterEdgeTest,
       ReleasesTheStandbyCaptureOnceWhenVerificationFails) {
    auto capture = StartCapture(1, false);
    ASSERT_TRUE(capture);
    const std::string snapshot_id =
        std::to_string(capture->last_included_batch_id) + "-44";
    FakeObjectStore store;
    store.provide_checksum = true;
    store.fault = ObjectFault::kInspectChecksumMismatch;
    store.fault_suffix = "segments.bin";
    BatchOpLogSnapshotWriter writer(store);

    const auto result =
        writer.Write(*standby_, *capture, kRoot, snapshot_id, 2, 1234);

    ASSERT_FALSE(result);
    EXPECT_EQ("Snapshot object CRC32C mismatch: " +
                  ha::BuildBatchOpLogSnapshotSegmentsKey(kRoot, snapshot_id),
              result.error());
    // The capture was already released before verification started.
    EXPECT_EQ(1u, released_captures_.load());
    EXPECT_EQ(1u, store.cleanup_attempts);
    EXPECT_EQ(0u, store.size());
}

}  // namespace mooncake::test
