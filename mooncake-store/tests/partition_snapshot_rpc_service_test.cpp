// Unit tests for PartitionSnapshotRpcService::Read (mooncake-store/include/
// rpc_service.h, mooncake-store/src/rpc_service.cpp). Read validates the
// request without touching etcd and then reads a slice from the injected
// LocalFileSnapshotObjectStore, so the whole path is exercisable against a
// temporary local directory: no etcd, no network, no Transfer Engine and no
// master process.

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "cvm/cvm_types.h"
#include "ha/oplog/oplog_batch_types.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/backends/local/local_file_snapshot_object_store.h"
#include "rpc_service.h"

namespace mooncake::test {

namespace fs = std::filesystem;

namespace {

constexpr uint32_t kPartition = 7;
constexpr std::string_view kSnapshotId = "9-12345";

// Deterministic filler: byte i is (i + seed) % 251, so an off-by-one in a
// slice boundary shows up as a content mismatch.
std::vector<uint8_t> MakeBytes(size_t size, uint8_t seed = 0) {
    std::vector<uint8_t> data(size);
    for (size_t index = 0; index < size; ++index) {
        data[index] = static_cast<uint8_t>((index + seed) % 251);
    }
    return data;
}

}  // namespace

class PartitionSnapshotRpcServiceTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("PartitionSnapshotRpcServiceTest");
        FLAGS_logtostderr = true;

        // Create a unique temporary directory.
        std::string tmpl = (fs::temp_directory_path() /
                            "partition_snapshot_rpc_service_test_XXXXXX")
                               .string();
        char* dir = mkdtemp(tmpl.data());
        ASSERT_NE(dir, nullptr) << "Failed to create temp directory";
        tmp_dir_ = dir;

        store_ = std::make_unique<LocalFileSnapshotObjectStore>(tmp_dir_);
        // The service keeps a reference to the cluster id, so the member must
        // outlive it; members are destroyed in reverse declaration order.
        service_ = std::make_unique<PartitionSnapshotRpcService>(
            cluster_id_, store_.get());
    }

    void TearDown() override {
        service_.reset();
        store_.reset();
        if (!tmp_dir_.empty() && fs::exists(tmp_dir_)) {
            fs::remove_all(tmp_dir_);
        }
        google::ShutdownGoogleLogging();
    }

    // mooncake_master_snapshot/<cluster>/p/<partition>/snapshots
    std::string RootFor(uint32_t partition) const {
        return ha::BuildBatchOpLogSnapshotRoot(
            cluster_id_, PartitionOpLogSourceId(partition));
    }

    std::string ChunkKey(uint32_t partition, uint64_t chunk_index) const {
        return ha::BuildBatchOpLogSnapshotObjectChunkKey(
            RootFor(partition), kSnapshotId, chunk_index);
    }

    // <root>/<snapshot id>/<artifact>, for artifacts that have no builder.
    std::string ArtifactKey(uint32_t partition,
                            std::string_view artifact) const {
        return RootFor(partition) + "/" + std::string(kSnapshotId) + "/" +
               std::string(artifact);
    }

    void Upload(const std::string& key, const std::vector<uint8_t>& data) {
        auto uploaded = store_->UploadBuffer(key, data);
        ASSERT_TRUE(uploaded.has_value()) << uploaded.error();
    }

    // Fails the test when the request is accepted.
    void ExpectError(const std::string& cluster, uint32_t partition,
                     const std::string& key, uint64_t offset, uint64_t length,
                     ErrorCode expected) {
        const auto result =
            service_->Read(cluster, partition, key, offset, length);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), expected);
    }

    void ExpectInvalidParams(const std::string& key,
                             uint32_t partition = kPartition,
                             uint64_t offset = 0, uint64_t length = 1) {
        ExpectError(cluster_id_, partition, key, offset, length,
                    ErrorCode::INVALID_PARAMS);
    }

    std::string cluster_id_{"cluster-a"};
    std::string tmp_dir_;
    std::unique_ptr<LocalFileSnapshotObjectStore> store_;
    std::unique_ptr<PartitionSnapshotRpcService> service_;
};

// ========== Successful reads ==========

TEST_F(PartitionSnapshotRpcServiceTest, ReadsFullArtifact) {
    const auto key = ChunkKey(kPartition, 7);
    const auto data = MakeBytes(32);
    Upload(key, data);

    const auto full =
        service_->Read(cluster_id_, kPartition, key, 0, data.size());
    ASSERT_TRUE(full.has_value());
    EXPECT_EQ(full->first, data.size());
    EXPECT_EQ(full->second, data);

    // A length past the end is clamped to the bytes that remain.
    const auto clamped = service_->Read(cluster_id_, kPartition, key, 0, 1024);
    ASSERT_TRUE(clamped.has_value());
    EXPECT_EQ(clamped->first, data.size());
    EXPECT_EQ(clamped->second, data);
}

TEST_F(PartitionSnapshotRpcServiceTest, ReadsPartialSliceAtOffset) {
    const auto key = ChunkKey(kPartition, 3);
    const auto data = MakeBytes(40, 5);
    Upload(key, data);

    const auto middle = service_->Read(cluster_id_, kPartition, key, 5, 10);
    ASSERT_TRUE(middle.has_value());
    EXPECT_EQ(middle->first, data.size());
    EXPECT_EQ(middle->second,
              std::vector<uint8_t>(data.begin() + 5, data.begin() + 15));

    // The tail is truncated at the end of the file.
    const auto tail = service_->Read(cluster_id_, kPartition, key,
                                     data.size() - 3, 100);
    ASSERT_TRUE(tail.has_value());
    EXPECT_EQ(tail->first, data.size());
    EXPECT_EQ(tail->second, std::vector<uint8_t>(data.end() - 3, data.end()));
}

TEST_F(PartitionSnapshotRpcServiceTest, ReadsEmptySliceAtEndOfFile) {
    const auto key = ChunkKey(kPartition, 0);
    const auto data = MakeBytes(16);
    Upload(key, data);

    // offset == stored size is the end of the file, not past it.
    const auto at_eof =
        service_->Read(cluster_id_, kPartition, key, data.size(), 8);
    ASSERT_TRUE(at_eof.has_value());
    EXPECT_EQ(at_eof->first, data.size());
    EXPECT_TRUE(at_eof->second.empty());

    const auto zero_length = service_->Read(cluster_id_, kPartition, key, 0, 0);
    ASSERT_TRUE(zero_length.has_value());
    EXPECT_EQ(zero_length->first, data.size());
    EXPECT_TRUE(zero_length->second.empty());
}

TEST_F(PartitionSnapshotRpcServiceTest, AcceptsEveryFixedArtifactName) {
    const auto root = RootFor(kPartition);
    const std::vector<std::string> keys = {
        ha::BuildBatchOpLogSnapshotDescriptorKey(root, kSnapshotId),
        ha::BuildBatchOpLogSnapshotManifestKey(root, kSnapshotId),
        ha::BuildBatchOpLogSnapshotSegmentsKey(root, kSnapshotId),
        ha::BuildBatchOpLogSnapshotVSegmentPartitionsKey(root, kSnapshotId),
        ha::BuildBatchOpLogSnapshotWeightMetadataKey(root, kSnapshotId),
        ha::BuildBatchOpLogSnapshotObjectStorageKey(root, kSnapshotId),
    };

    uint8_t seed = 0;
    for (const auto& key : keys) {
        SCOPED_TRACE(key);
        const auto data = MakeBytes(8, seed++);
        Upload(key, data);

        const auto result =
            service_->Read(cluster_id_, kPartition, key, 0, data.size());
        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(result->first, data.size());
        EXPECT_EQ(result->second, data);
    }
}

TEST_F(PartitionSnapshotRpcServiceTest, AcceptsCanonicalObjectChunkKeys) {
    const uint64_t chunk_indices[] = {0, 7, UINT64_MAX};
    for (const uint64_t chunk_index : chunk_indices) {
        const auto key = ChunkKey(kPartition, chunk_index);
        SCOPED_TRACE(key);
        const auto data = MakeBytes(12, static_cast<uint8_t>(chunk_index));
        Upload(key, data);

        const auto result =
            service_->Read(cluster_id_, kPartition, key, 0, data.size());
        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(result->first, data.size());
        EXPECT_EQ(result->second, data);
    }
}

// ========== Store failures ==========

TEST_F(PartitionSnapshotRpcServiceTest, ReportsMissingArtifactAsObjectNotFound) {
    // Well-formed artifact keys that were never uploaded.
    ExpectError(cluster_id_, kPartition, ChunkKey(kPartition, 9), 0, 1,
                ErrorCode::OBJECT_NOT_FOUND);
    ExpectError(cluster_id_, kPartition,
                ha::BuildBatchOpLogSnapshotManifestKey(RootFor(kPartition),
                                                      kSnapshotId),
                0, 1, ErrorCode::OBJECT_NOT_FOUND);
    // The missing file is reported before the offset is examined.
    ExpectError(cluster_id_, kPartition, ChunkKey(kPartition, 10), 4096, 1,
                ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(PartitionSnapshotRpcServiceTest,
       ReportsSliceOutsideTheFileAsInternalError) {
    const auto key = ChunkKey(kPartition, 1);
    const auto data = MakeBytes(16);
    Upload(key, data);

    // The store error is not a not-found error, so it maps to INTERNAL_ERROR.
    ExpectError(cluster_id_, kPartition, key, data.size() + 1, 1,
                ErrorCode::INTERNAL_ERROR);
    ExpectError(cluster_id_, kPartition, key, UINT64_MAX, 1,
                ErrorCode::INTERNAL_ERROR);
}

TEST_F(PartitionSnapshotRpcServiceTest, ReturnsObjectNotFoundWithoutAStore) {
    PartitionSnapshotRpcService without_store(cluster_id_, nullptr);

    const auto key = ChunkKey(kPartition, 7);
    const auto missing = without_store.Read(cluster_id_, kPartition, key, 0, 1);
    ASSERT_FALSE(missing.has_value());
    EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);

    // Request validation still runs before the missing store is noticed.
    const auto wrong_cluster =
        without_store.Read("cluster-b", kPartition, key, 0, 1);
    ASSERT_FALSE(wrong_cluster.has_value());
    EXPECT_EQ(wrong_cluster.error(), ErrorCode::INVALID_PARAMS);
}

// ========== Request validation ==========

TEST_F(PartitionSnapshotRpcServiceTest, RejectsRequestsForAnotherCluster) {
    const auto key = ChunkKey(kPartition, 7);
    Upload(key, MakeBytes(8));

    ExpectError("cluster-b", kPartition, key, 0, 1, ErrorCode::INVALID_PARAMS);
    ExpectError("", kPartition, key, 0, 1, ErrorCode::INVALID_PARAMS);
    // The cluster id is compared verbatim: a trailing slash is a mismatch.
    ExpectError("cluster-a/", kPartition, key, 0, 1,
                ErrorCode::INVALID_PARAMS);

    const auto own = service_->Read(cluster_id_, kPartition, key, 0, 8);
    ASSERT_TRUE(own.has_value());
    EXPECT_EQ(own->second.size(), 8u);
}

TEST_F(PartitionSnapshotRpcServiceTest, RejectsPartitionOutOfRange) {
    const auto data = MakeBytes(8);
    const auto last_partition =
        static_cast<uint32_t>(cvm::kPartitionCount) - 1;
    const auto last_key = ChunkKey(last_partition, 7);
    const auto first_key = ChunkKey(0, 7);
    Upload(last_key, data);
    Upload(first_key, data);

    const auto last = service_->Read(cluster_id_, last_partition, last_key, 0,
                                     data.size());
    ASSERT_TRUE(last.has_value());
    EXPECT_EQ(last->second, data);

    const auto first =
        service_->Read(cluster_id_, 0, first_key, 0, data.size());
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->second, data);

    // kPartitionCount itself is out of range, and so is anything above it.
    ExpectError(cluster_id_, static_cast<uint32_t>(cvm::kPartitionCount),
                last_key, 0, 1, ErrorCode::INVALID_PARAMS);
    ExpectError(cluster_id_, UINT32_MAX, last_key, 0, 1,
                ErrorCode::INVALID_PARAMS);
}

TEST_F(PartitionSnapshotRpcServiceTest, EnforcesThePeerReadByteLimit) {
    const auto key = ChunkKey(kPartition, 7);
    auto data = MakeBytes(kSnapshotPeerReadBytes + 5, 3);
    data.back() = 99;
    Upload(key, data);

    // The exact limit is accepted.
    const auto head = service_->Read(cluster_id_, kPartition, key, 0,
                                     kSnapshotPeerReadBytes);
    ASSERT_TRUE(head.has_value());
    EXPECT_EQ(head->first, data.size());
    EXPECT_EQ(head->second.size(), kSnapshotPeerReadBytes);
    EXPECT_EQ(head->second.front(), data.front());
    EXPECT_EQ(head->second.back(), data[kSnapshotPeerReadBytes - 1]);

    const auto tail =
        service_->Read(cluster_id_, kPartition, key, kSnapshotPeerReadBytes,
                       kSnapshotPeerReadBytes);
    ASSERT_TRUE(tail.has_value());
    EXPECT_EQ(tail->first, data.size());
    EXPECT_EQ(tail->second, std::vector<uint8_t>(data.end() - 5, data.end()));

    // One byte over the limit is rejected before the store is consulted.
    ExpectError(cluster_id_, kPartition, key, 0, kSnapshotPeerReadBytes + 1,
                ErrorCode::INVALID_PARAMS);
    ExpectError(cluster_id_, kPartition, key, 0, UINT64_MAX,
                ErrorCode::INVALID_PARAMS);
}

// ========== Artifact key validation ==========

TEST_F(PartitionSnapshotRpcServiceTest, RejectsKeysOutsideTheSnapshotRoot) {
    const auto root = RootFor(kPartition);
    const auto prefix = root + "/";

    ExpectInvalidParams("");
    ExpectInvalidParams(root);
    ExpectInvalidParams(prefix);
    ExpectInvalidParams(prefix + std::string(kSnapshotId));  // no artifact

    // Another partition's snapshot root.
    ExpectInvalidParams(ChunkKey(kPartition + 1, 7));
    // Another cluster's snapshot root.
    ExpectInvalidParams(
        ha::BuildBatchOpLogSnapshotRoot(
            "cluster-b", PartitionOpLogSourceId(kPartition)) +
        "/" + std::string(kSnapshotId) + "/descriptor.json");
    // The cluster-level (non-partition) layout is not served here.
    ExpectInvalidParams(ha::BuildBatchOpLogSnapshotDescriptorKey(
        ha::BuildBatchOpLogSnapshotRoot(cluster_id_), kSnapshotId));

    // Path traversal attempts that still start with the snapshot root.
    ExpectInvalidParams(prefix +
                        "../../p/8/snapshots/9-12345/descriptor.json");
    ExpectInvalidParams(prefix + "9-12345/../../../../etc/passwd");
    ExpectInvalidParams(prefix + "9-12345/objects/../../../../etc/passwd");
}

TEST_F(PartitionSnapshotRpcServiceTest, RejectsInvalidSnapshotIdSegment) {
    const auto prefix = RootFor(kPartition) + "/";
    for (const std::string& snapshot :
         {std::string("snapshot"),    // no '-' separator
          std::string("9"),           // batch id only
          std::string("9-0"),         // lease id must be positive
          std::string("09-12345"),    // non-canonical batch id
          std::string("9-12345-1"),   // more than one '-'
          std::string("9-x"),         // lease id is not a number
          std::string("9-12345x"),    // trailing garbage in the lease id
          std::string("-12345"),      // empty batch id
          std::string()}) {           // empty snapshot id
        SCOPED_TRACE(snapshot);
        ExpectInvalidParams(prefix + snapshot + "/descriptor.json");
    }

    // Control: the widest canonical snapshot id is accepted.
    const std::string widest = "18446744073709551615-9223372036854775807";
    const auto key = prefix + widest + "/descriptor.json";
    const auto data = MakeBytes(4);
    Upload(key, data);
    const auto result =
        service_->Read(cluster_id_, kPartition, key, 0, data.size());
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(result->second, data);
}

TEST_F(PartitionSnapshotRpcServiceTest, RejectsMalformedObjectChunkKeys) {
    for (const std::string& artifact :
         {std::string("objects/007.bin"),      // non-canonical index
          std::string("objects/.bin"),          // empty index
          std::string("objects/abc.bin"),       // not a number
          std::string("objects/-1.bin"),        // negative index
          std::string("objects/+1.bin"),        // signed prefix
          std::string("objects/7x.bin"),        // trailing garbage
          std::string("objects/18446744073709551616.bin"),  // overflows uint64
          std::string("objects/7.json"),        // wrong suffix
          std::string("objects/7.bin/extra"),   // extra path segment
          std::string("objects/../7.bin"),      // traversal
          std::string("chunks/7.bin"),          // wrong directory
          std::string("objects"),               // no index at all
          std::string()}) {                     // empty artifact
        SCOPED_TRACE(artifact);
        ExpectInvalidParams(ArtifactKey(kPartition, artifact));
    }
}

TEST_F(PartitionSnapshotRpcServiceTest, RejectsKeysLongerThanTheCap) {
    const auto prefix = RootFor(kPartition) + "/";
    ASSERT_LT(prefix.size(), 512u);

    // 512 bytes is the cap: one byte more is rejected before the shape of the
    // key is examined.
    const std::string just_over =
        prefix + std::string(513 - prefix.size(), 'x');
    ASSERT_EQ(just_over.size(), 513u);
    ExpectInvalidParams(just_over);

    // Exactly 512 bytes passes the size check and is rejected on shape.
    const std::string at_cap = prefix + std::string(512 - prefix.size(), 'x');
    ASSERT_EQ(at_cap.size(), 512u);
    ExpectInvalidParams(at_cap);

    // A canonical artifact key stays far below the cap.
    EXPECT_LT(ChunkKey(kPartition, 7).size(), 512u);
}

TEST_F(PartitionSnapshotRpcServiceTest,
       RejectsEverythingWhenTheClusterIdCannotBuildARoot) {
    const auto key = ChunkKey(kPartition, 7);
    Upload(key, MakeBytes(8));

    // The service keeps a reference to the cluster id, so it must outlive
    // the service.
    const std::string invalid_cluster = "bad/cluster";
    ASSERT_TRUE(
        ha::BuildBatchOpLogSnapshotRoot(invalid_cluster,
                                        PartitionOpLogSourceId(kPartition))
            .empty());
    PartitionSnapshotRpcService invalid_service(invalid_cluster, store_.get());
    const auto rejected =
        invalid_service.Read(invalid_cluster, kPartition, key, 0, 1);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error(), ErrorCode::INVALID_PARAMS);

    const std::string empty_cluster;
    PartitionSnapshotRpcService empty_service(empty_cluster, store_.get());
    const auto empty_rejected = empty_service.Read("", kPartition, key, 0, 1);
    ASSERT_FALSE(empty_rejected.has_value());
    EXPECT_EQ(empty_rejected.error(), ErrorCode::INVALID_PARAMS);
}

}  // namespace mooncake::test
