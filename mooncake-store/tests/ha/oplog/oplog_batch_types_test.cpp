#include "ha/oplog/oplog_batch_types.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace mooncake::test {

namespace {

OpLogEntry MakeEntry(uint64_t seq, OpType type = OpType::PUT_END,
                     std::string key = "key", std::string payload = "value") {
    OpLogEntry entry;
    entry.sequence_id = seq;
    entry.timestamp_ms = 1234567890;
    entry.op_type = type;
    entry.tenant_id = "tenant";
    entry.object_key = std::move(key);
    entry.payload = std::move(payload);
    return entry;
}

OpLogBatchRecord MakeBatch(uint64_t batch_id, std::vector<OpLogEntry> entries) {
    OpLogBatchRecord batch;
    batch.batch_id = batch_id;
    batch.entries = std::move(entries);
    batch.first_seq = batch.entries.front().sequence_id;
    batch.last_seq = batch.entries.back().sequence_id;
    return batch;
}

}  // namespace

// ---------------------------------------------------------------------------
// ValidateOpLogBatchRecordShape
// ---------------------------------------------------------------------------

TEST(OpLogBatchTypesRecordShapeTest, AcceptsSingleEntryBatch) {
    const auto batch = MakeBatch(1, {MakeEntry(1)});

    std::string reason = "stale";
    EXPECT_TRUE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogBatchTypesRecordShapeTest, AcceptsMultiEntryBatch) {
    const auto batch =
        MakeBatch(42, {MakeEntry(10), MakeEntry(11), MakeEntry(12)});

    std::string reason;
    EXPECT_TRUE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_TRUE(reason.empty());
    EXPECT_EQ(10u, batch.first_seq);
    EXPECT_EQ(12u, batch.last_seq);
    EXPECT_EQ(3u, batch.entries.size());
}

TEST(OpLogBatchTypesRecordShapeTest, AcceptsBatchEndingAtMaxSequence) {
    const auto batch =
        MakeBatch(1, {MakeEntry(UINT64_MAX - 1), MakeEntry(UINT64_MAX)});

    std::string reason;
    EXPECT_TRUE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogBatchTypesRecordShapeTest, IgnoresRecordAndEntryChecksums) {
    auto batch = MakeBatch(3, {MakeEntry(1), MakeEntry(2)});
    batch.checksum = 0;
    batch.entries[0].checksum = 0;
    batch.entries[0].prefix_hash = 0;
    batch.entries[1].checksum = 0xDEADBEEFu;
    batch.entries[1].prefix_hash = 0x12345678u;

    std::string reason;
    EXPECT_TRUE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_TRUE(reason.empty());

    batch.checksum = 0xFEEDFACEu;
    EXPECT_TRUE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogBatchTypesRecordShapeTest, RejectsUnsupportedSchemaVersion) {
    const uint32_t versions[] = {0u, kOpLogBatchRecordSchemaVersion + 1,
                                 UINT32_MAX};

    for (const uint32_t schema_version : versions) {
        auto batch = MakeBatch(1, {MakeEntry(1)});
        batch.schema_version = schema_version;

        std::string reason;
        EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason))
            << "schema_version=" << schema_version;
        EXPECT_EQ("unsupported schema_version", reason)
            << "schema_version=" << schema_version;
    }
}

TEST(OpLogBatchTypesRecordShapeTest, RejectsZeroBatchId) {
    auto batch = MakeBatch(1, {MakeEntry(1)});
    batch.batch_id = 0;

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_EQ("batch_id must be non-zero", reason);
}

TEST(OpLogBatchTypesRecordShapeTest, RejectsZeroFirstSeq) {
    auto batch = MakeBatch(1, {MakeEntry(1)});
    batch.first_seq = 0;

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_EQ("first_seq must be non-zero", reason);
}

TEST(OpLogBatchTypesRecordShapeTest, RejectsEmptyEntries) {
    OpLogBatchRecord batch;
    batch.batch_id = 1;
    batch.first_seq = 1;
    batch.last_seq = 1;

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_EQ("batch entries must not be empty", reason);
}

TEST(OpLogBatchTypesRecordShapeTest, RejectsFirstSeqMismatch) {
    auto batch = MakeBatch(1, {MakeEntry(2)});
    batch.first_seq = 1;

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_EQ("first_seq does not match first entry sequence", reason);
}

TEST(OpLogBatchTypesRecordShapeTest, RejectsLastSeqMismatch) {
    auto batch = MakeBatch(1, {MakeEntry(1)});
    batch.last_seq = 2;

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_EQ("last_seq does not match last entry sequence", reason);
}

TEST(OpLogBatchTypesRecordShapeTest, RejectsInvertedSequenceRange) {
    // Front and back entries still match first_seq / last_seq, so this only
    // trips the "last_seq < first_seq" half of the range check.
    const auto batch = MakeBatch(1, {MakeEntry(5), MakeEntry(3)});

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_EQ("batch sequence range does not match entry count", reason);
}

TEST(OpLogBatchTypesRecordShapeTest, RejectsSpanNotMatchingEntryCount) {
    const auto batch = MakeBatch(1, {MakeEntry(1), MakeEntry(3)});

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_EQ("batch sequence range does not match entry count", reason);
}

TEST(OpLogBatchTypesRecordShapeTest, RejectsNonContiguousInteriorEntry) {
    // first_seq / last_seq match the boundary entries and the span matches the
    // entry count, so only the per-entry contiguity loop can reject this.
    const auto batch =
        MakeBatch(1, {MakeEntry(1), MakeEntry(3), MakeEntry(3)});

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_EQ("entry sequences must be contiguous", reason);
}

TEST(OpLogBatchTypesRecordShapeTest, PropagatesEntryValidationFailure) {
    auto batch = MakeBatch(1, {MakeEntry(1), MakeEntry(2)});
    batch.entries[1].op_type = static_cast<OpType>(0);

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_EQ("op_type is outside the valid enum range", reason);

    auto oversized = MakeBatch(1, {MakeEntry(1), MakeEntry(2)});
    oversized.entries[0].object_key.assign(kMaxOpLogObjectKeySize + 1, 'x');
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(oversized, &reason));
    EXPECT_NE(std::string::npos, reason.find("object_key too large"));
}

TEST(OpLogBatchTypesRecordShapeTest, ValidatesWithoutReasonOutput) {
    const auto valid = MakeBatch(1, {MakeEntry(1), MakeEntry(2)});
    EXPECT_TRUE(ValidateOpLogBatchRecordShape(valid));

    auto invalid_batch_id = valid;
    invalid_batch_id.batch_id = 0;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(invalid_batch_id));

    auto invalid_entry = valid;
    invalid_entry.entries[1].tenant_id = "_reserved";
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(invalid_entry));
}

// ---------------------------------------------------------------------------
// ValidateOpLogBatchEntry
// ---------------------------------------------------------------------------

TEST(OpLogBatchTypesEntryTest, AcceptsDefaultEntry) {
    const OpLogEntry entry{};

    EXPECT_EQ(OpType::PUT_END, entry.op_type);
    EXPECT_EQ("default", entry.tenant_id);
    EXPECT_EQ(UINT32_MAX, entry.cvm_partition_id);

    std::string reason = "stale";
    EXPECT_TRUE(ValidateOpLogBatchEntry(entry, &reason));
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogBatchTypesEntryTest, AcceptsEveryDefinedOpType) {
    const uint32_t max_op_type = static_cast<uint32_t>(OpType::OP_TYPE_MAX);
    ASSERT_EQ(static_cast<uint32_t>(OpType::VSEGMENT_RELEASE) + 1, max_op_type);

    for (uint32_t raw = 1; raw < max_op_type; ++raw) {
        const OpLogEntry entry = MakeEntry(1, static_cast<OpType>(raw));

        std::string reason;
        EXPECT_TRUE(ValidateOpLogBatchEntry(entry, &reason))
            << "op_type=" << raw;
        EXPECT_TRUE(reason.empty()) << "op_type=" << raw;
    }
}

TEST(OpLogBatchTypesEntryTest, RejectsOpTypeBelowRange) {
    const OpLogEntry entry = MakeEntry(1, static_cast<OpType>(0));

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchEntry(entry, &reason));
    EXPECT_EQ("op_type is outside the valid enum range", reason);
}

TEST(OpLogBatchTypesEntryTest, RejectsOpTypeAtOrAboveMax) {
    const uint32_t out_of_range[] = {
        static_cast<uint32_t>(OpType::OP_TYPE_MAX), 17u, 255u};

    for (const uint32_t raw : out_of_range) {
        const OpLogEntry entry = MakeEntry(1, static_cast<OpType>(raw));

        std::string reason;
        EXPECT_FALSE(ValidateOpLogBatchEntry(entry, &reason))
            << "op_type=" << raw;
        EXPECT_EQ("op_type is outside the valid enum range", reason)
            << "op_type=" << raw;
    }
}

TEST(OpLogBatchTypesEntryTest, RejectsReservedTenantPrefix) {
    OpLogEntry entry = MakeEntry(1);
    entry.tenant_id = "_reserved";

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchEntry(entry, &reason));
    EXPECT_EQ("tenant_id is empty or invalid", reason);
}

TEST(OpLogBatchTypesEntryTest, RejectsTenantWithControlCharacters) {
    const std::string invalid_tenants[] = {
        std::string("bad\ntenant"),
        std::string("bad\0tenant", 10),
        std::string("bad\x1f") + "tenant",
        std::string("bad\x7f"),
    };

    for (const std::string& tenant : invalid_tenants) {
        OpLogEntry entry = MakeEntry(1);
        entry.tenant_id = tenant;

        std::string reason;
        EXPECT_FALSE(ValidateOpLogBatchEntry(entry, &reason))
            << "tenant_id size=" << tenant.size();
        EXPECT_EQ("tenant_id is empty or invalid", reason)
            << "tenant_id size=" << tenant.size();
    }
}

TEST(OpLogBatchTypesEntryTest, AcceptsTenantAtPrintableBoundary) {
    OpLogEntry entry = MakeEntry(1);
    entry.tenant_id = "tenant with space";

    std::string reason;
    EXPECT_TRUE(ValidateOpLogBatchEntry(entry, &reason));
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogBatchTypesEntryTest, TreatsEmptyTenantIdAsDefault) {
    // TenantId maps an empty raw value to the default tenant, so the
    // "tenant_id is empty or invalid" branch only fires for non-empty ids.
    OpLogEntry entry = MakeEntry(1);
    entry.tenant_id.clear();

    std::string reason;
    EXPECT_TRUE(ValidateOpLogBatchEntry(entry, &reason));
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogBatchTypesEntryTest, RejectsObjectStorageMutationWithoutKey) {
    const OpLogEntry entry = MakeEntry(1, OpType::OBJECT_STORAGE_MUTATION, "");

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchEntry(entry, &reason));
    EXPECT_EQ("object storage mutation requires a non-empty key", reason);
}

TEST(OpLogBatchTypesEntryTest, AcceptsObjectStorageMutationWithKey) {
    const OpLogEntry entry =
        MakeEntry(1, OpType::OBJECT_STORAGE_MUTATION, "obj-key", "payload");

    std::string reason;
    EXPECT_TRUE(ValidateOpLogBatchEntry(entry, &reason));
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogBatchTypesEntryTest, AllowsEmptyKeyAndPayloadForOtherOpTypes) {
    const OpType types[] = {OpType::PUT_END,          OpType::PUT_REVOKE,
                            OpType::REMOVE,           OpType::LEASE_RENEW,
                            OpType::SEGMENT_MOUNT,    OpType::SEGMENT_UNMOUNT,
                            OpType::VSEGMENT_RESERVE, OpType::VSEGMENT_RELEASE};

    for (const OpType type : types) {
        const OpLogEntry entry = MakeEntry(1, type, "", "");

        std::string reason;
        EXPECT_TRUE(ValidateOpLogBatchEntry(entry, &reason))
            << "op_type=" << static_cast<uint32_t>(type);
        EXPECT_TRUE(reason.empty())
            << "op_type=" << static_cast<uint32_t>(type);
    }
}

TEST(OpLogBatchTypesEntryTest, AcceptsMaximumSizedObjectKeyAndPayload) {
    OpLogEntry entry = MakeEntry(1);
    entry.object_key.assign(kMaxOpLogObjectKeySize, 'k');
    entry.payload.assign(kMaxOpLogPayloadSize, 'p');

    std::string reason;
    EXPECT_TRUE(ValidateOpLogBatchEntry(entry, &reason));
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogBatchTypesEntryTest, RejectsOversizedObjectKey) {
    OpLogEntry entry = MakeEntry(1);
    entry.object_key.assign(kMaxOpLogObjectKeySize + 1, 'k');

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchEntry(entry, &reason));
    EXPECT_NE(std::string::npos, reason.find("object_key too large"));
    EXPECT_NE(std::string::npos, reason.find("4097"));

    // A non-empty oversized key reports the size failure, not the
    // object-storage key failure.
    OpLogEntry mutation = MakeEntry(1, OpType::OBJECT_STORAGE_MUTATION);
    mutation.object_key.assign(kMaxOpLogObjectKeySize + 1, 'k');
    EXPECT_FALSE(ValidateOpLogBatchEntry(mutation, &reason));
    EXPECT_NE(std::string::npos, reason.find("object_key too large"));
}

TEST(OpLogBatchTypesEntryTest, RejectsOversizedPayload) {
    OpLogEntry entry = MakeEntry(1);
    entry.payload.assign(kMaxOpLogPayloadSize + 1, 'p');

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchEntry(entry, &reason));
    EXPECT_NE(std::string::npos, reason.find("payload too large"));
    EXPECT_NE(std::string::npos, reason.find("10485761"));
}

TEST(OpLogBatchTypesEntryTest, IgnoresChecksumAndSequenceFields) {
    OpLogEntry entry = MakeEntry(1);
    entry.sequence_id = 0;
    entry.timestamp_ms = 0;
    entry.checksum = 0xDEADBEEFu;
    entry.prefix_hash = 0x12345678u;
    entry.cvm_partition_id = UINT32_MAX;
    entry.cvm_owner_epoch = 7;

    std::string reason;
    EXPECT_TRUE(ValidateOpLogBatchEntry(entry, &reason));
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogBatchTypesEntryTest, ValidatesWithoutReasonOutput) {
    EXPECT_TRUE(ValidateOpLogBatchEntry(MakeEntry(1)));
    EXPECT_FALSE(
        ValidateOpLogBatchEntry(MakeEntry(1, static_cast<OpType>(0))));
    EXPECT_FALSE(
        ValidateOpLogBatchEntry(MakeEntry(1, OpType::OBJECT_STORAGE_MUTATION,
                                          "")));
}

// ---------------------------------------------------------------------------
// ValidateOpLogBatchClusterId
// ---------------------------------------------------------------------------

TEST(OpLogBatchTypesClusterIdTest, AcceptsValidClusterIdAndClearsReason) {
    std::string reason = "stale";
    EXPECT_TRUE(ValidateOpLogBatchClusterId("clusterA", &reason));
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogBatchTypesClusterIdTest, AcceptsAllowedCharacterSet) {
    const std::string ids[] = {"a",
                               "0",
                               "cluster-a_b.c",
                               "0123456789",
                               "ABCDEFGHIJKLMNOPQRSTUVWXYZ",
                               "abcdefghijklmnopqrstuvwxyz",
                               "_",
                               "-",
                               "."};

    for (const std::string& id : ids) {
        std::string reason;
        EXPECT_TRUE(ValidateOpLogBatchClusterId(id, &reason)) << "id=" << id;
        EXPECT_TRUE(reason.empty()) << "id=" << id;
    }
}

TEST(OpLogBatchTypesClusterIdTest, NormalizesTrailingSlashes) {
    const std::string ids[] = {"clusterA/", "clusterA//", "clusterA///"};

    for (const std::string& id : ids) {
        std::string reason;
        EXPECT_TRUE(ValidateOpLogBatchClusterId(id, &reason)) << "id=" << id;
        EXPECT_TRUE(reason.empty()) << "id=" << id;
    }
}

TEST(OpLogBatchTypesClusterIdTest, AcceptsMaximumLengthClusterId) {
    const std::string max_id(128, 'a');
    std::string reason;
    EXPECT_TRUE(ValidateOpLogBatchClusterId(max_id, &reason));
    EXPECT_TRUE(reason.empty());

    const std::string too_long(129, 'a');
    EXPECT_FALSE(ValidateOpLogBatchClusterId(too_long, &reason));
    EXPECT_EQ("invalid cluster_id", reason);
}

TEST(OpLogBatchTypesClusterIdTest, RejectsEmptyAndSlashOnlyClusterId) {
    const std::string ids[] = {"", "/", "///"};

    for (const std::string& id : ids) {
        std::string reason;
        EXPECT_FALSE(ValidateOpLogBatchClusterId(id, &reason)) << "id=" << id;
        EXPECT_EQ("invalid cluster_id", reason) << "id=" << id;
    }
}

TEST(OpLogBatchTypesClusterIdTest, RejectsSlashesInsideClusterId) {
    const std::string ids[] = {"bad/cluster", "/cluster", "clu//ster",
                               "cluster/one/"};

    for (const std::string& id : ids) {
        std::string reason;
        EXPECT_FALSE(ValidateOpLogBatchClusterId(id, &reason)) << "id=" << id;
        EXPECT_EQ("invalid cluster_id", reason) << "id=" << id;
    }
}

TEST(OpLogBatchTypesClusterIdTest, RejectsInvalidCharacters) {
    const std::string ids[] = {
        "bad cluster", "cluster:A", "cluster@a", "cluster+a",
        std::string("clus") + '\xff' + "ter", "cluster\n"};

    for (const std::string& id : ids) {
        std::string reason;
        EXPECT_FALSE(ValidateOpLogBatchClusterId(id, &reason))
            << "id size=" << id.size();
        EXPECT_EQ("invalid cluster_id", reason) << "id size=" << id.size();
    }
}

TEST(OpLogBatchTypesClusterIdTest, OverwritesStaleReasonOnFailure) {
    std::string reason = "stale";
    EXPECT_FALSE(ValidateOpLogBatchClusterId("bad/cluster", &reason));
    EXPECT_EQ("invalid cluster_id", reason);
}

TEST(OpLogBatchTypesClusterIdTest, ValidatesWithoutReasonOutput) {
    EXPECT_TRUE(ValidateOpLogBatchClusterId("clusterA"));
    EXPECT_FALSE(ValidateOpLogBatchClusterId("bad/cluster"));
    EXPECT_FALSE(ValidateOpLogBatchClusterId(""));
}

// ---------------------------------------------------------------------------
// FormatOpLogBatchId / PartitionOpLogSourceId
// ---------------------------------------------------------------------------

TEST(OpLogBatchTypesIdFormatTest, PadsBatchIdToFixedWidth) {
    EXPECT_EQ("00000000000000000000", FormatOpLogBatchId(0));
    EXPECT_EQ("00000000000000000001", FormatOpLogBatchId(1));
    EXPECT_EQ("00000000000000000009", FormatOpLogBatchId(9));
    EXPECT_EQ("00000000000000000042", FormatOpLogBatchId(42));
    EXPECT_EQ(static_cast<size_t>(kOpLogBatchIdWidth),
              FormatOpLogBatchId(7).size());
}

TEST(OpLogBatchTypesIdFormatTest, KeepsFullWidthForLargestBatchIds) {
    EXPECT_EQ("18446744073709551615", FormatOpLogBatchId(UINT64_MAX));
    EXPECT_EQ("10000000000000000000",
              FormatOpLogBatchId(10000000000000000000ULL));
    EXPECT_EQ(static_cast<size_t>(kOpLogBatchIdWidth),
              FormatOpLogBatchId(UINT64_MAX).size());
}

TEST(OpLogBatchTypesIdFormatTest, PreservesNumericOrderLexicographically) {
    EXPECT_LT(FormatOpLogBatchId(1), FormatOpLogBatchId(2));
    EXPECT_LT(FormatOpLogBatchId(9), FormatOpLogBatchId(10));
    EXPECT_LT(FormatOpLogBatchId(10), FormatOpLogBatchId(1000));
    EXPECT_LT(FormatOpLogBatchId(1000), FormatOpLogBatchId(UINT64_MAX - 1));
    EXPECT_LT(FormatOpLogBatchId(UINT64_MAX - 1),
              FormatOpLogBatchId(UINT64_MAX));
}

TEST(OpLogBatchTypesIdFormatTest, FormatsPartitionSourceId) {
    EXPECT_EQ("p/0", PartitionOpLogSourceId(0));
    EXPECT_EQ("p/7", PartitionOpLogSourceId(7));
    EXPECT_EQ("p/4294967295", PartitionOpLogSourceId(UINT32_MAX));
}

// ---------------------------------------------------------------------------
// Key builders
// ---------------------------------------------------------------------------

TEST(OpLogBatchTypesKeyTest, BuildsSingleMasterBatchRecordKey) {
    EXPECT_EQ("/oplog/clusterA/batches/00000000000000000001",
              BuildBatchRecordKey("clusterA", 1));
    // batch_id is padded, not validated.
    EXPECT_EQ("/oplog/clusterA/batches/00000000000000000000",
              BuildBatchRecordKey("clusterA", 0));
    EXPECT_EQ("/oplog/clusterA/batches/18446744073709551615",
              BuildBatchRecordKey("clusterA", UINT64_MAX));
}

TEST(OpLogBatchTypesKeyTest, BuildsPerSourceBatchRecordKey) {
    EXPECT_EQ("/oplog/clusterA/p/3/batches/00000000000000000001",
              BuildBatchRecordKey("clusterA", 1, PartitionOpLogSourceId(3)));
    EXPECT_EQ("/oplog/clusterA/submaster-1/batches/00000000000000000042",
              BuildBatchRecordKey("clusterA", 42, "submaster-1"));
    // An explicitly empty source id keeps the single-master layout.
    EXPECT_EQ(BuildBatchRecordKey("clusterA", 1),
              BuildBatchRecordKey("clusterA", 1, ""));
}

TEST(OpLogBatchTypesKeyTest, BuildsSingleMasterDurablePrefixKey) {
    EXPECT_EQ("/oplog/clusterA/durable_prefix",
              BuildDurablePrefixKey("clusterA"));
    EXPECT_EQ(BuildDurablePrefixKey("clusterA"),
              BuildDurablePrefixKey("clusterA", ""));
}

TEST(OpLogBatchTypesKeyTest, BuildsPerSourceDurablePrefixKey) {
    EXPECT_EQ("/oplog/clusterA/p/3/durable_prefix",
              BuildDurablePrefixKey("clusterA", PartitionOpLogSourceId(3)));
    EXPECT_EQ("/oplog/clusterA/submaster-1/durable_prefix",
              BuildDurablePrefixKey("clusterA", "submaster-1"));
}

TEST(OpLogBatchTypesKeyTest, BuildsSingleMasterProducerViewKey) {
    EXPECT_EQ("/oplog/clusterA/producer_view", BuildProducerViewKey("clusterA"));
    EXPECT_EQ(BuildProducerViewKey("clusterA"),
              BuildProducerViewKey("clusterA", ""));
}

TEST(OpLogBatchTypesKeyTest, BuildsPerSourceProducerViewKey) {
    EXPECT_EQ("/oplog/clusterA/p/3/producer_view",
              BuildProducerViewKey("clusterA", PartitionOpLogSourceId(3)));
    EXPECT_EQ("/oplog/clusterA/submaster-1/producer_view",
              BuildProducerViewKey("clusterA", "submaster-1"));
}

TEST(OpLogBatchTypesKeyTest, BuildsPartitionColdStartKey) {
    EXPECT_EQ("/oplog/clusterA/p/0/snapshot/cold_start",
              BuildPartitionColdStartKey("clusterA", 0));
    EXPECT_EQ("/oplog/clusterA/p/3/snapshot/cold_start",
              BuildPartitionColdStartKey("clusterA", 3));
    EXPECT_EQ("/oplog/clusterA/p/4294967295/snapshot/cold_start",
              BuildPartitionColdStartKey("clusterA", UINT32_MAX));
}

TEST(OpLogBatchTypesKeyTest, ColdStartKeyUsesRawClusterId) {
    // Unlike the builders in oplog_batch_types.cpp, the inline cold-start key
    // builder neither normalizes nor validates the cluster id.
    EXPECT_EQ("/oplog/clusterA//p/1/snapshot/cold_start",
              BuildPartitionColdStartKey("clusterA/", 1));
    EXPECT_EQ("/oplog/bad/cluster/p/1/snapshot/cold_start",
              BuildPartitionColdStartKey("bad/cluster", 1));
}

TEST(OpLogBatchTypesKeyTest, NormalizesTrailingSlashesInAllKeys) {
    const std::string normalized = "clusterA";
    const std::string with_slashes = "clusterA///";
    const std::string source = PartitionOpLogSourceId(3);

    EXPECT_EQ(BuildBatchRecordKey(normalized, 5),
              BuildBatchRecordKey(with_slashes, 5));
    EXPECT_EQ(BuildBatchRecordKey(normalized, 5, source),
              BuildBatchRecordKey(with_slashes, 5, source));
    EXPECT_EQ(BuildDurablePrefixKey(normalized),
              BuildDurablePrefixKey(with_slashes));
    EXPECT_EQ(BuildDurablePrefixKey(normalized, source),
              BuildDurablePrefixKey(with_slashes, source));
    EXPECT_EQ(BuildProducerViewKey(normalized),
              BuildProducerViewKey(with_slashes));
    EXPECT_EQ(BuildProducerViewKey(normalized, source),
              BuildProducerViewKey(with_slashes, source));

    const auto expected = BuildBatchRecordRange(normalized, 5, source);
    const auto actual = BuildBatchRecordRange(with_slashes, 5, source);
    EXPECT_EQ(expected.begin_key, actual.begin_key);
    EXPECT_EQ(expected.end_key, actual.end_key);
}

TEST(OpLogBatchTypesKeyTest, RejectsInvalidClusterIdInAllKeys) {
    const std::string invalid_ids[] = {
        "",
        "///",
        "bad/cluster",
        "/leading",
        "bad cluster",
        std::string(129, 'a'),
        std::string("clus") + '\xff' + "ter",
    };

    for (const std::string& id : invalid_ids) {
        EXPECT_TRUE(BuildBatchRecordKey(id, 1).empty())
            << "id size=" << id.size();
        EXPECT_TRUE(BuildBatchRecordKey(id, 1, "p/1").empty())
            << "id size=" << id.size();
        EXPECT_TRUE(BuildDurablePrefixKey(id).empty())
            << "id size=" << id.size();
        EXPECT_TRUE(BuildDurablePrefixKey(id, "p/1").empty())
            << "id size=" << id.size();
        EXPECT_TRUE(BuildProducerViewKey(id).empty())
            << "id size=" << id.size();
        EXPECT_TRUE(BuildProducerViewKey(id, "p/1").empty())
            << "id size=" << id.size();

        const auto range = BuildBatchRecordRange(id, 1);
        EXPECT_TRUE(range.begin_key.empty()) << "id size=" << id.size();
        EXPECT_TRUE(range.end_key.empty()) << "id size=" << id.size();
    }
}

TEST(OpLogBatchTypesKeyTest, BuildsSingleMasterBatchRange) {
    const auto from_zero = BuildBatchRecordRange("clusterA", 0);
    EXPECT_EQ("/oplog/clusterA/batches/00000000000000000001",
              from_zero.begin_key);
    EXPECT_EQ("/oplog/clusterA/batches0", from_zero.end_key);

    const auto from_seven = BuildBatchRecordRange("clusterA", 7);
    EXPECT_EQ("/oplog/clusterA/batches/00000000000000000008",
              from_seven.begin_key);
    EXPECT_EQ("/oplog/clusterA/batches0", from_seven.end_key);
}

TEST(OpLogBatchTypesKeyTest, BuildsPerSourceBatchRange) {
    const auto range = BuildBatchRecordRange("clusterA", 7, "p/3");
    EXPECT_EQ("/oplog/clusterA/p/3/batches/00000000000000000008",
              range.begin_key);
    EXPECT_EQ("/oplog/clusterA/p/3/batches0", range.end_key);
}

TEST(OpLogBatchTypesKeyTest, RangeAfterLastBatchIdIsEmpty) {
    const auto single_master = BuildBatchRecordRange("clusterA", UINT64_MAX);
    EXPECT_EQ("/oplog/clusterA/batches0", single_master.begin_key);
    EXPECT_EQ("/oplog/clusterA/batches0", single_master.end_key);

    const auto per_source =
        BuildBatchRecordRange("clusterA", UINT64_MAX, "p/3");
    EXPECT_EQ("/oplog/clusterA/p/3/batches0", per_source.begin_key);
    EXPECT_EQ("/oplog/clusterA/p/3/batches0", per_source.end_key);
}

TEST(OpLogBatchTypesKeyTest, RangeBoundsBracketFollowingBatchKeys) {
    const std::string cluster = "clusterA";
    const std::string source = PartitionOpLogSourceId(3);
    const uint64_t after = 41;

    const auto range = BuildBatchRecordRange(cluster, after, source);
    EXPECT_EQ(BuildBatchRecordKey(cluster, after + 1, source), range.begin_key);
    EXPECT_LT(BuildBatchRecordKey(cluster, after, source), range.begin_key);
    EXPECT_LT(range.begin_key, range.end_key);
    EXPECT_LT(BuildBatchRecordKey(cluster, UINT64_MAX, source), range.end_key);

    // The last representable "after" id still yields a usable begin key.
    const auto last = BuildBatchRecordRange(cluster, UINT64_MAX - 1, source);
    EXPECT_EQ(BuildBatchRecordKey(cluster, UINT64_MAX, source), last.begin_key);
    EXPECT_LT(last.begin_key, last.end_key);
}

TEST(OpLogBatchTypesKeyTest, SourceIdsDoNotCollide) {
    const auto key_a = BuildBatchRecordKey("clusterA", 1, "p/1");
    const auto key_b = BuildBatchRecordKey("clusterA", 1, "p/10");
    EXPECT_NE(key_a, key_b);
    EXPECT_EQ(std::string::npos, key_a.find("/p/10/"));
    EXPECT_EQ(std::string::npos, key_b.find("/p/1/"));

    const auto range_a = BuildBatchRecordRange("clusterA", 0, "p/1");
    const auto range_b = BuildBatchRecordRange("clusterA", 0, "p/10");
    EXPECT_NE(range_a.end_key, range_b.end_key);
}

// ---------------------------------------------------------------------------
// Plain structs
// ---------------------------------------------------------------------------

TEST(OpLogBatchTypesStructTest, SchemaConstantsAreStable) {
    EXPECT_EQ(1u, kOpLogBatchRecordSchemaVersion);
    EXPECT_EQ(1u, kDurablePrefixSchemaVersion);
    EXPECT_EQ(20, kOpLogBatchIdWidth);
}

TEST(OpLogBatchTypesStructTest, OpLogBatchRecordDefaults) {
    const OpLogBatchRecord batch{};
    EXPECT_EQ(kOpLogBatchRecordSchemaVersion, batch.schema_version);
    EXPECT_EQ(0u, batch.batch_id);
    EXPECT_EQ(0u, batch.first_seq);
    EXPECT_EQ(0u, batch.last_seq);
    EXPECT_TRUE(batch.entries.empty());
    EXPECT_EQ(0u, batch.checksum);

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_EQ("batch_id must be non-zero", reason);
}

TEST(OpLogBatchTypesStructTest, DurablePrefixDefaultsAndEquality) {
    const DurablePrefix empty{};
    EXPECT_EQ(0u, empty.batch_id);
    EXPECT_EQ(0u, empty.last_seq);
    EXPECT_TRUE(empty == DurablePrefix{});

    const DurablePrefix prefix{.batch_id = 9, .last_seq = 1024};
    const DurablePrefix same{.batch_id = 9, .last_seq = 1024};
    const DurablePrefix other_last{.batch_id = 9, .last_seq = 1025};
    const DurablePrefix other_batch{.batch_id = 10, .last_seq = 1024};

    EXPECT_TRUE(prefix == same);
    EXPECT_FALSE(prefix == other_last);
    EXPECT_FALSE(prefix == other_batch);
    EXPECT_FALSE(prefix != same);
    EXPECT_TRUE(prefix != other_batch);
}

TEST(OpLogBatchTypesStructTest, BatchRecordRangeDefaults) {
    const BatchRecordRange range{};
    EXPECT_TRUE(range.begin_key.empty());
    EXPECT_TRUE(range.end_key.empty());

    const auto invalid = BuildBatchRecordRange("", 1);
    EXPECT_EQ(range.begin_key, invalid.begin_key);
    EXPECT_EQ(range.end_key, invalid.end_key);
}

}  // namespace mooncake::test
