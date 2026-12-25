// Edge-case unit tests for the pure helpers in ha/oplog/oplog_types.{h,cpp}:
// entry size validation (both limits, both reason modes), the payload
// checksum and prefix-hash verification, cluster id
// normalization/validation, and the frozen enum / struct wire contracts.
// No etcd, network, Transfer Engine or master process is needed.
//
// The target links mooncake_store only (add_ha_test does not pull in
// Mooncake::xxhash), so digests are obtained through ComputeOpLogChecksum
// instead of raw XXH32 calls.

#include "ha/oplog/oplog_types.h"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <set>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "weight_management.h"

namespace mooncake::test {
namespace {

// Builds an entry whose checksum and prefix hash both match its contents.
//
// ComputePrefixHash is file-local in oplog_types.cpp: it returns 0 for an
// empty key and XXH32(key, seed 0) otherwise, which is exactly what
// ComputeOpLogChecksum returns for a non-empty string_view.
OpLogEntry MakeSignedEntry(std::string object_key, std::string payload) {
    OpLogEntry entry;
    entry.object_key = std::move(object_key);
    entry.payload = std::move(payload);
    entry.checksum = ComputeOpLogChecksum(entry.payload);
    entry.prefix_hash = ComputeOpLogChecksum(entry.object_key);
    return entry;
}

// ---------------------------------------------------------------------------
// ValidateOpLogEntrySize
// ---------------------------------------------------------------------------

TEST(OpLogTypesEdgeTest, SizeValidationAcceptsEmptyEntryAndKeepsReason) {
    OpLogEntry entry;
    std::string reason = "untouched";
    EXPECT_TRUE(ValidateOpLogEntrySize(entry, &reason));
    EXPECT_EQ("untouched", reason);
    EXPECT_TRUE(ValidateOpLogEntrySize(entry));
    EXPECT_TRUE(ValidateOpLogEntrySize(entry, nullptr));
}

TEST(OpLogTypesEdgeTest, SizeValidationAcceptsEntryAtBothLimits) {
    OpLogEntry entry;
    entry.object_key.assign(kMaxOpLogObjectKeySize, 'k');
    entry.payload.assign(kMaxOpLogPayloadSize, 'p');
    std::string reason = "untouched";
    EXPECT_TRUE(ValidateOpLogEntrySize(entry, &reason));
    EXPECT_EQ("untouched", reason);
}

TEST(OpLogTypesEdgeTest, SizeValidationAcceptsEntryJustBelowBothLimits) {
    OpLogEntry entry;
    entry.object_key.assign(kMaxOpLogObjectKeySize - 1, 'k');
    entry.payload.assign(kMaxOpLogPayloadSize - 1, 'p');
    std::string reason = "untouched";
    EXPECT_TRUE(ValidateOpLogEntrySize(entry, &reason));
    EXPECT_EQ("untouched", reason);
}

TEST(OpLogTypesEdgeTest, SizeValidationRejectsOversizedObjectKeyWithReason) {
    OpLogEntry entry;
    entry.object_key.assign(kMaxOpLogObjectKeySize + 1, 'k');
    std::string reason = "stale";
    EXPECT_FALSE(ValidateOpLogEntrySize(entry, &reason));
    EXPECT_EQ("object_key too large: size=4097", reason);
    // The reason is optional.
    EXPECT_FALSE(ValidateOpLogEntrySize(entry));
    EXPECT_FALSE(ValidateOpLogEntrySize(entry, nullptr));
}

TEST(OpLogTypesEdgeTest, SizeValidationRejectsOversizedPayloadWithReason) {
    OpLogEntry entry;
    // The key sits exactly on the limit, so only the payload check can fail.
    entry.object_key.assign(kMaxOpLogObjectKeySize, 'k');
    entry.payload.assign(kMaxOpLogPayloadSize + 1, 'p');
    std::string reason;
    EXPECT_FALSE(ValidateOpLogEntrySize(entry, &reason));
    EXPECT_EQ("payload too large: size=10485761", reason);
    EXPECT_FALSE(ValidateOpLogEntrySize(entry));
    EXPECT_FALSE(ValidateOpLogEntrySize(entry, nullptr));
}

TEST(OpLogTypesEdgeTest, SizeValidationReportsObjectKeyFirst) {
    OpLogEntry entry;
    entry.object_key.assign(kMaxOpLogObjectKeySize + 1, 'k');
    entry.payload.assign(kMaxOpLogPayloadSize + 1, 'p');
    std::string reason;
    EXPECT_FALSE(ValidateOpLogEntrySize(entry, &reason));
    EXPECT_EQ("object_key too large: size=4097", reason);
}

TEST(OpLogTypesEdgeTest, SizeValidationCountsObjectKeyBytesNotCharacters) {
    const std::string four_byte_char = "\xF0\x9F\x98\x80";  // U+1F600
    ASSERT_EQ(size_t{4}, four_byte_char.size());

    // 1024 four-byte characters are exactly the 4096-byte limit.
    OpLogEntry at_limit;
    for (size_t i = 0; i < kMaxOpLogObjectKeySize / 4; ++i) {
        at_limit.object_key += four_byte_char;
    }
    ASSERT_EQ(kMaxOpLogObjectKeySize, at_limit.object_key.size());
    EXPECT_TRUE(ValidateOpLogEntrySize(at_limit));

    // One more character exceeds it, although the code point count stays far
    // below the limit.
    OpLogEntry over_limit;
    for (size_t i = 0; i < kMaxOpLogObjectKeySize / 4 + 1; ++i) {
        over_limit.object_key += four_byte_char;
    }
    ASSERT_EQ(kMaxOpLogObjectKeySize + 4, over_limit.object_key.size());
    std::string reason;
    EXPECT_FALSE(ValidateOpLogEntrySize(over_limit, &reason));
    EXPECT_EQ("object_key too large: size=4100", reason);
}

// ---------------------------------------------------------------------------
// ComputeOpLogChecksum
// ---------------------------------------------------------------------------

TEST(OpLogTypesEdgeTest, ChecksumOfEmptyPayloadIsStable) {
    const uint32_t digest = ComputeOpLogChecksum("");
    EXPECT_EQ(digest, ComputeOpLogChecksum(std::string_view{}));
    EXPECT_EQ(digest, ComputeOpLogChecksum(std::string()));
    EXPECT_EQ(digest, ComputeOpLogChecksum(std::string_view("", 0)));
    // An empty payload still hashes to a digest; 0 is not a wildcard.
    EXPECT_NE(0u, digest);
}

TEST(OpLogTypesEdgeTest, ChecksumOfEmptyPayloadMatchesXxh32SeedZero) {
    // Persisted checksums are XXH32 digests with seed 0, and XXH32("", 0) is
    // 0x02CC5D05. Changing the seed or the algorithm would invalidate every
    // stored entry, so pin the digest.
    EXPECT_EQ(0x02CC5D05u, ComputeOpLogChecksum(""));
    EXPECT_EQ(0x02CC5D05u, ComputeOpLogChecksum(std::string_view{}));
}

TEST(OpLogTypesEdgeTest, ChecksumIsDeterministic) {
    const std::string payload = "deterministic-payload";
    const uint32_t digest = ComputeOpLogChecksum(payload);
    EXPECT_EQ(digest, ComputeOpLogChecksum(payload));
    EXPECT_EQ(digest, ComputeOpLogChecksum(std::string_view(payload)));
    EXPECT_EQ(digest, ComputeOpLogChecksum(payload.c_str()));
}

TEST(OpLogTypesEdgeTest, ChecksumIsOrderSensitive) {
    EXPECT_NE(ComputeOpLogChecksum("ab"), ComputeOpLogChecksum("ba"));
    EXPECT_NE(ComputeOpLogChecksum("abc"), ComputeOpLogChecksum("cba"));

    const std::string payload = "order-sensitive-payload";
    const std::string reversed(payload.rbegin(), payload.rend());
    ASSERT_NE(payload, reversed);
    EXPECT_NE(ComputeOpLogChecksum(payload), ComputeOpLogChecksum(reversed));

    // Swapping the two halves changes the digest as well.
    const size_t half = payload.size() / 2;
    const std::string swapped = payload.substr(half) + payload.substr(0, half);
    ASSERT_NE(payload, swapped);
    EXPECT_NE(ComputeOpLogChecksum(payload), ComputeOpLogChecksum(swapped));
}

TEST(OpLogTypesEdgeTest, ChecksumDetectsEverySingleBitFlip) {
    const std::string payload = "payload-with-a-flip";
    const uint32_t digest = ComputeOpLogChecksum(payload);
    for (size_t index = 0; index < payload.size(); ++index) {
        for (unsigned int bit = 0; bit < 8; ++bit) {
            std::string flipped = payload;
            flipped[index] = static_cast<char>(
                static_cast<unsigned char>(flipped[index]) ^ (1u << bit));
            EXPECT_NE(digest, ComputeOpLogChecksum(flipped))
                << "byte " << index << " bit " << bit;
        }
    }
}

TEST(OpLogTypesEdgeTest, ChecksumDependsOnLength) {
    EXPECT_NE(ComputeOpLogChecksum("a"), ComputeOpLogChecksum("aa"));
    EXPECT_NE(ComputeOpLogChecksum("aa"), ComputeOpLogChecksum("aaa"));
    // A trailing NUL byte is data, not a terminator.
    std::string with_nul = "a";
    with_nul.push_back('\0');
    ASSERT_EQ(size_t{2}, with_nul.size());
    EXPECT_NE(ComputeOpLogChecksum("a"), ComputeOpLogChecksum(with_nul));
    EXPECT_NE(ComputeOpLogChecksum(""), ComputeOpLogChecksum(with_nul));
}

TEST(OpLogTypesEdgeTest, ChecksumUsesSizeNotNulTermination) {
    const std::string buffer = "xxpayloadxx";
    const std::string_view slice(buffer.data() + 2, 7);
    ASSERT_EQ(std::string_view("payload"), slice);
    EXPECT_EQ(ComputeOpLogChecksum("payload"), ComputeOpLogChecksum(slice));

    const std::string binary("a\0b\0c", 5);
    ASSERT_EQ(size_t{5}, binary.size());
    EXPECT_NE(ComputeOpLogChecksum("a"), ComputeOpLogChecksum(binary));
    EXPECT_EQ(ComputeOpLogChecksum(binary),
              ComputeOpLogChecksum(std::string_view(binary.data(), 5)));
    EXPECT_NE(ComputeOpLogChecksum(binary),
              ComputeOpLogChecksum(std::string_view(binary.data(), 3)));
}

TEST(OpLogTypesEdgeTest, ChecksumDistinguishesSingleBytes) {
    std::set<uint32_t> digests;
    for (unsigned int value = 0; value < 256; ++value) {
        const char byte = static_cast<char>(value);
        const uint32_t digest =
            ComputeOpLogChecksum(std::string_view(&byte, 1));
        EXPECT_TRUE(digests.insert(digest).second) << "byte " << value;
        EXPECT_NE(ComputeOpLogChecksum(""), digest) << "byte " << value;
    }
    EXPECT_EQ(size_t{256}, digests.size());
}

TEST(OpLogTypesEdgeTest, ChecksumDistinguishesLengthsAroundHashBlockSize) {
    // XXH32 switches its inner loop at 16 bytes; the digest has to stay
    // length-sensitive on both sides of that boundary.
    const std::vector<size_t> lengths = {1,  2,  3,   15,  16,   17,  31,
                                         32, 33, 63,  64,  65,   1023, 1024,
                                         4095, 4096};
    std::string buffer;
    buffer.reserve(4096);
    for (size_t i = 0; i < 4096; ++i) {
        buffer.push_back(static_cast<char>('a' + (i % 26)));
    }
    std::set<uint32_t> digests;
    for (size_t length : lengths) {
        const std::string_view view(buffer.data(), length);
        const uint32_t digest = ComputeOpLogChecksum(view);
        EXPECT_EQ(digest, ComputeOpLogChecksum(view)) << "length " << length;
        EXPECT_TRUE(digests.insert(digest).second) << "length " << length;
    }
    EXPECT_EQ(lengths.size(), digests.size());
}

// ---------------------------------------------------------------------------
// VerifyOpLogChecksum
// ---------------------------------------------------------------------------

TEST(OpLogTypesEdgeTest, VerifyAcceptsMatchingChecksumAndPrefixHash) {
    OpLogEntry entry = MakeSignedEntry("tenant-a/object-1", "metadata-bytes");
    ASSERT_NE(0u, entry.prefix_hash);
    EXPECT_TRUE(VerifyOpLogChecksum(entry));
}

TEST(OpLogTypesEdgeTest, VerifyRejectsMismatchedPrefixHash) {
    OpLogEntry entry = MakeSignedEntry("tenant-a/object-1", "metadata-bytes");
    ASSERT_TRUE(VerifyOpLogChecksum(entry));
    entry.prefix_hash = ComputeOpLogChecksum(entry.object_key) + 1u;
    ASSERT_NE(0u, entry.prefix_hash);
    EXPECT_FALSE(VerifyOpLogChecksum(entry));
}

TEST(OpLogTypesEdgeTest, VerifyRejectsChangedObjectKey) {
    OpLogEntry entry = MakeSignedEntry("tenant-a/object-1", "metadata-bytes");
    ASSERT_TRUE(VerifyOpLogChecksum(entry));
    entry.object_key = "tenant-a/object-2";
    EXPECT_FALSE(VerifyOpLogChecksum(entry));
    // A truncated key is detected as well.
    entry.object_key = "tenant-a/object-";
    EXPECT_FALSE(VerifyOpLogChecksum(entry));
}

TEST(OpLogTypesEdgeTest, VerifySkipsPrefixHashWhenZero) {
    OpLogEntry entry = MakeSignedEntry("tenant-a/object-1", "metadata-bytes");
    entry.prefix_hash = 0;
    ASSERT_NE(0u, ComputeOpLogChecksum(entry.object_key));
    EXPECT_TRUE(VerifyOpLogChecksum(entry));
    // With no prefix hash recorded, any key passes the key check.
    entry.object_key = "tenant-a/completely-different";
    EXPECT_TRUE(VerifyOpLogChecksum(entry));
    // The payload checksum is still enforced.
    entry.payload = "other-bytes";
    EXPECT_FALSE(VerifyOpLogChecksum(entry));
}

TEST(OpLogTypesEdgeTest, VerifyRejectsNonZeroPrefixHashForEmptyKey) {
    // The prefix hash of an empty key is 0, so any recorded non-zero value
    // fails even when the payload checksum matches.
    OpLogEntry entry;
    entry.payload = "metadata-bytes";
    entry.checksum = ComputeOpLogChecksum(entry.payload);
    ASSERT_TRUE(entry.object_key.empty());
    entry.prefix_hash = 1u;
    EXPECT_FALSE(VerifyOpLogChecksum(entry));
    entry.prefix_hash = 0u;
    EXPECT_TRUE(VerifyOpLogChecksum(entry));
}

TEST(OpLogTypesEdgeTest, VerifyRejectsZeroChecksum) {
    // A default entry carries checksum 0, which is not a wildcard.
    OpLogEntry entry;
    ASSERT_NE(0u, ComputeOpLogChecksum(entry.payload));
    EXPECT_FALSE(VerifyOpLogChecksum(entry));

    entry.payload = "metadata-bytes";
    ASSERT_NE(0u, ComputeOpLogChecksum(entry.payload));
    EXPECT_FALSE(VerifyOpLogChecksum(entry));

    // A non-zero checksum never matches an empty payload either.
    OpLogEntry empty_payload;
    empty_payload.checksum = 1u;
    EXPECT_FALSE(VerifyOpLogChecksum(empty_payload));
}

TEST(OpLogTypesEdgeTest, VerifyRejectsCorruptedPayload) {
    OpLogEntry entry = MakeSignedEntry("tenant-a/object-1", "metadata-bytes");
    ASSERT_TRUE(VerifyOpLogChecksum(entry));
    entry.payload[0] = static_cast<char>(
        static_cast<unsigned char>(entry.payload[0]) ^ 0x01u);
    // The checksum is evaluated first, so the intact prefix hash cannot
    // rescue the entry.
    EXPECT_FALSE(VerifyOpLogChecksum(entry));
}

TEST(OpLogTypesEdgeTest, VerifyDetectsPayloadLengthChanges) {
    OpLogEntry entry = MakeSignedEntry("tenant-a/object-1", "metadata-bytes");
    ASSERT_TRUE(VerifyOpLogChecksum(entry));
    entry.payload.pop_back();
    EXPECT_FALSE(VerifyOpLogChecksum(entry));
    entry.payload = "metadata-bytes";
    EXPECT_TRUE(VerifyOpLogChecksum(entry));
    entry.payload.push_back('!');
    EXPECT_FALSE(VerifyOpLogChecksum(entry));
}

TEST(OpLogTypesEdgeTest, VerifyHandlesLargePayload) {
    OpLogEntry entry;
    entry.object_key = "tenant-a/large";
    entry.payload.assign(1024 * 1024, 'z');
    entry.checksum = ComputeOpLogChecksum(entry.payload);
    entry.prefix_hash = ComputeOpLogChecksum(entry.object_key);
    ASSERT_NE(0u, entry.prefix_hash);
    EXPECT_TRUE(VerifyOpLogChecksum(entry));
    // A change in the last byte is detected.
    entry.payload.back() = 'y';
    EXPECT_FALSE(VerifyOpLogChecksum(entry));
}

// ---------------------------------------------------------------------------
// NormalizeAndValidateClusterId / IsValidClusterIdComponent
// ---------------------------------------------------------------------------

TEST(OpLogTypesEdgeTest, ClusterIdAcceptsEmptyAndSlashOnlyInput) {
    std::string empty;
    EXPECT_TRUE(NormalizeAndValidateClusterId(empty));
    EXPECT_TRUE(empty.empty());

    std::string single_slash = "/";
    EXPECT_TRUE(NormalizeAndValidateClusterId(single_slash));
    EXPECT_TRUE(single_slash.empty());

    std::string slashes = "/////";
    EXPECT_TRUE(NormalizeAndValidateClusterId(slashes));
    EXPECT_TRUE(slashes.empty());
}

TEST(OpLogTypesEdgeTest, ClusterIdStripsTrailingSlashesOnly) {
    std::string single = "cluster/";
    EXPECT_TRUE(NormalizeAndValidateClusterId(single));
    EXPECT_EQ("cluster", single);

    std::string many = "cluster//////";
    EXPECT_TRUE(NormalizeAndValidateClusterId(many));
    EXPECT_EQ("cluster", many);

    std::string none = "cluster";
    EXPECT_TRUE(NormalizeAndValidateClusterId(none));
    EXPECT_EQ("cluster", none);
}

TEST(OpLogTypesEdgeTest, ClusterIdAcceptsSafeCharacterSet) {
    const std::vector<const char*> valid = {
        "0",
        "9",
        "A",
        "Z",
        "a",
        "z",
        "_",
        "-",
        ".",
        "mooncake_cluster-1.0",
        "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_.-"};
    for (const char* candidate : valid) {
        std::string cluster_id = candidate;
        EXPECT_TRUE(NormalizeAndValidateClusterId(cluster_id)) << candidate;
        EXPECT_EQ(candidate, cluster_id) << candidate;
    }
}

TEST(OpLogTypesEdgeTest, ClusterIdRejectsCharactersOutsideSafeSet) {
    // Neighbours of the allowed ranges plus the usual key-prefix injection
    // characters.
    const std::vector<const char*> invalid = {
        " ",    "$",   ":",   "@",   "[",   "`",   "{",   "!",   "#",
        "%",    "&",   "*",   "+",   ",",   ";",   "<",   "=",   ">",
        "?",    "\\",  "^",   "|",   "~",   "'",   "\"",  "(",   ")",
        "\t",   "\n",  "\x01", "\x7f", "\xC3\xA9", "clus ter",
        "cluster$",    "cluster:1",    "tenant/cluster"};
    for (const char* candidate : invalid) {
        std::string cluster_id = candidate;
        EXPECT_FALSE(NormalizeAndValidateClusterId(cluster_id)) << candidate;
        EXPECT_EQ(candidate, cluster_id) << candidate;
    }
}

TEST(OpLogTypesEdgeTest, ClusterIdRejectsInnerAndLeadingSlashes) {
    std::string inner = "clus/ter";
    EXPECT_FALSE(NormalizeAndValidateClusterId(inner));
    EXPECT_EQ("clus/ter", inner);

    std::string leading = "/cluster";
    EXPECT_FALSE(NormalizeAndValidateClusterId(leading));
    EXPECT_EQ("/cluster", leading);

    std::string doubled = "cluster//sub";
    EXPECT_FALSE(NormalizeAndValidateClusterId(doubled));
    EXPECT_EQ("cluster//sub", doubled);

    // Trailing slashes are stripped before validation, so the string is
    // mutated even though validation fails.
    std::string stripped_then_rejected = "cluster//sub///";
    EXPECT_FALSE(NormalizeAndValidateClusterId(stripped_then_rejected));
    EXPECT_EQ("cluster//sub", stripped_then_rejected);
}

TEST(OpLogTypesEdgeTest, ClusterIdEnforcesMaximumLength) {
    std::string at_limit(128, 'a');
    EXPECT_TRUE(NormalizeAndValidateClusterId(at_limit));
    EXPECT_EQ(size_t{128}, at_limit.size());

    std::string over_limit(129, 'a');
    EXPECT_FALSE(NormalizeAndValidateClusterId(over_limit));
    EXPECT_EQ(size_t{129}, over_limit.size());

    // Normalization runs first, so trailing slashes do not count towards the
    // length limit.
    std::string slashes_beyond_limit = std::string(128, 'a') + "///";
    EXPECT_TRUE(NormalizeAndValidateClusterId(slashes_beyond_limit));
    EXPECT_EQ(size_t{128}, slashes_beyond_limit.size());

    std::string over_limit_with_slash = std::string(129, 'a') + "/";
    EXPECT_FALSE(NormalizeAndValidateClusterId(over_limit_with_slash));
    EXPECT_EQ(size_t{129}, over_limit_with_slash.size());
}

TEST(OpLogTypesEdgeTest, ClusterIdComponentValidatorRejectsEmptyAndOversized) {
    // NormalizeAndValidateClusterId never forwards an empty string, so the
    // component validator's own empty and length rules are checked directly.
    EXPECT_FALSE(IsValidClusterIdComponent(""));
    EXPECT_FALSE(IsValidClusterIdComponent(std::string()));
    EXPECT_TRUE(IsValidClusterIdComponent("a"));
    EXPECT_TRUE(IsValidClusterIdComponent(std::string(128, 'a')));
    EXPECT_FALSE(IsValidClusterIdComponent(std::string(129, 'a')));
    // The component form carries no trailing slash.
    EXPECT_FALSE(IsValidClusterIdComponent("cluster/"));
    EXPECT_TRUE(IsValidClusterIdComponent("cluster"));
    EXPECT_FALSE(IsValidClusterIdComponent("clus/ter"));
    EXPECT_FALSE(IsValidClusterIdComponent(" "));
}

// ---------------------------------------------------------------------------
// Frozen wire contract: enums, constants and defaults
// ---------------------------------------------------------------------------

TEST(OpLogTypesEdgeTest, OpTypeValuesAreStable) {
    EXPECT_EQ(1, static_cast<int>(OpType::PUT_END));
    EXPECT_EQ(2, static_cast<int>(OpType::PUT_REVOKE));
    EXPECT_EQ(3, static_cast<int>(OpType::REMOVE));
    EXPECT_EQ(4, static_cast<int>(OpType::LEASE_RENEW));
    EXPECT_EQ(5, static_cast<int>(OpType::SEGMENT_MOUNT));
    EXPECT_EQ(6, static_cast<int>(OpType::SEGMENT_UNMOUNT));
    EXPECT_EQ(7, static_cast<int>(OpType::SEGMENT_UPDATE));
    EXPECT_EQ(12, static_cast<int>(OpType::OBJECT_STORAGE_MUTATION));
    EXPECT_EQ(13, static_cast<int>(OpType::VSEGMENT_STATE));
    EXPECT_EQ(14, static_cast<int>(OpType::VSEGMENT_RESERVE));
    EXPECT_EQ(15, static_cast<int>(OpType::VSEGMENT_RELEASE));
    EXPECT_EQ(16, static_cast<int>(OpType::OP_TYPE_MAX));
    EXPECT_TRUE((std::is_same_v<std::underlying_type_t<OpType>, uint8_t>));
    EXPECT_EQ(size_t{1}, sizeof(OpType));
}

TEST(OpLogTypesEdgeTest, EventTypeValuesAreStable) {
    EXPECT_EQ(0, static_cast<int>(PartitionOpEventType::kReserve));
    EXPECT_EQ(1, static_cast<int>(PartitionOpEventType::kCommit));
    EXPECT_EQ(2, static_cast<int>(PartitionOpEventType::kAbort));

    EXPECT_EQ(0, static_cast<int>(PSegmentAllocationEventType::kReserve));
    EXPECT_EQ(1, static_cast<int>(PSegmentAllocationEventType::kCommit));
    EXPECT_EQ(2, static_cast<int>(PSegmentAllocationEventType::kAbort));
    EXPECT_EQ(3, static_cast<int>(PSegmentAllocationEventType::kRelease));
}

TEST(OpLogTypesEdgeTest, SizeLimitsAreStable) {
    EXPECT_EQ(size_t{4096}, kMaxOpLogObjectKeySize);
    EXPECT_EQ(size_t{10 * 1024 * 1024}, kMaxOpLogPayloadSize);
}

TEST(OpLogTypesEdgeTest, OpLogEntryDefaultsMatchWireContract) {
    const OpLogEntry entry;
    EXPECT_EQ(0u, entry.sequence_id);
    EXPECT_EQ(0u, entry.timestamp_ms);
    EXPECT_EQ(OpType::PUT_END, entry.op_type);
    EXPECT_EQ("default", entry.tenant_id);
    EXPECT_TRUE(entry.object_key.empty());
    EXPECT_TRUE(entry.payload.empty());
    EXPECT_EQ(0u, entry.checksum);
    EXPECT_EQ(0u, entry.prefix_hash);
    EXPECT_EQ(UINT32_MAX, entry.cvm_partition_id);
    EXPECT_EQ(0u, entry.cvm_owner_epoch);
}

TEST(OpLogTypesEdgeTest, PayloadStructDefaultsAreZeroed) {
    const PartitionOpLogEntry partition;
    EXPECT_TRUE(partition.partition_id.empty());
    EXPECT_EQ(0u, partition.route_epoch);
    EXPECT_EQ(0u, partition.metadata_revision);
    EXPECT_TRUE(partition.operation_id.empty());
    EXPECT_EQ(0, partition.event_type);
    EXPECT_TRUE(partition.payload.empty());

    const VSegmentReservationPayload reservation;
    EXPECT_TRUE(reservation.vsegment_id.empty());
    EXPECT_EQ(0u, reservation.offset);
    EXPECT_EQ(0u, reservation.length);

    const PSegmentAllocationOpLogEntry allocation;
    EXPECT_TRUE(allocation.segment_id.empty());
    EXPECT_EQ(0u, allocation.allocator_epoch);
    EXPECT_EQ(0u, allocation.allocation_revision);
    EXPECT_TRUE(allocation.allocation_id.empty());
    EXPECT_EQ(0, allocation.event_type);
    EXPECT_TRUE(allocation.payload.empty());

    const SegmentMountOp mount;
    EXPECT_TRUE(mount.segment_name.empty());
    EXPECT_TRUE(mount.transport_endpoint.empty());
    EXPECT_EQ(0u, mount.capacity);
    EXPECT_FALSE(mount.is_memory_segment);
    EXPECT_TRUE(mount.file_path.empty());

    const SegmentUnmountOp unmount;
    EXPECT_TRUE(unmount.transport_endpoint.empty());

    const SegmentUpdateOp update;
    EXPECT_TRUE(update.segment_name.empty());
    EXPECT_TRUE(update.transport_endpoint.empty());
    EXPECT_EQ(0u, update.capacity);
    EXPECT_FALSE(update.is_memory_segment);
    EXPECT_TRUE(update.file_path.empty());
}

// ---------------------------------------------------------------------------
// Reflected payload structs (struct_pack wire contract)
// ---------------------------------------------------------------------------

TEST(OpLogTypesEdgeTest, SegmentOpsRoundTripThroughStructPack) {
    SegmentMountOp mount;
    mount.segment_name = "segment-1";
    mount.transport_endpoint = "host-1:9000";
    mount.capacity = 1ull << 40;
    mount.is_memory_segment = true;
    mount.file_path = "/dev/dax0.0";

    const auto mount_bytes = struct_pack::serialize(mount);
    SegmentMountOp decoded_mount;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(decoded_mount, mount_bytes));
    EXPECT_EQ(mount.segment_name, decoded_mount.segment_name);
    EXPECT_EQ(mount.transport_endpoint, decoded_mount.transport_endpoint);
    EXPECT_EQ(mount.capacity, decoded_mount.capacity);
    EXPECT_EQ(mount.is_memory_segment, decoded_mount.is_memory_segment);
    EXPECT_EQ(mount.file_path, decoded_mount.file_path);

    SegmentUnmountOp unmount;
    unmount.transport_endpoint = "host-1:9000";
    const auto unmount_bytes = struct_pack::serialize(unmount);
    SegmentUnmountOp decoded_unmount;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(decoded_unmount, unmount_bytes));
    EXPECT_EQ(unmount.transport_endpoint, decoded_unmount.transport_endpoint);

    SegmentUpdateOp update;
    update.segment_name = "segment-1";
    update.transport_endpoint = "host-1:9000";
    update.capacity = 4096;
    update.is_memory_segment = false;
    update.file_path = "/mnt/disk/segment-1";
    const auto update_bytes = struct_pack::serialize(update);
    SegmentUpdateOp decoded_update;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(decoded_update, update_bytes));
    EXPECT_EQ(update.segment_name, decoded_update.segment_name);
    EXPECT_EQ(update.transport_endpoint, decoded_update.transport_endpoint);
    EXPECT_EQ(update.capacity, decoded_update.capacity);
    EXPECT_EQ(update.is_memory_segment, decoded_update.is_memory_segment);
    EXPECT_EQ(update.file_path, decoded_update.file_path);
}

TEST(OpLogTypesEdgeTest, VSegmentPayloadsRoundTripThroughStructPack) {
    PartitionOpLogEntry partition;
    partition.partition_id = "partition-3";
    partition.route_epoch = 11;
    partition.metadata_revision = 22;
    partition.operation_id = "operation-7";
    partition.event_type =
        static_cast<int32_t>(PartitionOpEventType::kCommit);
    partition.payload = "serialized-details";

    const auto partition_bytes = struct_pack::serialize(partition);
    PartitionOpLogEntry decoded_partition;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(decoded_partition, partition_bytes));
    EXPECT_EQ(partition.partition_id, decoded_partition.partition_id);
    EXPECT_EQ(partition.route_epoch, decoded_partition.route_epoch);
    EXPECT_EQ(partition.metadata_revision,
              decoded_partition.metadata_revision);
    EXPECT_EQ(partition.operation_id, decoded_partition.operation_id);
    EXPECT_EQ(partition.event_type, decoded_partition.event_type);
    EXPECT_EQ(partition.payload, decoded_partition.payload);

    VSegmentReservationPayload reservation;
    reservation.vsegment_id = "vsegment-1";
    reservation.offset = 4096;
    reservation.length = 8192;

    const auto reservation_bytes = struct_pack::serialize(reservation);
    VSegmentReservationPayload decoded_reservation;
    ASSERT_EQ(
        struct_pack::errc::ok,
        struct_pack::deserialize_to(decoded_reservation, reservation_bytes));
    EXPECT_EQ(reservation.vsegment_id, decoded_reservation.vsegment_id);
    EXPECT_EQ(reservation.offset, decoded_reservation.offset);
    EXPECT_EQ(reservation.length, decoded_reservation.length);

    PSegmentAllocationOpLogEntry allocation;
    allocation.segment_id = "psegment-1";
    allocation.allocator_epoch = 5;
    allocation.allocation_revision = 6;
    allocation.allocation_id = "allocation-9";
    allocation.event_type =
        static_cast<int32_t>(PSegmentAllocationEventType::kRelease);
    allocation.payload = "serialized-extent";

    const auto allocation_bytes = struct_pack::serialize(allocation);
    PSegmentAllocationOpLogEntry decoded_allocation;
    ASSERT_EQ(struct_pack::errc::ok, struct_pack::deserialize_to(
                                         decoded_allocation, allocation_bytes));
    EXPECT_EQ(allocation.segment_id, decoded_allocation.segment_id);
    EXPECT_EQ(allocation.allocator_epoch, decoded_allocation.allocator_epoch);
    EXPECT_EQ(allocation.allocation_revision,
              decoded_allocation.allocation_revision);
    EXPECT_EQ(allocation.allocation_id, decoded_allocation.allocation_id);
    EXPECT_EQ(allocation.event_type, decoded_allocation.event_type);
    EXPECT_EQ(allocation.payload, decoded_allocation.payload);
}

TEST(OpLogTypesEdgeTest,
     WeightMetadataUpsertRoundTripsWithAndWithoutOperation) {
    WeightMetadataUpsertOp without_operation;
    without_operation.metadata.identity.tenant_id = "tenant-a";
    without_operation.metadata.metadata_generation = 4;
    ASSERT_FALSE(without_operation.operation.has_value());

    const auto without_bytes = struct_pack::serialize(without_operation);
    WeightMetadataUpsertOp decoded_without;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(decoded_without, without_bytes));
    EXPECT_EQ(without_operation, decoded_without);
    EXPECT_FALSE(decoded_without.operation.has_value());

    WeightMetadataUpsertOp with_operation;
    with_operation.metadata.identity.resource_id = "llama-70b";
    WeightResidencyOperation operation;
    operation.operation_id = 17;
    operation.cursor = "cursor-1";
    operation.target_hot_ratio = 0.25;
    with_operation.operation = operation;

    const auto with_bytes = struct_pack::serialize(with_operation);
    WeightMetadataUpsertOp decoded_with;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(decoded_with, with_bytes));
    EXPECT_EQ(with_operation, decoded_with);
    ASSERT_TRUE(decoded_with.operation.has_value());
    EXPECT_EQ(17u, decoded_with.operation->operation_id);
    EXPECT_EQ("cursor-1", decoded_with.operation->cursor);
    ASSERT_TRUE(decoded_with.operation->target_hot_ratio.has_value());
    EXPECT_DOUBLE_EQ(0.25, decoded_with.operation->target_hot_ratio.value());
}

}  // namespace
}  // namespace mooncake::test
