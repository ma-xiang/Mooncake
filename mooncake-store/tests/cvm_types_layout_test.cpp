// Unit tests for the plain data model in cvm/cvm_types.h, the etcd key
// builders and parsers in cvm/cvm_keys.h, and the pure slot helpers in
// cvm/legacy_partition_layout.h (which is header-only: there is no
// src/cvm/legacy_partition_layout.cpp). Everything runs on in-memory data:
// no etcd, no Transfer Engine, no master process and no clock.
//
// The cases complement cvm_partition_logic_test.cpp: they focus on boundary
// ids, empty identifiers, the fixed versus legacy key shapes, parse failures
// and the defensive branches of the legacy layout helpers.

#include <gtest/gtest.h>
#include <ylt/struct_json/json_reader.h>
#include <ylt/struct_json/json_writer.h>

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <initializer_list>
#include <limits>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "crc32c.h"
#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/legacy_partition_layout.h"
#include "cvm/partition_hash.h"
#include "tenant_id.h"

namespace mooncake::test {
namespace {

using cvm::PartitionLayout;

const std::string kNs = "ns";

// Builds a std::string from raw byte values so the tests never depend on the
// escaping rules of string literals.
std::string Bytes(std::initializer_list<int> values) {
    std::string out;
    out.reserve(values.size());
    for (const int value : values) {
        out.push_back(static_cast<char>(value));
    }
    return out;
}

// The directory part of a key, used to feed the shared assignment parser.
std::string PrefixOf(const std::string& key) {
    return key.substr(0, key.rfind('/') + 1);
}

// ---------------------------------------------------------------------------
// cvm_keys.h
// ---------------------------------------------------------------------------

TEST(CvmTypesLayoutTest, PrefixEndIncrementsTheLastNonMaxByteAndTruncates) {
    EXPECT_EQ(cvm::PrefixEnd("abc"), "abd");
    EXPECT_EQ(cvm::PrefixEnd("a"), "b");
    EXPECT_EQ(cvm::PrefixEnd("/cvm/ns/"), "/cvm/ns0");
    // Trailing 0xFF bytes are skipped and the shorter key is returned.
    EXPECT_EQ(cvm::PrefixEnd(Bytes({'a', 'b', 0xFF})), Bytes({'a', 'c'}));
    EXPECT_EQ(cvm::PrefixEnd(Bytes({'a', 0xFF, 0xFF, 0xFF})), "b");
    EXPECT_EQ(cvm::PrefixEnd(Bytes({'/', 'c', 'v', 'm', '/', 0xFF, 0xFF})),
              "/cvm0");
    // The incremented byte keeps its position, it is never sign extended.
    EXPECT_EQ(cvm::PrefixEnd(Bytes({0xFF, 0xFE})), Bytes({0xFF, 0xFF}));
    EXPECT_EQ(cvm::PrefixEnd(Bytes({0x7F})), Bytes({0x80}));
    // A prefix made only of 0xFF (or the empty prefix) has no upper bound.
    EXPECT_EQ(cvm::PrefixEnd(Bytes({0xFF, 0xFF, 0xFF})), std::string(1, '\0'));
    EXPECT_EQ(cvm::PrefixEnd(""), std::string(1, '\0'));
}

TEST(CvmTypesLayoutTest, PrefixEndBoundsEveryKeyUnderThePrefix) {
    const std::vector<std::string> prefixes = {
        cvm::CvmNamespaceRoot(kNs),
        cvm::MasterRegistrationPrefix(kNs),
        cvm::AssignmentPrefix(kNs),
        cvm::AssignmentPrefix(kNs, false),
        cvm::SnapshotSegmentsPrefix(kNs, "m1"),
        std::string("a"),
        Bytes({'a', 0xFF}),
    };
    const std::vector<std::string> suffixes = {
        "", "m1", "0001", "z", Bytes({0xFF}), Bytes({0xFF, 0xFF})};
    for (const auto& prefix : prefixes) {
        const std::string end = cvm::PrefixEnd(prefix);
        SCOPED_TRACE(prefix);
        EXPECT_LT(prefix, end);
        for (const auto& suffix : suffixes) {
            SCOPED_TRACE(suffix);
            // Every key that starts with the prefix sorts before the end key,
            // so [prefix, PrefixEnd(prefix)) is the exact scan range.
            EXPECT_LT(prefix + suffix, end);
        }
    }
}

TEST(CvmTypesLayoutTest, EveryKeyBuilderStaysUnderTheNamespaceRoot) {
    const std::string root = cvm::CvmNamespaceRoot(kNs);
    EXPECT_EQ(root, "/cvm/ns/");
    EXPECT_EQ(std::string(cvm::kCvmRootPrefix), "/cvm/");
    const std::string end = cvm::PrefixEnd(root);

    const std::vector<std::string> keys = {
        cvm::CvmLeaderKey(kNs),
        cvm::MasterRegistrationPrefix(kNs),
        cvm::MasterRegistrationKey(kNs, "m1"),
        cvm::ClusterMetaKey(kNs),
        cvm::SnapshotPrefix(kNs),
        cvm::KvViewSnapshotKey(kNs),
        cvm::SegmentViewSnapshotKey(kNs),
        cvm::VSegmentPartitionQuotaSnapshotKey(kNs),
        cvm::VSegmentMountActivityKey(kNs),
        cvm::SegmentNeutralEntityPrefix(kNs),
        cvm::SegmentNeutralEntityKey(kNs, "seg-1"),
        cvm::StoreRegistrationPrefix(kNs),
        cvm::StoreRegistrationKey(kNs, "127.0.0.1:9000"),
        cvm::SnapshotSegmentsPrefix(kNs, "m1"),
        cvm::SnapshotSegmentMountKey(kNs, "m1", "seg-1"),
        cvm::PartitionRoutePrefix(kNs),
        cvm::PartitionRouteKey(kNs, "7"),
        cvm::AssignmentPrefix(kNs),
        cvm::AssignmentPrefix(kNs, false),
        cvm::AssignmentKey(kNs, 0),
        cvm::AssignmentKey(kNs, 0, false),
        cvm::RouteTableKey(kNs),
        cvm::RebalanceControlKey(kNs),
        cvm::ReshardIntentPrefix(kNs),
        cvm::ReshardIntentKey(kNs, 0),
        cvm::PartitionOpLogFencePrefix(kNs),
        cvm::PartitionOpLogFenceKey(kNs, 0),
        cvm::PartitionStandbyProgressKey(kNs, 0, "m1"),
        cvm::PartitionStandbyStalledKey(kNs, 0, "m1"),
        cvm::PartitionReplayWorkerKey(kNs, "m1"),
        cvm::PartitionSnapshotTriggerPrefix(kNs),
        cvm::PartitionSnapshotByteTriggerKey(kNs, 0),
        cvm::PartitionSnapshotGapKey(kNs, 0, "m1"),
        cvm::PartitionSnapshotJobPrefix(kNs),
        cvm::PartitionSnapshotJobKey(kNs, 0),
        cvm::PartitionObjectEstimateKey(kNs, 0),
        cvm::PartitionObjectEstimateKey(kNs, 0, false),
        cvm::PartitionReadyPrefix(kNs),
        cvm::PartitionReadyPrefix(kNs, false),
        cvm::PartitionReadyKey(kNs, 0),
        cvm::PartitionReadyKey(kNs, 0, false),
    };
    for (const auto& key : keys) {
        SCOPED_TRACE(key);
        EXPECT_TRUE(key.starts_with(root));
        EXPECT_LT(key, end);
        EXPECT_EQ(key.find("//"), std::string::npos);
    }
    // No two record kinds share a key.
    const std::set<std::string> unique(keys.begin(), keys.end());
    EXPECT_EQ(unique.size(), keys.size());
}

TEST(CvmTypesLayoutTest, EmptyAndExtremeIdentifiersAreKeptVerbatim) {
    // Namespaces and ids are concatenated verbatim, including empty ones.
    EXPECT_EQ(cvm::CvmNamespaceRoot(""), "/cvm//");
    EXPECT_EQ(cvm::CvmNamespaceRoot("a/b"), "/cvm/a/b/");
    EXPECT_EQ(cvm::CvmLeaderKey(""), "/cvm//leader");
    EXPECT_EQ(cvm::ClusterMetaKey(""), "/cvm//cluster_meta");
    EXPECT_EQ(cvm::MasterRegistrationKey(kNs, ""),
              cvm::MasterRegistrationPrefix(kNs));
    EXPECT_EQ(cvm::SegmentNeutralEntityKey(kNs, ""),
              cvm::SegmentNeutralEntityPrefix(kNs));
    EXPECT_EQ(cvm::StoreRegistrationKey(kNs, ""),
              cvm::StoreRegistrationPrefix(kNs));
    EXPECT_EQ(cvm::SnapshotSegmentsPrefix(kNs, ""), "/cvm/ns/snapshot//segments/");
    EXPECT_EQ(cvm::SnapshotSegmentMountKey(kNs, "", ""),
              "/cvm/ns/snapshot//segments/");
    EXPECT_EQ(cvm::PartitionRouteKey(kNs, ""),
              cvm::PartitionRoutePrefix(kNs));
    EXPECT_EQ(cvm::PartitionReplayWorkerKey(kNs, ""),
              "/cvm/ns/replay_workers/");
    EXPECT_EQ(cvm::PartitionSnapshotGapKey(kNs, 7, ""),
              "/cvm/ns/snapshot_triggers/7/gap/");
    EXPECT_EQ(cvm::PartitionStandbyProgressKey(kNs, 7, ""),
              "/cvm/ns/standby_progress/7/");
    EXPECT_EQ(cvm::PartitionStandbyStalledKey(kNs, 7, ""),
              "/cvm/ns/standby_stalled/7/");

    // The endpoint keeps every punctuation character.
    EXPECT_EQ(cvm::StoreRegistrationKey(kNs, "[::1]:9000"),
              "/cvm/ns/stores/[::1]:9000");
    EXPECT_EQ(cvm::StoreRegistrationKey(kNs, "host:port/a?b#c"),
              "/cvm/ns/stores/host:port/a?b#c");

    // The leader value renders the revision as a signed decimal.
    EXPECT_EQ(cvm::CvmLeaderValue("", 0), "|0");
    EXPECT_EQ(cvm::CvmLeaderValue("m1", 42), "m1|42");
    EXPECT_EQ(cvm::CvmLeaderValue("m1", -7), "m1|-7");
    EXPECT_EQ(cvm::CvmLeaderValue("m1", std::numeric_limits<int64_t>::min()),
              "m1|-9223372036854775808");
    EXPECT_EQ(cvm::CvmLeaderValue("m1", std::numeric_limits<int64_t>::max()),
              "m1|9223372036854775807");

    // The oplog fence value renders the epoch as an unsigned decimal.
    EXPECT_EQ(cvm::PartitionOpLogFenceValue("", 0), "|0");
    EXPECT_EQ(cvm::PartitionOpLogFenceValue("owner", 5), "owner|5");
    EXPECT_EQ(
        cvm::PartitionOpLogFenceValue("owner",
                                      std::numeric_limits<uint64_t>::max()),
        "owner|18446744073709551615");
}

TEST(CvmTypesLayoutTest, FixedAndLegacyKeyShapesNeverCollide) {
    const std::vector<uint32_t> ids = {0u,       1u,      7u,      999u,
                                       1000u,    1023u,   1024u,   9999u,
                                       10000u,   16383u,  99999u,  4294967295u};
    for (const uint32_t id : ids) {
        SCOPED_TRACE(id);
        const std::string fixed = cvm::AssignmentKey(kNs, id);
        const std::string legacy = cvm::AssignmentKey(kNs, id, false);
        EXPECT_TRUE(fixed.starts_with(cvm::AssignmentPrefix(kNs)));
        EXPECT_TRUE(legacy.starts_with(cvm::AssignmentPrefix(kNs, false)));
        EXPECT_NE(fixed, legacy);

        // Fixed keys pad to four digits, legacy keys to five; wider ids keep
        // their natural width and are never truncated.
        const std::string digits = std::to_string(id);
        const std::string fixed_digits =
            fixed.substr(cvm::AssignmentPrefix(kNs).size());
        const std::string legacy_digits =
            legacy.substr(cvm::AssignmentPrefix(kNs, false).size());
        EXPECT_EQ(fixed_digits.size(), std::max<size_t>(4, digits.size()));
        EXPECT_EQ(legacy_digits.size(), std::max<size_t>(5, digits.size()));
        EXPECT_EQ(fixed_digits.substr(fixed_digits.size() - digits.size()),
                  digits);
        EXPECT_EQ(legacy_digits.substr(legacy_digits.size() - digits.size()),
                  digits);
    }

    EXPECT_EQ(cvm::AssignmentKey(kNs, 0), "/cvm/ns/partitions/0000");
    EXPECT_EQ(cvm::AssignmentKey(kNs, 0, false), "/cvm/ns/ring_slots/00000");
    EXPECT_EQ(cvm::AssignmentKey(kNs, 1023), "/cvm/ns/partitions/1023");
    EXPECT_EQ(cvm::AssignmentKey(kNs, 16383, false), "/cvm/ns/ring_slots/16383");
    EXPECT_EQ(cvm::AssignmentKey(kNs, 12345), "/cvm/ns/partitions/12345");
    EXPECT_EQ(cvm::AssignmentKey(kNs, 12345, false),
              "/cvm/ns/ring_slots/12345");
    EXPECT_EQ(cvm::AssignmentKey(kNs, 4294967295u),
              "/cvm/ns/partitions/4294967295");
    EXPECT_EQ(cvm::AssignmentKey(kNs, 4294967295u, false),
              "/cvm/ns/ring_slots/4294967295");

    // The other layout dependent keys differ too, and the defaulted flag
    // means "fixed".
    EXPECT_EQ(cvm::AssignmentPrefix(kNs), cvm::AssignmentPrefix(kNs, true));
    EXPECT_EQ(cvm::AssignmentKey(kNs, 7), cvm::AssignmentKey(kNs, 7, true));
    EXPECT_EQ(cvm::PartitionObjectEstimateKey(kNs, 7),
              cvm::PartitionObjectEstimateKey(kNs, 7, true));
    EXPECT_EQ(cvm::PartitionReadyPrefix(kNs),
              cvm::PartitionReadyPrefix(kNs, true));
    EXPECT_EQ(cvm::PartitionReadyKey(kNs, 7),
              cvm::PartitionReadyKey(kNs, 7, true));
    EXPECT_NE(cvm::PartitionObjectEstimateKey(kNs, 7),
              cvm::PartitionObjectEstimateKey(kNs, 7, false));
    EXPECT_NE(cvm::PartitionReadyKey(kNs, 7),
              cvm::PartitionReadyKey(kNs, 7, false));
    EXPECT_NE(cvm::PartitionReadyPrefix(kNs),
              cvm::PartitionReadyPrefix(kNs, false));
}

TEST(CvmTypesLayoutTest, AssignmentKeysRoundTripThroughTheParser) {
    const std::string fixed_prefix = cvm::AssignmentPrefix(kNs);
    const std::string legacy_prefix = cvm::AssignmentPrefix(kNs, false);
    uint32_t parsed = 0;

    const uint32_t fixed_count = cvm::kPartitionCount;
    for (uint32_t id = 0; id < fixed_count; ++id) {
        ASSERT_TRUE(cvm::ParsePartitionAssignmentKey(
            cvm::AssignmentKey(kNs, id), fixed_prefix, parsed))
            << id;
        ASSERT_EQ(parsed, id);
    }

    const std::vector<uint32_t> legacy_ids = {
        0u, 1u, 9u, 10u, 999u, 1000u, 1023u, 1024u, 9999u, 16383u};
    for (const uint32_t id : legacy_ids) {
        SCOPED_TRACE(id);
        ASSERT_TRUE(cvm::ParsePartitionAssignmentKey(
            cvm::AssignmentKey(kNs, id, false), legacy_prefix, parsed, false));
        ASSERT_EQ(parsed, id);
    }

    // Out of range ids still build a key, but the parser rejects it.
    const std::vector<uint32_t> fixed_out_of_range = {
        static_cast<uint32_t>(cvm::kPartitionCount), 1025u, 16383u, 99999u,
        4294967295u};
    for (const uint32_t id : fixed_out_of_range) {
        SCOPED_TRACE(id);
        EXPECT_FALSE(cvm::ParsePartitionAssignmentKey(
            cvm::AssignmentKey(kNs, id), fixed_prefix, parsed));
    }
    const std::vector<uint32_t> legacy_out_of_range = {
        static_cast<uint32_t>(cvm::kLegacyHashPartitionCount), 16385u, 99999u,
        4294967295u};
    for (const uint32_t id : legacy_out_of_range) {
        SCOPED_TRACE(id);
        EXPECT_FALSE(cvm::ParsePartitionAssignmentKey(
            cvm::AssignmentKey(kNs, id, false), legacy_prefix, parsed, false));
    }
    EXPECT_EQ(parsed, 16383u);  // untouched by every rejection
}

TEST(CvmTypesLayoutTest, AssignmentKeyParserBoundFollowsTheLayoutFlag) {
    const std::string legacy_prefix = cvm::AssignmentPrefix(kNs, false);
    const std::string fixed_prefix = cvm::AssignmentPrefix(kNs);
    uint32_t parsed = 4242;

    // The very same key is only in range for the legacy hash domain.
    EXPECT_FALSE(cvm::ParsePartitionAssignmentKey("/cvm/ns/ring_slots/16383",
                                                  legacy_prefix, parsed));
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey("/cvm/ns/ring_slots/16383",
                                                 legacy_prefix, parsed, false));
    EXPECT_EQ(parsed, 16383u);

    EXPECT_FALSE(cvm::ParsePartitionAssignmentKey("/cvm/ns/ring_slots/1024",
                                                  legacy_prefix, parsed));
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey("/cvm/ns/ring_slots/1024",
                                                 legacy_prefix, parsed, false));
    EXPECT_EQ(parsed, 1024u);

    // Up to five digits are accepted in both layouts.
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey("/cvm/ns/partitions/01023",
                                                 fixed_prefix, parsed));
    EXPECT_EQ(parsed, 1023u);
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey("/cvm/ns/partitions/00000",
                                                 fixed_prefix, parsed));
    EXPECT_EQ(parsed, 0u);
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey("/cvm/ns/ring_slots/00000",
                                                 legacy_prefix, parsed, false));
    EXPECT_EQ(parsed, 0u);

    // 99999 is a valid five digit key that is out of range in both domains.
    EXPECT_FALSE(cvm::ParsePartitionAssignmentKey("/cvm/ns/ring_slots/99999",
                                                  legacy_prefix, parsed,
                                                  false));
    EXPECT_EQ(parsed, 0u);  // the id is only written on success
}

TEST(CvmTypesLayoutTest, AssignmentKeyParserRejectsStructuralGarbage) {
    const std::string prefix = cvm::AssignmentPrefix(kNs);
    uint32_t parsed = 777;
    std::string with_nul = prefix + "00";
    with_nul.push_back('\0');
    with_nul += "1";

    const std::vector<std::string> rejected = {
        prefix,                              // nothing after the prefix
        prefix.substr(0, prefix.size() - 1), // the prefix without its slash
        prefix + "x",                        // no digits at all
        prefix + "12x",                      // trailing non digit
        prefix + "1 2",                      // embedded space
        prefix + "0001/extra",               // a deeper path
        prefix + "000000",                   // six digits
        prefix + "+1",                       // explicit sign
        prefix + "-1",                       // negative id
        prefix + "1.0",                      // decimal
        prefix + "0x1",                      // hexadecimal
        "/cvm/other/partitions/0001",        // another namespace
        "partitions/0001",                   // not the full prefix
        with_nul,                            // embedded NUL
        cvm::AssignmentKey(kNs, cvm::kPartitionCount),  // out of the range
    };
    for (const auto& key : rejected) {
        SCOPED_TRACE(key);
        EXPECT_FALSE(cvm::ParsePartitionAssignmentKey(key, prefix, parsed));
    }
    EXPECT_EQ(parsed, 777u);

    // The same holds for the legacy prefix.
    const std::string legacy_prefix = cvm::AssignmentPrefix(kNs, false);
    for (const auto& key : {legacy_prefix, legacy_prefix + "16384",
                            legacy_prefix + "00 1", legacy_prefix + "x"}) {
        SCOPED_TRACE(key);
        EXPECT_FALSE(
            cvm::ParsePartitionAssignmentKey(key, legacy_prefix, parsed, false));
    }
    EXPECT_EQ(parsed, 777u);
}

TEST(CvmTypesLayoutTest, UnpaddedRecordKeysShareTheAssignmentParser) {
    uint32_t parsed = 55;

    // Oplog fences.
    EXPECT_EQ(cvm::PartitionOpLogFenceKey(kNs, 7), "/cvm/ns/oplog_fence/7");
    const std::string fence_key = cvm::PartitionOpLogFenceKey(kNs, 7);
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey(
        fence_key, cvm::PartitionOpLogFencePrefix(kNs), parsed));
    EXPECT_EQ(parsed, 7u);

    // Snapshot jobs.
    const std::string job_key = cvm::PartitionSnapshotJobKey(kNs, 1023);
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey(
        job_key, cvm::PartitionSnapshotJobPrefix(kNs), parsed));
    EXPECT_EQ(parsed, 1023u);

    // Ready markers, in both layouts.
    const std::string ready_key = cvm::PartitionReadyKey(kNs, 1023);
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey(
        ready_key, cvm::PartitionReadyPrefix(kNs), parsed));
    EXPECT_EQ(parsed, 1023u);
    const std::string rank_ready_key =
        cvm::PartitionReadyKey(kNs, 16383, false);
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey(
        rank_ready_key, cvm::PartitionReadyPrefix(kNs, false), parsed, false));
    EXPECT_EQ(parsed, 16383u);

    // Object estimates, in both layouts.
    const std::string estimate_key = cvm::PartitionObjectEstimateKey(kNs, 5);
    EXPECT_TRUE(
        cvm::ParsePartitionAssignmentKey(estimate_key, PrefixOf(estimate_key),
                                         parsed));
    EXPECT_EQ(parsed, 5u);
    const std::string rank_estimate_key =
        cvm::PartitionObjectEstimateKey(kNs, 5, false);
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey(
        rank_estimate_key, PrefixOf(rank_estimate_key), parsed, false));
    EXPECT_EQ(parsed, 5u);

    // Keys whose last component is not an id do not parse.
    parsed = 55;
    for (const std::string& key :
         {cvm::PartitionSnapshotByteTriggerKey(kNs, 7),
          cvm::PartitionSnapshotGapKey(kNs, 7, "m1"),
          cvm::PartitionStandbyProgressKey(kNs, 7, "m1"),
          cvm::PartitionStandbyStalledKey(kNs, 7, "m1")}) {
        SCOPED_TRACE(key);
        EXPECT_FALSE(
            cvm::ParsePartitionAssignmentKey(key, PrefixOf(key), parsed));
    }

    // Ids outside the fixed range are rejected even on unpadded keys.
    EXPECT_EQ(cvm::PartitionOpLogFenceKey(kNs, 4294967295u),
              "/cvm/ns/oplog_fence/4294967295");
    EXPECT_FALSE(cvm::ParsePartitionAssignmentKey(
        cvm::PartitionOpLogFenceKey(kNs, 4294967295u),
        cvm::PartitionOpLogFencePrefix(kNs), parsed));
    EXPECT_FALSE(cvm::ParsePartitionAssignmentKey(
        cvm::PartitionOpLogFenceKey(kNs, 1024),
        cvm::PartitionOpLogFencePrefix(kNs), parsed));
    EXPECT_EQ(parsed, 55u);
}

TEST(CvmTypesLayoutTest, ReshardIntentKeysAreZeroPaddedToFiveDigits) {
    EXPECT_EQ(cvm::ReshardIntentPrefix(kNs), "/cvm/ns/reshard_intent/");
    EXPECT_EQ(cvm::ReshardIntentKey(kNs, 0), "/cvm/ns/reshard_intent/00000");
    EXPECT_EQ(cvm::ReshardIntentKey(kNs, 7), "/cvm/ns/reshard_intent/00007");
    EXPECT_EQ(cvm::ReshardIntentKey(kNs, 1023), "/cvm/ns/reshard_intent/01023");
    EXPECT_EQ(cvm::ReshardIntentKey(kNs, 9999), "/cvm/ns/reshard_intent/09999");
    EXPECT_EQ(cvm::ReshardIntentKey(kNs, 16383),
              "/cvm/ns/reshard_intent/16383");
    EXPECT_EQ(cvm::ReshardIntentKey(kNs, 99999),
              "/cvm/ns/reshard_intent/99999");
    EXPECT_EQ(cvm::ReshardIntentKey(kNs, 4294967295u),
              "/cvm/ns/reshard_intent/4294967295");
    // Intent keys are five digits wide, unlike the four digit assignments.
    EXPECT_NE(cvm::ReshardIntentKey(kNs, 7), cvm::AssignmentKey(kNs, 7));

    uint32_t parsed = 0;
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey(
        cvm::ReshardIntentKey(kNs, 1023), cvm::ReshardIntentPrefix(kNs),
        parsed));
    EXPECT_EQ(parsed, 1023u);
    EXPECT_FALSE(cvm::ParsePartitionAssignmentKey(
        cvm::ReshardIntentKey(kNs, 16383), cvm::ReshardIntentPrefix(kNs),
        parsed));
    EXPECT_EQ(parsed, 1023u);
}

// ---------------------------------------------------------------------------
// cvm_types.h
// ---------------------------------------------------------------------------

TEST(CvmTypesLayoutTest, PartitionLayoutDefaultsDescribeTheFixedSchema) {
    const PartitionLayout layout;
    EXPECT_EQ(layout.schema_version, cvm::kPartitionLayoutVersion);
    EXPECT_EQ(layout.schema_version, 1u);
    EXPECT_EQ(layout.partition_count, cvm::kPartitionCount);
    EXPECT_EQ(layout.partition_count, 1024u);
    EXPECT_EQ(layout.legacy_primary_count, 0u);
    EXPECT_EQ(layout.legacy_rank_count, 0u);
    EXPECT_EQ(layout.legacy_hash_partition_count, 0u);
    EXPECT_TRUE(layout.fixed_partitions());
    EXPECT_TRUE(layout.valid());
    EXPECT_EQ(layout.assignment_count(), cvm::kPartitionCount);
    EXPECT_EQ(layout.assignment_count(), 1024u);
}

TEST(CvmTypesLayoutTest, FixedLayoutIgnoresTheLegacyFields) {
    // A fixed layout is valid whatever the legacy fields hold.
    const PartitionLayout layout{1, cvm::kPartitionCount, 5, 7,
                                 cvm::kLegacyHashPartitionCount};
    EXPECT_TRUE(layout.fixed_partitions());
    EXPECT_TRUE(layout.valid());
    EXPECT_EQ(layout.assignment_count(), 1024u);

    // Only the partition count decides, and it is always the assignment count.
    const std::vector<uint32_t> counts = {0u,       1u,    1023u,
                                          1025u,    16384u, 4294967295u};
    for (const uint32_t count : counts) {
        PartitionLayout other = layout;
        other.partition_count = count;
        SCOPED_TRACE(count);
        EXPECT_TRUE(other.fixed_partitions());
        EXPECT_FALSE(other.valid());
        EXPECT_EQ(other.assignment_count(), count);
    }
}

TEST(CvmTypesLayoutTest, LegacyLayoutRequiresAPowerOfTwoHashDomain) {
    // {schema_version, partition_count, legacy_primary_count,
    //  legacy_rank_count, legacy_hash_partition_count}
    const std::vector<PartitionLayout> valid = {
        {0, 0, 1, 1, 1},
        {0, 0, 1, 1, 2},
        {0, 0, 1, 2, 2},
        {0, 0, 3, 7, 8},
        {0, 0, 4, 1024, 1024},
        {0, 0, 2, 16384, cvm::kLegacyHashPartitionCount},
    };
    for (const auto& layout : valid) {
        SCOPED_TRACE(::testing::Message()
                     << layout.schema_version << "/"
                     << layout.partition_count << "/"
                     << layout.legacy_primary_count << "/"
                     << layout.legacy_rank_count << "/"
                     << layout.legacy_hash_partition_count);
        EXPECT_FALSE(layout.fixed_partitions());
        EXPECT_TRUE(layout.valid());
        EXPECT_EQ(layout.assignment_count(), layout.legacy_rank_count);
    }

    const std::vector<PartitionLayout> invalid = {
        {0, 1, 1, 2, 16384},          // a legacy layout carries no partitions
        {0, 1024, 1, 2, 16384},       // partition_count must stay 0
        {0, 0, 0, 2, 16384},          // no primaries
        {0, 0, 1, 0, 16384},          // no ranks
        {0, 0, 1, 3, 2},              // more ranks than hash slots
        {0, 0, 1, 2, 0},              // empty hash domain
        {0, 0, 1, 1, 0},              // empty hash domain
        {0, 0, 1, 2, 3},              // not a power of two
        {0, 0, 1, 1, 6},              // not a power of two
        {0, 0, 1, 1, 12},             // not a power of two
        {0, 0, 1, 1, 1000},           // not a power of two
        {0, 0, 1, 1, 16383},          // not a power of two
        {0, 0, 1, 1, 32768},          // above the legacy hash domain
        {0, 0, 1, 1, 65536},          // above the legacy hash domain
        {0, 0, 1, 1, 1048576},        // above the legacy hash domain
        {2, 0, 1, 2, 16384},          // unknown schema version
        {3, 0, 1, 2, 16384},          // unknown schema version
        {4294967295u, 0, 1, 2, 16384},  // unknown schema version
    };
    for (const auto& layout : invalid) {
        SCOPED_TRACE(::testing::Message()
                     << layout.schema_version << "/"
                     << layout.partition_count << "/"
                     << layout.legacy_primary_count << "/"
                     << layout.legacy_rank_count << "/"
                     << layout.legacy_hash_partition_count);
        EXPECT_FALSE(layout.fixed_partitions());
        EXPECT_FALSE(layout.valid());
    }
}

TEST(CvmTypesLayoutTest, AssignmentCountReportsTheSchemaSpecificCount) {
    // Fixed: the partition count, even when it is wrong.
    EXPECT_EQ((PartitionLayout{1, 512, 0, 0, 0}).assignment_count(), 512u);
    EXPECT_EQ((PartitionLayout{1, 0, 0, 0, 0}).assignment_count(), 0u);
    EXPECT_EQ((PartitionLayout{1, 2048, 9, 9, 9}).assignment_count(), 2048u);
    // Legacy: the rank count, even when the layout is invalid.
    EXPECT_EQ((PartitionLayout{0, 0, 1, 2, 16384}).assignment_count(), 2u);
    EXPECT_EQ((PartitionLayout{0, 0, 1, 3, 2}).assignment_count(), 3u);
    EXPECT_EQ((PartitionLayout{0, 0, 1, 0, 16384}).assignment_count(), 0u);
    EXPECT_EQ((PartitionLayout{2, 0, 1, 5, 16384}).assignment_count(), 5u);
}

TEST(CvmTypesLayoutTest, PartitionLayoutEqualityComparesEveryField) {
    const PartitionLayout base{1, 1024, 2, 3, 4};
    EXPECT_EQ(base, (PartitionLayout{1, 1024, 2, 3, 4}));
    EXPECT_EQ(base, base);
    EXPECT_NE(base, (PartitionLayout{0, 1024, 2, 3, 4}));
    EXPECT_NE(base, (PartitionLayout{1, 1023, 2, 3, 4}));
    EXPECT_NE(base, (PartitionLayout{1, 1024, 0, 3, 4}));
    EXPECT_NE(base, (PartitionLayout{1, 1024, 2, 0, 4}));
    EXPECT_NE(base, (PartitionLayout{1, 1024, 2, 3, 0}));

    // The defaulted comparison is symmetric.
    const PartitionLayout other{1, 1024, 2, 3, 5};
    EXPECT_FALSE(base == other);
    EXPECT_FALSE(other == base);

    PartitionLayout copy = base;
    EXPECT_EQ(copy, base);
    copy.legacy_rank_count = 9;
    EXPECT_NE(copy, base);
}

TEST(CvmTypesLayoutTest, RouteTableValidityIgnoresEntriesAndVersion) {
    cvm::RouteTable table;
    EXPECT_EQ(table.version, 0u);
    EXPECT_EQ(table.partition_count, cvm::kPartitionCount);
    EXPECT_EQ(table.schema_version, cvm::kPartitionLayoutVersion);
    EXPECT_EQ(table.legacy_hash_partition_count, 0u);
    EXPECT_TRUE(table.entries.empty());
    EXPECT_TRUE(table.fixed_partitions());
    EXPECT_TRUE(table.valid_layout());

    // Version and entries never take part in the layout check.
    table.version = 42;
    table.entries.push_back({1, "A", "a:1", 7, 0, ""});
    EXPECT_TRUE(table.valid_layout());

    cvm::RouteTable fixed_bad = table;
    fixed_bad.partition_count = 1023;
    EXPECT_FALSE(fixed_bad.valid_layout());
    fixed_bad.partition_count = cvm::kPartitionCount;
    fixed_bad.legacy_hash_partition_count = 1;
    EXPECT_FALSE(fixed_bad.valid_layout());

    // Legacy tables: schema 0, at least one rank, ranks <= hash slots and a
    // power-of-two hash domain.
    const std::vector<std::pair<uint32_t, uint32_t>> valid_legacy = {
        {1, 1},   {1, 2},     {2, 2},      {7, 8},   {8, 8},
        {1024, 1024}, {16384, 16384}, {2, 16384}, {1024, 16384}};
    for (const auto& [ranks, hash] : valid_legacy) {
        cvm::RouteTable legacy;
        legacy.schema_version = 0;
        legacy.partition_count = ranks;
        legacy.legacy_hash_partition_count = hash;
        SCOPED_TRACE(::testing::Message() << ranks << "/" << hash);
        EXPECT_FALSE(legacy.fixed_partitions());
        EXPECT_TRUE(legacy.valid_layout());
    }

    const std::vector<std::pair<uint32_t, uint32_t>> invalid_legacy = {
        {0, 16384}, {0, 0},    {1, 0},   {2, 0},    {3, 2},
        {9, 8},     {2, 3},    {2, 6},   {1, 16383}, {1, 32768}, {1, 65536}};
    for (const auto& [ranks, hash] : invalid_legacy) {
        cvm::RouteTable legacy;
        legacy.schema_version = 0;
        legacy.partition_count = ranks;
        legacy.legacy_hash_partition_count = hash;
        SCOPED_TRACE(::testing::Message() << ranks << "/" << hash);
        EXPECT_FALSE(legacy.fixed_partitions());
        EXPECT_FALSE(legacy.valid_layout());
    }

    // An unknown schema version is neither fixed nor a valid legacy table.
    const std::vector<uint32_t> unknown_schemas = {2u, 3u, 4294967295u};
    for (const uint32_t schema : unknown_schemas) {
        cvm::RouteTable unknown;
        unknown.schema_version = schema;
        unknown.partition_count = 2;
        unknown.legacy_hash_partition_count = cvm::kLegacyHashPartitionCount;
        SCOPED_TRACE(schema);
        EXPECT_FALSE(unknown.fixed_partitions());
        EXPECT_FALSE(unknown.valid_layout());
        // Even the fixed partition count does not rescue it.
        unknown.partition_count = cvm::kPartitionCount;
        unknown.legacy_hash_partition_count = 0;
        EXPECT_FALSE(unknown.valid_layout());
    }
}

TEST(CvmTypesLayoutTest, SameRouteContentIgnoresOnlyTheVersion) {
    cvm::RouteTable a;
    a.entries.push_back({1, "A", "a:1", 7, 0, ""});
    a.entries.push_back({2, "B", "b:1", 8, 1, "c:1"});
    cvm::RouteTable b = a;
    EXPECT_TRUE(cvm::SameRouteContent(a, b));
    EXPECT_TRUE(cvm::SameRouteContent(b, a));
    EXPECT_TRUE(cvm::SameRouteContent(a, a));

    b.version = 99;
    EXPECT_TRUE(cvm::SameRouteContent(a, b));

    // Legacy tables compare by rank count and slot count as well.
    cvm::RouteTable legacy_a;
    legacy_a.schema_version = 0;
    legacy_a.partition_count = 2;
    legacy_a.legacy_hash_partition_count = cvm::kLegacyHashPartitionCount;
    cvm::RouteTable legacy_b = legacy_a;
    legacy_b.version = 5;
    EXPECT_TRUE(cvm::SameRouteContent(legacy_a, legacy_b));
    EXPECT_FALSE(cvm::SameRouteContent(a, legacy_a));

    // Reordered entries are different content.
    cvm::RouteTable reordered = a;
    std::swap(reordered.entries[0], reordered.entries[1]);
    EXPECT_FALSE(cvm::SameRouteContent(a, reordered));

    // An extra entry is different content.
    cvm::RouteTable extra = a;
    extra.entries.push_back(a.entries[0]);
    EXPECT_FALSE(cvm::SameRouteContent(a, extra));

    // Empty tables are equal whatever the version.
    cvm::RouteTable empty_a;
    cvm::RouteTable empty_b;
    empty_b.version = 3;
    EXPECT_TRUE(cvm::SameRouteContent(empty_a, empty_b));
}

TEST(CvmTypesLayoutTest, RouteEntryEqualityComparesEveryField) {
    const cvm::RouteEntry base{1, "A", "a:1", 7, 0, ""};
    EXPECT_EQ(base, (cvm::RouteEntry{1, "A", "a:1", 7, 0, ""}));
    EXPECT_EQ(cvm::RouteEntry(), cvm::RouteEntry());
    EXPECT_NE(cvm::RouteEntry(), base);

    const std::vector<cvm::RouteEntry> others = {
        {2, "A", "a:1", 7, 0, ""},
        {1, "B", "a:1", 7, 0, ""},
        {1, "A", "b:1", 7, 0, ""},
        {1, "A", "a:1", 8, 0, ""},
        {1, "A", "a:1", 7, 1, ""},
        {1, "A", "a:1", 7, 0, "c:1"},
    };
    for (const auto& other : others) {
        EXPECT_NE(base, other);
        EXPECT_NE(other, base);
    }
}

TEST(CvmTypesLayoutTest, MasterRegistrationLessOrdersByRevisionThenId) {
    cvm::MasterRegistration a;
    a.master_id = "a";
    a.create_revision = 5;
    cvm::MasterRegistration b;
    b.master_id = "b";
    b.create_revision = 5;
    cvm::MasterRegistration c;
    c.master_id = "c";
    c.create_revision = 1;
    cvm::MasterRegistration negative;
    negative.master_id = "z";
    negative.create_revision = -1;

    // The revision wins over the id.
    EXPECT_TRUE(cvm::MasterRegistrationLess(c, a));
    EXPECT_TRUE(cvm::MasterRegistrationLess(c, b));
    EXPECT_FALSE(cvm::MasterRegistrationLess(a, c));
    // Equal revisions fall back to the id.
    EXPECT_TRUE(cvm::MasterRegistrationLess(a, b));
    EXPECT_FALSE(cvm::MasterRegistrationLess(b, a));
    // Irreflexive.
    EXPECT_FALSE(cvm::MasterRegistrationLess(a, a));
    // A missing revision (0) sorts after a negative one.
    EXPECT_TRUE(cvm::MasterRegistrationLess(negative, a));
    EXPECT_FALSE(cvm::MasterRegistrationLess(a, negative));

    // Every other field is ignored by the comparator.
    cvm::MasterRegistration noisy = a;
    noisy.address = "z:1";
    noisy.role = static_cast<int32_t>(cvm::MasterRole::kStandby);
    noisy.registered_at_ms = 99;
    noisy.host_id = "h";
    noisy.availability_zone = "az";
    noisy.snapshot_rpc_port = 1;
    EXPECT_FALSE(cvm::MasterRegistrationLess(a, noisy));
    EXPECT_FALSE(cvm::MasterRegistrationLess(noisy, a));

    // The comparator is a strict weak order usable by std::sort.
    std::vector<cvm::MasterRegistration> members = {b, c, a, noisy, negative};
    std::sort(members.begin(), members.end(), cvm::MasterRegistrationLess);
    EXPECT_TRUE(std::is_sorted(members.begin(), members.end(),
                               cvm::MasterRegistrationLess));
    ASSERT_EQ(members.size(), 5u);
    EXPECT_EQ(members[0].master_id, "z");  // revision -1
    EXPECT_EQ(members[1].master_id, "c");  // revision 1
    EXPECT_EQ(members[2].master_id, "a");  // revision 5
    EXPECT_EQ(members[3].master_id, "a");  // same id, same revision
    EXPECT_EQ(members[4].master_id, "b");  // revision 5
}

TEST(CvmTypesLayoutTest, IsMemberAliveMatchesIdsIncludingEmptyOnes) {
    cvm::MasterRegistration m1;
    m1.master_id = "m1";
    cvm::MasterRegistration m2;
    m2.master_id = "m2";
    cvm::MasterRegistration blank;  // an empty master id

    EXPECT_FALSE(cvm::IsMemberAlive({}, "m1"));
    const std::vector<cvm::MasterRegistration> members = {m1, m2};
    EXPECT_TRUE(cvm::IsMemberAlive(members, "m1"));
    EXPECT_TRUE(cvm::IsMemberAlive(members, "m2"));
    EXPECT_FALSE(cvm::IsMemberAlive(members, "m3"));
    EXPECT_FALSE(cvm::IsMemberAlive(members, "M1"));  // ids compare exactly
    EXPECT_FALSE(cvm::IsMemberAlive(members, ""));

    // An empty id is a member when a registration carries one.
    const std::vector<cvm::MasterRegistration> with_blank = {m1, blank};
    EXPECT_TRUE(cvm::IsMemberAlive(with_blank, ""));
    EXPECT_FALSE(cvm::IsMemberAlive(with_blank, "m2"));

    // Liveness ignores the role, the revision and duplicates.
    cvm::MasterRegistration standby = m2;
    standby.role = static_cast<int32_t>(cvm::MasterRole::kStandby);
    standby.create_revision = -7;
    const std::vector<cvm::MasterRegistration> duplicates = {m1, standby, m1};
    EXPECT_TRUE(cvm::IsMemberAlive(duplicates, "m2"));
    EXPECT_TRUE(cvm::IsMemberAlive(duplicates, "m1"));
    EXPECT_FALSE(cvm::IsMemberAlive(duplicates, "m9"));
}

TEST(CvmTypesLayoutTest, RecordDefaultsMatchTheDocumentedContracts) {
    const cvm::MasterRegistration reg;
    EXPECT_TRUE(reg.master_id.empty());
    EXPECT_TRUE(reg.address.empty());
    EXPECT_EQ(reg.role, 0);
    const auto role = static_cast<cvm::MasterRole>(reg.role);
    EXPECT_EQ(static_cast<int32_t>(role),
              static_cast<int32_t>(cvm::MasterRole::kPrimary));
    EXPECT_EQ(reg.registered_at_ms, 0);
    EXPECT_EQ(reg.create_revision, 0);
    EXPECT_TRUE(reg.host_id.empty());
    EXPECT_TRUE(reg.availability_zone.empty());
    EXPECT_EQ(reg.snapshot_rpc_port, 0u);

    const cvm::CvmWriteFence fence;
    EXPECT_TRUE(fence.master_id.empty());
    EXPECT_EQ(fence.term, 0);
    EXPECT_TRUE(fence.fixed_partitions);
    EXPECT_EQ(fence.leader_revision, 0);

    const cvm::PartitionAssign assign;
    EXPECT_EQ(assign.partition_id, 0u);
    EXPECT_TRUE(assign.primary_id.empty());
    EXPECT_TRUE(assign.standby_ids.empty());
    EXPECT_EQ(assign.state, 0);
    const auto state = static_cast<cvm::PartitionState>(assign.state);
    EXPECT_EQ(static_cast<int32_t>(state),
              static_cast<int32_t>(cvm::PartitionState::kStable));
    EXPECT_TRUE(assign.migrating_to_id.empty());
    EXPECT_EQ(assign.epoch, 0u);
    EXPECT_TRUE(assign.recovery_source_id.empty());
    EXPECT_EQ(assign.mod_revision, 0);
    EXPECT_EQ(assign.cold_epoch, 0u);
    EXPECT_TRUE(assign.migration_failures_ms.empty());

    const cvm::PinnedPartition pinned;
    EXPECT_EQ(pinned.partition_id, 0u);
    EXPECT_TRUE(pinned.target_id.empty());
    EXPECT_FALSE(pinned.force);

    const cvm::PartitionSnapshotJob job;
    EXPECT_EQ(job.partition_id, 0u);
    EXPECT_EQ(job.owner_epoch, 0u);
    EXPECT_TRUE(job.executor_id.empty());
    EXPECT_EQ(job.created_at_ms, 0);
    EXPECT_TRUE(job.leader_id.empty());
    EXPECT_EQ(job.leader_term, 0);
    EXPECT_FALSE(job.failed);

    const cvm::RebalanceControl control;
    EXPECT_FALSE(control.paused);
    EXPECT_TRUE(control.pinned.empty());
    EXPECT_TRUE(control.manual_queue.empty());
    EXPECT_EQ(control.request_seq, 0u);

    const cvm::ReshardIntent intent;
    EXPECT_EQ(intent.partition_id, 0u);
    EXPECT_TRUE(intent.source_primary_id.empty());
    EXPECT_TRUE(intent.target_primary_id.empty());

    // The snapshot trigger keeps its gaps keyed by reporter.
    const cvm::PartitionSnapshotTrigger trigger;
    EXPECT_EQ(trigger.byte_threshold_batch, 0u);
    EXPECT_TRUE(trigger.gaps.empty());
    cvm::PartitionSnapshotTrigger filled;
    filled.byte_threshold_batch = 4096;
    filled.gaps["m1"] = cvm::PartitionSnapshotTrigger::Gap{5, 9};
    EXPECT_EQ(filled.gaps.size(), 1u);
    EXPECT_EQ(filled.gaps.at("m1").owner_epoch, 5u);
    EXPECT_EQ(filled.gaps.at("m1").revision, 9);
    EXPECT_TRUE(filled.gaps.find("m2") == filled.gaps.end());
}

TEST(CvmTypesLayoutTest,
     RegistrationAndAssignmentJsonRoundTripDropsEtcdMetadata) {
    cvm::MasterRegistration reg;
    reg.master_id = "m1";
    reg.address = "10.0.0.1:9000";
    reg.role = static_cast<int32_t>(cvm::MasterRole::kStandby);
    reg.registered_at_ms = 1234;
    reg.create_revision = 77;
    reg.host_id = "host-1";
    reg.availability_zone = "az-1";
    reg.snapshot_rpc_port = 7000;

    std::string json;
    struct_json::to_json(reg, json);
    // The revision is etcd metadata, it is never part of the value.
    EXPECT_EQ(json.find("create_revision"), std::string::npos);
    EXPECT_NE(json.find("master_id"), std::string::npos);

    cvm::MasterRegistration decoded;
    struct_json::from_json(decoded, json);
    EXPECT_EQ(decoded.master_id, "m1");
    EXPECT_EQ(decoded.address, "10.0.0.1:9000");
    EXPECT_EQ(decoded.role, reg.role);
    EXPECT_EQ(decoded.registered_at_ms, 1234);
    EXPECT_EQ(decoded.host_id, "host-1");
    EXPECT_EQ(decoded.availability_zone, "az-1");
    EXPECT_EQ(decoded.snapshot_rpc_port, 7000u);
    EXPECT_EQ(decoded.create_revision, 0);

    cvm::PartitionAssign assign;
    assign.partition_id = 7;
    assign.primary_id = "A";
    assign.standby_ids = {"S1", "S2"};
    assign.state = static_cast<int32_t>(cvm::PartitionState::kMigrating);
    assign.migrating_to_id = "B";
    assign.epoch = 42;
    assign.recovery_source_id = "C";
    assign.mod_revision = 99;
    assign.cold_epoch = 5;
    assign.migration_failures_ms = {1, 2, 3};

    std::string assign_json;
    struct_json::to_json(assign, assign_json);
    EXPECT_EQ(assign_json.find("mod_revision"), std::string::npos);

    cvm::PartitionAssign assign_decoded;
    struct_json::from_json(assign_decoded, assign_json);
    EXPECT_EQ(assign_decoded.partition_id, 7u);
    EXPECT_EQ(assign_decoded.primary_id, "A");
    EXPECT_EQ(assign_decoded.standby_ids,
              (std::vector<std::string>{"S1", "S2"}));
    EXPECT_EQ(assign_decoded.state, assign.state);
    EXPECT_EQ(assign_decoded.migrating_to_id, "B");
    EXPECT_EQ(assign_decoded.epoch, 42u);
    EXPECT_EQ(assign_decoded.recovery_source_id, "C");
    EXPECT_EQ(assign_decoded.cold_epoch, 5u);
    EXPECT_EQ(assign_decoded.migration_failures_ms,
              (std::vector<int64_t>{1, 2, 3}));
    EXPECT_EQ(assign_decoded.mod_revision, 0);
}

TEST(CvmTypesLayoutTest, RouteTableJsonRoundTripPreservesTheContent) {
    cvm::RouteTable table;
    table.version = 3;
    table.entries.push_back({1, "A", "a:1", 7, 0, ""});
    table.entries.push_back({2, "B", "b:1", 8, 1, "c:1"});

    std::string json;
    struct_json::to_json(table, json);
    cvm::RouteTable decoded;
    struct_json::from_json(decoded, json);
    EXPECT_TRUE(cvm::SameRouteContent(table, decoded));
    EXPECT_EQ(decoded.version, 3u);
    ASSERT_EQ(decoded.entries.size(), 2u);
    EXPECT_EQ(decoded.entries[0], table.entries[0]);
    EXPECT_EQ(decoded.entries[1], table.entries[1]);

    // A legacy table survives the same round trip.
    cvm::RouteTable legacy;
    legacy.schema_version = 0;
    legacy.partition_count = 2;
    legacy.legacy_hash_partition_count = cvm::kLegacyHashPartitionCount;
    legacy.entries.push_back({1, "A", "a:1", 1, 0, ""});
    std::string legacy_json;
    struct_json::to_json(legacy, legacy_json);
    cvm::RouteTable legacy_decoded;
    struct_json::from_json(legacy_decoded, legacy_json);
    EXPECT_TRUE(cvm::SameRouteContent(legacy, legacy_decoded));
    EXPECT_FALSE(legacy_decoded.fixed_partitions());
    EXPECT_TRUE(legacy_decoded.valid_layout());
}

TEST(CvmTypesLayoutTest, RebalanceControlAndSnapshotJobJsonRoundTrip) {
    cvm::RebalanceControl control;
    control.paused = true;
    control.pinned.push_back({3, "A", true});
    control.manual_queue.push_back({4, "B", false});
    control.request_seq = 11;

    std::string control_json;
    struct_json::to_json(control, control_json);
    cvm::RebalanceControl control_decoded;
    struct_json::from_json(control_decoded, control_json);
    EXPECT_TRUE(control_decoded.paused);
    ASSERT_EQ(control_decoded.pinned.size(), 1u);
    EXPECT_EQ(control_decoded.pinned[0].partition_id, 3u);
    EXPECT_EQ(control_decoded.pinned[0].target_id, "A");
    EXPECT_TRUE(control_decoded.pinned[0].force);
    ASSERT_EQ(control_decoded.manual_queue.size(), 1u);
    EXPECT_EQ(control_decoded.manual_queue[0].partition_id, 4u);
    EXPECT_EQ(control_decoded.manual_queue[0].target_id, "B");
    EXPECT_FALSE(control_decoded.manual_queue[0].force);
    EXPECT_EQ(control_decoded.request_seq, 11u);

    cvm::PartitionSnapshotJob job;
    job.partition_id = 9;
    job.owner_epoch = 4;
    job.executor_id = "m2";
    job.created_at_ms = 555;
    job.leader_id = "m1";
    job.leader_term = 6;
    job.failed = true;

    std::string job_json;
    struct_json::to_json(job, job_json);
    cvm::PartitionSnapshotJob job_decoded;
    struct_json::from_json(job_decoded, job_json);
    EXPECT_EQ(job_decoded.partition_id, 9u);
    EXPECT_EQ(job_decoded.owner_epoch, 4u);
    EXPECT_EQ(job_decoded.executor_id, "m2");
    EXPECT_EQ(job_decoded.created_at_ms, 555);
    EXPECT_EQ(job_decoded.leader_id, "m1");
    EXPECT_EQ(job_decoded.leader_term, 6);
    EXPECT_TRUE(job_decoded.failed);
}

TEST(CvmTypesLayoutTest, ReshardIntentJsonRoundTrip) {
    cvm::ReshardIntent intent;
    intent.partition_id = 12;
    intent.source_primary_id = "A";
    intent.target_primary_id = "B";

    std::string json;
    struct_json::to_json(intent, json);
    cvm::ReshardIntent decoded;
    struct_json::from_json(decoded, json);
    EXPECT_EQ(decoded.partition_id, 12u);
    EXPECT_EQ(decoded.source_primary_id, "A");
    EXPECT_EQ(decoded.target_primary_id, "B");

    // An empty intent keeps its defaults through the codec.
    const cvm::ReshardIntent empty_intent;
    std::string empty_json;
    struct_json::to_json(empty_intent, empty_json);
    cvm::ReshardIntent empty_decoded;
    struct_json::from_json(empty_decoded, empty_json);
    EXPECT_EQ(empty_decoded.partition_id, 0u);
    EXPECT_TRUE(empty_decoded.source_primary_id.empty());
    EXPECT_TRUE(empty_decoded.target_primary_id.empty());
}

// ---------------------------------------------------------------------------
// legacy_partition_layout.h
// ---------------------------------------------------------------------------

TEST(CvmTypesLayoutTest, LegacyEnvironmentNamesAndVnodeCount) {
    EXPECT_STREQ(cvm::kLegacySubmasterLayoutEnv,
                 "MOONCAKE_ENABLE_LEGACY_SUBMASTER_LAYOUT");
    EXPECT_STREQ(cvm::kLegacyPartitionCountEnv,
                 "MC_STORE_PARTITION_SLOT_COUNT");
    EXPECT_EQ(cvm::kVnodeCount, 128);
    EXPECT_EQ(cvm::kLegacyHashPartitionCount, 16384);
    if (std::getenv(cvm::kLegacySubmasterLayoutEnv) == nullptr) {
        EXPECT_FALSE(cvm::LegacySubmasterLayoutEnabled());
    }
}

TEST(CvmTypesLayoutTest, LegacySlotCountFollowsTheEnvironmentOnce) {
    const char* value = std::getenv(cvm::kLegacyPartitionCountEnv);
    uint16_t parsed = 0;
    if (value != nullptr && *value != '\0') {
        if (!cvm::ParseLegacyPartitionCount(value, &parsed)) {
            GTEST_SKIP()
                << "an invalid MC_STORE_PARTITION_SLOT_COUNT aborts the process";
        }
        EXPECT_EQ(cvm::LegacyPartitionCount(), parsed);
    } else {
        EXPECT_EQ(cvm::LegacyPartitionCount(), cvm::kLegacyHashPartitionCount);
    }
    const uint32_t total = cvm::LegacyPartitionCount();
    EXPECT_GT(total, 0u);
    EXPECT_EQ(total & (total - 1), 0u);
    // The value is cached for the whole process.
    EXPECT_EQ(static_cast<uint32_t>(cvm::LegacyPartitionCount()), total);
}

TEST(CvmTypesLayoutTest, LegacySlotCountParserRejectsTrailingTextAndOverflow) {
    uint16_t parsed = 4242;
    // Both guards.
    EXPECT_FALSE(cvm::ParseLegacyPartitionCount(nullptr, nullptr));
    EXPECT_FALSE(cvm::ParseLegacyPartitionCount("", nullptr));
    EXPECT_FALSE(cvm::ParseLegacyPartitionCount(nullptr, &parsed));
    EXPECT_FALSE(cvm::ParseLegacyPartitionCount("", &parsed));

    const std::vector<const char*> rejected = {
        "0000",       "0",          "3",           "6",
        "12",         "1000",       "16383",       "16385",
        "32768",      "4294967295", "4294967296",  "99999999999",
        "1e3",        "1024\n",     "1024\t",      "\t1024",
        " 1024",      "1024 ",      "+1024",       "-1024",
        "-0",         "0x400",      "1.5",         "abc",
        "1024x",      "1 024",
    };
    for (const char* text : rejected) {
        SCOPED_TRACE(text);
        EXPECT_FALSE(cvm::ParseLegacyPartitionCount(text, &parsed));
    }
    EXPECT_EQ(parsed, 4242);

    const std::vector<std::pair<const char*, uint16_t>> accepted = {
        {"1", 1},
        {"2", 2},
        {"4", 4},
        {"1024", 1024},
        {"16384", 16384},
        {"0002", 2},
        {"0000000000000000001024", 1024},
    };
    for (const auto& [text, expected] : accepted) {
        SCOPED_TRACE(text);
        ASSERT_TRUE(cvm::ParseLegacyPartitionCount(text, &parsed));
        EXPECT_EQ(parsed, expected);
    }
    // 16384 is the largest accepted slot count.
    ASSERT_TRUE(cvm::ParseLegacyPartitionCount("16384", &parsed));
    EXPECT_EQ(parsed, 16384);
}

TEST(CvmTypesLayoutTest, LegacySlotMappingMasksTheHashIntoTheSlotDomain) {
    const uint32_t total = cvm::LegacyPartitionCount();
    const uint32_t mask = total - 1;
    const std::vector<uint32_t> hashes = {
        0u,      1u,      2u,          255u,        256u,     1023u,
        1024u,   total - 1, total,     total + 1,   0x7FFFFFFFu,
        0x80000000u, 0xFFFFFFFFu};
    for (const uint32_t hash : hashes) {
        SCOPED_TRACE(hash);
        EXPECT_EQ(static_cast<uint32_t>(cvm::LegacyPartitionOf(hash)),
                  hash & mask);
        EXPECT_LT(static_cast<uint32_t>(cvm::LegacyPartitionOf(hash)), total);
    }

    // The tenant scopes the key before the slot is derived.
    const TenantId tenant("tenant-a");
    const std::vector<std::string> keys = {"alpha", "", "path/key"};
    for (const std::string& key : keys) {
        SCOPED_TRACE(key);
        EXPECT_EQ(cvm::KeyToLegacyPartitionId(tenant, key),
                  cvm::LegacyPartitionOf(cvm::KeyHash(tenant, key)));
        EXPECT_EQ(cvm::KeyToLegacyPartitionId(TenantId::Default(), key),
                  cvm::LegacyPartitionOf(
                      cvm::KeyHash(TenantId::Default(), key)));
    }
    EXPECT_NE(cvm::KeyHash(tenant, "alpha"),
              cvm::KeyHash(TenantId::Default(), "alpha"));
}

TEST(CvmTypesLayoutTest, VNodePositionsEncodeTheIndexLittleEndian) {
    const uint32_t total = cvm::LegacyPartitionCount();
    const std::vector<std::string> ids = {"", "m1", "submaster-0"};
    const std::vector<uint16_t> vnodes = {0, 1, 255, 256, 257, 4095, 65535};
    for (const auto& id : ids) {
        for (const uint16_t vnode : vnodes) {
            Crc32c crc;
            crc.Extend(id.data(), id.size());
            const char bytes[2] = {static_cast<char>(vnode & 0xFFu),
                                   static_cast<char>((vnode >> 8) & 0xFFu)};
            crc.Extend(bytes, sizeof(bytes));
            const auto expected = static_cast<uint16_t>(crc.Final() &
                                                        (total - 1));
            SCOPED_TRACE(::testing::Message() << id << "/" << vnode);
            EXPECT_EQ(cvm::VNodePosition(id, vnode), expected);
            EXPECT_LT(static_cast<uint32_t>(cvm::VNodePosition(id, vnode)),
                      total);
            // The placement only depends on (master_id, vnode_index).
            EXPECT_EQ(cvm::VNodePosition(id, vnode), expected);
        }
    }
}

TEST(CvmTypesLayoutTest, LegacyRingWrapsSlotsAboveTheLastVirtualNode) {
    const uint32_t total = cvm::LegacyPartitionCount();
    const std::vector<std::string> ids = {"a", "b"};

    uint32_t max_position = 0;
    bool vnode_on_last_slot = false;
    for (const auto& id : ids) {
        for (uint16_t vnode = 0; vnode < cvm::kVnodeCount; ++vnode) {
            const uint32_t position = cvm::VNodePosition(id, vnode);
            max_position = std::max(max_position, position);
            if (position == total - 1) {
                vnode_on_last_slot = true;
            }
        }
    }

    const auto owner_of = [&ids](uint16_t slot) {
        return cvm::ResolveLegacyPartitionOwnerOnRing(ids, slot);
    };
    const std::string first_owner = owner_of(0);
    ASSERT_FALSE(first_owner.empty());

    // Slots past the domain always wrap to the first virtual node.
    EXPECT_EQ(owner_of(static_cast<uint16_t>(total)), first_owner);
    EXPECT_EQ(owner_of(65535), first_owner);

    if (!vnode_on_last_slot) {
        // Nothing covers the last slot, so it wraps to ring[0] as well.
        EXPECT_EQ(owner_of(static_cast<uint16_t>(total - 1)), first_owner);
        if (max_position + 1 < total) {
            const std::vector<uint32_t> wrapped = {
                max_position + 1, (max_position + total) / 2, total - 1};
            for (const uint32_t slot : wrapped) {
                if (slot > max_position && slot < total) {
                    EXPECT_EQ(owner_of(static_cast<uint16_t>(slot)),
                              first_owner)
                        << slot;
                }
            }
        }
    } else {
        // The first member in ids order wins the tie on that position.
        std::string expected;
        for (const auto& id : ids) {
            for (uint16_t vnode = 0; vnode < cvm::kVnodeCount; ++vnode) {
                if (cvm::VNodePosition(id, vnode) == total - 1) {
                    expected = id;
                    break;
                }
            }
            if (!expected.empty()) {
                break;
            }
        }
        ASSERT_FALSE(expected.empty());
        EXPECT_EQ(owner_of(static_cast<uint16_t>(total - 1)), expected);
    }
}

TEST(CvmTypesLayoutTest, LegacyRingCoversEverySlotExactlyOnceForTwoMembers) {
    const uint32_t total = cvm::LegacyPartitionCount();
    const std::vector<std::string> ids = {"a", "b"};
    std::vector<uint32_t> owners(total, 0);
    for (const auto& id : ids) {
        const auto owned = cvm::ResolveLegacyPartitionsOnRing(ids, id);
        ASSERT_FALSE(owned.empty());
        ASSERT_TRUE(std::is_sorted(owned.begin(), owned.end()));
        // Strictly increasing: a member never lists a slot twice.
        for (size_t i = 1; i < owned.size(); ++i) {
            ASSERT_LT(owned[i - 1], owned[i]) << i;
        }
        for (const auto slot : owned) {
            ASSERT_LT(static_cast<uint32_t>(slot), total);
            ++owners[slot];
            EXPECT_EQ(cvm::ResolveLegacyPartitionOwnerOnRing(ids, slot), id)
                << slot;
        }
    }
    EXPECT_TRUE(std::all_of(owners.begin(), owners.end(),
                            [](uint32_t n) { return n == 1; }));

    // A single member owns everything; an unknown member owns nothing.
    const auto solo = cvm::ResolveLegacyPartitionsOnRing({"solo"}, "solo");
    ASSERT_EQ(solo.size(), total);
    EXPECT_EQ(solo.front(), 0);
    EXPECT_EQ(solo.back(), static_cast<uint16_t>(total - 1));
    EXPECT_TRUE(cvm::ResolveLegacyPartitionsOnRing(ids, "solo").empty());
    EXPECT_TRUE(cvm::ResolveLegacyPartitionsOnRing({}, "").empty());
    EXPECT_TRUE(cvm::ResolveLegacyPartitionOwnerOnRing({}, 0).empty());
    EXPECT_EQ(cvm::ResolveLegacyPartitionOwnerOnRing({"solo"}, 0), "solo");
    EXPECT_EQ(cvm::ResolveLegacyPartitionOwnerOnRing(
                  {"solo"}, static_cast<uint16_t>(total - 1)),
              "solo");
}

TEST(CvmTypesLayoutTest, LegacyRankSegmentsStayInverseForEveryGroupCount) {
    const uint32_t total = cvm::LegacyPartitionCount();
    // Group counts that divide, do not divide, and exceed the slot domain.
    const std::vector<uint32_t> group_counts = {
        1, 2, 3, 7, 1024, total - 1, total, total + 1, 2 * total};
    for (const uint32_t groups : group_counts) {
        SCOPED_TRACE(groups);
        uint32_t next = 0;
        for (uint32_t rank = 0; rank < groups; ++rank) {
            const auto slots = cvm::LegacyPartitionsForRank(rank, groups);
            if (groups <= total) {
                ASSERT_FALSE(slots.empty()) << rank;
            }
            // Segments are ordered, disjoint and leave no hole.
            for (const auto slot : slots) {
                ASSERT_EQ(static_cast<uint32_t>(slot), next) << rank;
                ++next;
                ASSERT_EQ(cvm::LegacyPartitionToRank(slot, groups), rank);
            }
        }
        EXPECT_EQ(next, total);
        // The rank never decreases as the slot grows.
        for (uint32_t slot = 1; slot < total; ++slot) {
            ASSERT_LE(
                cvm::LegacyPartitionToRank(static_cast<uint16_t>(slot - 1),
                                           groups),
                cvm::LegacyPartitionToRank(static_cast<uint16_t>(slot),
                                           groups));
        }
    }

    // Defensive branches.
    EXPECT_FALSE(cvm::LegacyPartitionsForRank(0, 1).empty());
    EXPECT_EQ(cvm::LegacyPartitionsForRank(0, 1).size(), total);
    EXPECT_TRUE(cvm::LegacyPartitionsForRank(0, 0).empty());
    EXPECT_TRUE(cvm::LegacyPartitionsForRank(1, 0).empty());
    EXPECT_TRUE(cvm::LegacyPartitionsForRank(1, 1).empty());
    EXPECT_TRUE(cvm::LegacyPartitionsForRank(total, total).empty());
    EXPECT_TRUE(cvm::LegacyPartitionsForRank(total + 1, total).empty());
    EXPECT_TRUE(cvm::LegacyPartitionsForRank(1u << 20, 2).empty());
    EXPECT_TRUE(
        cvm::LegacyPartitionsForRank(0xFFFFFFFFu, 0xFFFFFFFFu).empty());

    // A zero group count degrades to rank 0 instead of dividing by zero.
    EXPECT_EQ(cvm::LegacyPartitionToRank(0, 0), 0u);
    EXPECT_EQ(cvm::LegacyPartitionToRank(static_cast<uint16_t>(total - 1), 0),
              0u);
    // The first slot past the domain maps to the first rank past the groups.
    EXPECT_EQ(cvm::LegacyPartitionToRank(static_cast<uint16_t>(total), 2), 2u);
    EXPECT_EQ(cvm::LegacyPartitionToRank(static_cast<uint16_t>(total), total),
              total);
}

TEST(CvmTypesLayoutTest, LegacyPrimaryIdsTieBreakOnMasterIdAndCopyTheInput) {
    const auto member = [](const std::string& id, int64_t revision) {
        cvm::MasterRegistration m;
        m.master_id = id;
        m.create_revision = revision;
        return m;
    };
    // Equal revisions fall back to the id; a negative revision sorts first;
    // the empty id is never a primary and duplicates collapse.
    const std::vector<cvm::MasterRegistration> members = {
        member("b", 2), member("a", 2), member("c", -1),
        member("", 0),  member("d", 2), member("a", 5)};

    EXPECT_TRUE(cvm::LegacyPrimaryIds({}, 1).empty());
    EXPECT_TRUE(cvm::LegacyPrimaryIds(members, 0).empty());
    EXPECT_EQ(cvm::LegacyPrimaryIds(members, 1),
              (std::vector<std::string>{"c"}));
    EXPECT_EQ(cvm::LegacyPrimaryIds(members, 2),
              (std::vector<std::string>{"c", "a"}));
    EXPECT_EQ(cvm::LegacyPrimaryIds(members, 3),
              (std::vector<std::string>{"c", "a", "b"}));
    EXPECT_EQ(cvm::LegacyPrimaryIds(members, 4),
              (std::vector<std::string>{"c", "a", "b", "d"}));
    // A larger count stops at the last unique, non empty id.
    EXPECT_EQ(cvm::LegacyPrimaryIds(members, 100),
              (std::vector<std::string>{"c", "a", "b", "d"}));

    // Registrations without an id never become primaries.
    const std::vector<cvm::MasterRegistration> blanks = {member("", 1),
                                                        member("", 2)};
    EXPECT_TRUE(cvm::LegacyPrimaryIds(blanks, 3).empty());

    // The caller's vector is not reordered: the members are taken by value.
    std::vector<cvm::MasterRegistration> copy = members;
    cvm::LegacyPrimaryIds(copy, 2);
    ASSERT_EQ(copy.size(), members.size());
    EXPECT_EQ(copy[0].master_id, "b");
    EXPECT_EQ(copy[1].master_id, "a");
    EXPECT_EQ(copy[2].master_id, "c");
    EXPECT_EQ(copy[3].master_id, "");
    EXPECT_EQ(copy[4].master_id, "d");
    EXPECT_EQ(copy[5].master_id, "a");
}

}  // namespace
}  // namespace mooncake::test
