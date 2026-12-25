// Pure, in-memory unit tests for the vsegment helpers. Nothing here needs etcd,
// the network, a Transfer Engine or a running master process: every case drives
// either a free function / value type directly, or a VSegmentManager /
// VSegmentService that is wired to an in-process committer.
//
// tests/vsegment_test.cpp and tests/vsegment_reconcile_pending_test.cpp already
// cover the happy paths. The cases below target the branches they do not reach:
// invalid ids and epochs, out-of-range partitions, empty inputs, duplicate
// entries, boundary sizes and error returns.
#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "ha/oplog/oplog_types.h"
#include "ha/oplog/ordered_oplog_writer.h"
#include "partition/vsegment_types.h"
#include "replica.h"
#include "rpc_types.h"
#include "vsegment/vsegment.h"
#include "vsegment/vsegment_ha.h"
#include "vsegment/vsegment_manager.h"
#include "vsegment/vsegment_metrics.h"
#include "vsegment/vsegment_oplog_mode.h"
#include "vsegment/vsegment_runtime.h"
#include "vsegment/vsegment_service.h"
#include "vsegment/vsegment_transfer.h"

namespace mooncake::vsegment {
namespace {

// ---------------------------------------------------------------------------
// Shared fixtures
// ---------------------------------------------------------------------------

VSegmentProfile MakeProfile(const std::string& name = "default",
                            uint32_t member_count = 2) {
    VSegmentProfile profile;
    profile.name = name;
    profile.member_count = member_count;
    profile.stripe_size = 64;
    profile.member_extent_size = 256;
    profile.io_alignment = 8;
    profile.required_medium = "DRAM";
    profile.initial_vsegment_count = 1;
    return profile;
}

PartitionVSegmentConfig MakeConfig(const std::string& partition_id = "partition-1",
                                   const std::string& profile_name = "default",
                                   uint64_t config_generation = 1) {
    PartitionVSegmentConfig config;
    config.partition_id = partition_id;
    config.profile_name = profile_name;
    config.initial_vsegment_count = 1;
    config.config_generation = config_generation;
    config.quotas = {{"segment-a", 0, 512}, {"segment-b", 1024, 512}};
    return config;
}

std::vector<PSegmentGeometry> MakeSegments(uint64_t capacity = 2048,
                                           uint64_t io_alignment = 8) {
    return {{"segment-a", capacity, 0, io_alignment, "DRAM", true, true, ""},
            {"segment-b", capacity, 0, io_alignment, "DRAM", true, true, ""}};
}

// A structurally valid two-member view: 512 logical bytes striped by 64 over
// segment-a [0,256) and segment-b [1024,1280).
VSegmentView MakeView(const std::string& vsegment_id = "vs-1") {
    VSegmentView view;
    view.vsegment_id = vsegment_id;
    view.partition_id = "partition-1";
    view.mapping_algorithm = MappingAlgorithm::ROUND_ROBIN;
    view.stripe_size = 64;
    view.logical_capacity = 512;
    view.members = {{"segment-a", 0, 256}, {"segment-b", 1024, 256}};
    view.checksum = ComputeViewChecksum(view);
    return view;
}

VSegmentLayoutEntry MakeLayoutEntry(const VSegmentView& view,
                                    uint64_t first_base_address = 0x200000,
                                    uint64_t base_address_step = 0) {
    VSegmentLayoutEntry entry;
    entry.vsegment_id = view.vsegment_id;
    entry.partition_id = view.partition_id;
    entry.stripe_size = view.stripe_size;
    entry.logical_capacity = view.logical_capacity;
    entry.mapping_algorithm = static_cast<uint32_t>(view.mapping_algorithm);
    entry.checksum = view.checksum;
    uint64_t base_address = first_base_address;
    for (const auto& member : view.members) {
        entry.members.push_back({member.segment_id, member.base_offset,
                                 member.length,
                                 "inline://" + member.segment_id,
                                 base_address});
        base_address += base_address_step;
    }
    return entry;
}

VSegmentStateSnapshot MakeState(const std::string& profile_name,
                                Lifecycle lifecycle,
                                const std::string& vsegment_id) {
    VSegmentStateSnapshot state;
    state.profile_name = profile_name;
    state.lifecycle = lifecycle;
    state.view = MakeView(vsegment_id);
    state.logical_allocation.logical_capacity = state.view.logical_capacity;
    state.logical_allocation.free_ranges = {{0, state.view.logical_capacity}};
    return state;
}

CompletedOperationRecord MakeCompleted(const std::string& operation_id,
                                       const std::string& allocation_id,
                                       OperationOutcome outcome,
                                       LogicalRange range) {
    CompletedOperationRecord record;
    record.operation_id = operation_id;
    record.allocation_id = allocation_id;
    record.outcome = outcome;
    record.range = range;
    return record;
}

VSegmentObjectReference MakeReference(const std::string& vsegment_id,
                                      uint64_t offset, uint64_t length,
                                      const std::string& operation_id,
                                      const std::string& allocation_id,
                                      bool committed) {
    VSegmentObjectReference reference;
    reference.replica.partition_id = "partition-1";
    reference.replica.vsegment_id = vsegment_id;
    reference.replica.logical_offset = offset;
    reference.replica.length = length;
    reference.replica.operation_id = operation_id;
    reference.allocation_id = allocation_id;
    reference.committed = committed;
    return reference;
}

PartitionPhysicalQuotaSnapshot MakeQuotaSnapshot() {
    PartitionPhysicalQuotaSnapshot snapshot;
    snapshot.config_generation = 1;
    snapshot.policy_digest = "policy";
    snapshot.default_profile = "default";
    snapshot.profile_specs = {MakeProfile()};
    snapshot.quotas = {{"partition-1", "default", "DRAM",
                        {{"segment-a", 0, 512}, {"segment-b", 1024, 512}}}};
    return snapshot;
}

VSegmentOpLogRecord MakeRecord(const std::string& partition_id,
                               uint64_t route_epoch, uint64_t metadata_revision,
                               const std::string& mutation, bool full_state) {
    VSegmentOpLogRecord record;
    record.partition_id = partition_id;
    record.route_epoch = route_epoch;
    record.metadata_revision = metadata_revision;
    record.mutation = mutation;
    record.full_state = full_state;
    return record;
}

OpLogEntry MakeStateEntry(const VSegmentOpLogRecord& record) {
    OpLogEntry entry;
    entry.op_type = OpType::VSEGMENT_STATE;
    entry.object_key = record.partition_id;
    struct_json::to_json(record, entry.payload);
    entry.checksum = ComputeOpLogChecksum(entry.payload);
    return entry;
}

PartitionVSegmentSnapshot MakeBaseSnapshot() {
    PartitionVSegmentSnapshot base;
    base.partition_id = "partition-1";
    base.config_generation = 1;
    base.route_epoch = 4;
    base.metadata_revision = 10;
    return base;
}

struct LoggedReservation {
    std::string operation_id;
    std::string vsegment_id;
    LogicalRange range;
};

struct CommitterLog {
    std::vector<std::string> mutations;
    std::vector<LoggedReservation> reservations;
    std::vector<std::string> releases;
    PartitionVSegmentSnapshot last_state;
};

// In-process committer: no etcd, no storage thread. It records every mutation
// and can fail a chosen mutation name (or every mutation) on demand.
class RecordingCommitter : public VSegmentStateCommitter {
   public:
    ErrorCode Commit(const PartitionVSegmentSnapshot& state,
                     const std::string& mutation,
                     std::string* detail) override {
        std::lock_guard<std::mutex> lock(mutex_);
        mutations.push_back(mutation);
        last_state = state;
        if (ShouldFail(mutation)) {
            if (detail) *detail = "injected persistence failure";
            return ErrorCode::PERSISTENT_FAIL;
        }
        return ErrorCode::OK;
    }

    ErrorCode CommitReservation(const std::string& /*partition_id*/,
                                const std::string& operation_id,
                                const std::string& vsegment_id,
                                const LogicalRange& range,
                                uint64_t /*route_epoch*/) override {
        std::lock_guard<std::mutex> lock(mutex_);
        mutations.push_back("logical_reserve");
        reservations.push_back({operation_id, vsegment_id, range});
        if (ShouldFail("logical_reserve")) return ErrorCode::PERSISTENT_FAIL;
        return ErrorCode::OK;
    }

    ErrorCode CommitRelease(const std::string& /*partition_id*/,
                            const std::string& operation_id,
                            uint64_t /*route_epoch*/) override {
        std::lock_guard<std::mutex> lock(mutex_);
        mutations.push_back("logical_release");
        releases.push_back(operation_id);
        if (ShouldFail("logical_release")) return ErrorCode::PERSISTENT_FAIL;
        return ErrorCode::OK;
    }

    std::vector<std::string> Mutations() {
        std::lock_guard<std::mutex> lock(mutex_);
        return mutations;
    }

    CommitterLog Log() {
        std::lock_guard<std::mutex> lock(mutex_);
        return {mutations, reservations, releases, last_state};
    }

    bool ShouldFail(const std::string& mutation) const {
        return fail_all || fail_mutations.count(mutation) != 0;
    }

    bool fail_all{false};
    std::set<std::string> fail_mutations;

   private:
    std::mutex mutex_;
    std::vector<std::string> mutations;
    std::vector<LoggedReservation> reservations;
    std::vector<std::string> releases;
    PartitionVSegmentSnapshot last_state;
};

std::shared_ptr<RecordingCommitter> MakeCommitter() {
    return std::make_shared<RecordingCommitter>();
}

class ScopedEnv {
   public:
    explicit ScopedEnv(const char* name) : name_(name) {
        if (const char* value = std::getenv(name)) old_value_ = value;
    }

    ~ScopedEnv() {
        if (old_value_) {
            setenv(name_, old_value_->c_str(), 1);
        } else {
            unsetenv(name_);
        }
    }

   private:
    const char* name_;
    std::optional<std::string> old_value_;
};

uint64_t MetricSample(const std::string& name) {
    const auto text = VSegmentMetrics::Instance().Serialize();
    const std::string prefix = "\n" + name + " ";
    const auto pos = text.find(prefix);
    if (pos == std::string::npos) return std::numeric_limits<uint64_t>::max();
    const auto begin = pos + prefix.size();
    const auto end = text.find('\n', begin);
    return std::stoull(text.substr(begin, end - begin));
}

// ---------------------------------------------------------------------------
// vsegment.cpp: profile / config / view / quota validation
// ---------------------------------------------------------------------------

TEST(VSegmentPureProfileTest, ValidateProfileRejectsEveryInvalidField) {
    const auto valid = MakeProfile();
    EXPECT_EQ(ValidateProfile(valid), ErrorCode::OK);

    std::string detail;
    auto expect_invalid = [&](const VSegmentProfile& profile,
                              const char* message) {
        detail.clear();
        EXPECT_EQ(ValidateProfile(profile, &detail), ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(detail, message);
    };

    auto profile = valid;
    profile.name.clear();
    expect_invalid(profile, "profile name is empty");

    profile = valid;
    profile.member_count = 1;
    expect_invalid(profile, "member_count must be at least 2");

    profile = valid;
    profile.member_count = 0;
    expect_invalid(profile, "member_count must be at least 2");

    profile = valid;
    profile.stripe_size = 0;
    expect_invalid(profile, "stripe_size must be positive");

    profile = valid;
    profile.member_extent_size = 0;
    expect_invalid(profile, "member_extent_size must be positive");

    profile = valid;
    profile.io_alignment = 0;
    expect_invalid(profile, "io_alignment must be positive");

    profile = valid;
    profile.initial_vsegment_count = 0;
    expect_invalid(profile, "initial_vsegment_count must be positive");

    // stripe_size 64 is not a multiple of the 128-byte alignment
    profile = valid;
    profile.io_alignment = 128;
    expect_invalid(profile, "stripe and extent must satisfy io_alignment");

    // aligned to 8 but not a multiple of the 64-byte stripe
    profile = valid;
    profile.member_extent_size = 72;
    expect_invalid(profile,
                   "member_extent_size must be a multiple of stripe_size");

    // member_extent_size * member_count overflows uint64
    profile = valid;
    profile.stripe_size = 1ull << 62;
    profile.member_extent_size = 1ull << 63;
    expect_invalid(profile, "profile logical_capacity overflows");

    // the detail pointer stays optional
    EXPECT_EQ(ValidateProfile(profile), ErrorCode::INVALID_PARAMS);
}

TEST(VSegmentPureConfigTest, ValidatePartitionConfigRejectsEveryInvalidField) {
    const auto valid = MakeConfig();
    EXPECT_EQ(ValidatePartitionConfig(valid), ErrorCode::OK);

    std::string detail;
    auto expect_invalid = [&](const PartitionVSegmentConfig& config,
                              const char* message) {
        detail.clear();
        EXPECT_EQ(ValidatePartitionConfig(config, &detail),
                  ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(detail, message);
    };

    auto config = valid;
    config.partition_id.clear();
    expect_invalid(config, "partition_id is empty");

    config = valid;
    config.profile_name.clear();
    expect_invalid(config, "profile_name is empty");

    config = valid;
    config.initial_vsegment_count = 0;
    expect_invalid(config, "initial_vsegment_count must be positive");

    config = valid;
    config.config_generation = 0;
    expect_invalid(config, "config_generation must be positive");

    config = valid;
    config.quotas.clear();
    expect_invalid(config, "quotas are empty");

    config = valid;
    config.quotas[0].segment_id.clear();
    expect_invalid(config, "quota segment_id is empty");

    config = valid;
    config.quotas[0].length = 0;
    expect_invalid(config, "quota length is zero");

    config = valid;
    config.quotas[0].base_offset = std::numeric_limits<uint64_t>::max();
    config.quotas[0].length = 2;
    expect_invalid(config, "quota range overflows");

    // unsorted declarations are compared after sorting by base_offset
    config = valid;
    config.quotas = {
        {"segment-a", 512, 64}, {"segment-b", 1024, 512}, {"segment-a", 0, 64}};
    EXPECT_EQ(ValidatePartitionConfig(config), ErrorCode::OK);
    config.quotas.push_back({"segment-a", 32, 64});
    expect_invalid(config, "overlapping quota ranges for segment-a");

    // touching ranges do not overlap
    config = valid;
    config.quotas = {{"segment-a", 0, 256}, {"segment-a", 256, 256}};
    EXPECT_EQ(ValidatePartitionConfig(config), ErrorCode::OK);
}

TEST(VSegmentPureConfigTest, ValidatePublishedConfigRejectsInconsistentInput) {
    const auto profile = MakeProfile();
    const auto config = MakeConfig();
    const auto segments = MakeSegments();
    EXPECT_EQ(ValidatePublishedConfig({profile}, {config}, segments, {}),
              ErrorCode::OK);
    // a published generation that is newer than the current one is accepted
    EXPECT_EQ(
        ValidatePublishedConfig({profile}, {config}, segments,
                                {{"partition-1", 0}}),
        ErrorCode::OK);

    std::string detail;
    auto expect_invalid = [&](const std::vector<VSegmentProfile>& profiles,
                              const std::vector<PartitionVSegmentConfig>&
                                  partitions,
                              const std::vector<PSegmentGeometry>& geometry,
                              const char* message) {
        detail.clear();
        EXPECT_EQ(ValidatePublishedConfig(profiles, partitions, geometry, {},
                                          &detail),
                  ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(detail, message);
    };

    auto invalid_profile = profile;
    invalid_profile.member_count = 1;
    expect_invalid({invalid_profile}, {config}, segments,
                   "member_count must be at least 2");
    expect_invalid({profile, profile}, {config}, segments,
                   "duplicate profile: default");

    auto geometry = segments;
    geometry[0].segment_id.clear();
    expect_invalid({profile}, {config}, geometry, "invalid psegment geometry");
    geometry = segments;
    geometry[0].capacity = 0;
    expect_invalid({profile}, {config}, geometry, "invalid psegment geometry");
    geometry = segments;
    geometry[0].io_alignment = 0;
    expect_invalid({profile}, {config}, geometry, "invalid psegment geometry");
    geometry = segments;
    geometry.push_back(segments[0]);
    expect_invalid({profile}, {config}, geometry,
                   "duplicate psegment geometry");

    auto invalid_config = config;
    invalid_config.config_generation = 0;
    expect_invalid({profile}, {invalid_config}, segments,
                   "config_generation must be positive");

    auto unknown_profile = config;
    unknown_profile.profile_name = "missing";
    expect_invalid({profile}, {unknown_profile}, segments,
                   "unknown profile: missing");

    auto unknown_psegment = config;
    unknown_psegment.quotas[0].segment_id = "segment-z";
    expect_invalid({profile}, {unknown_psegment}, segments,
                   "unknown psegment: segment-z");

    auto beyond_capacity = config;
    beyond_capacity.quotas[0].length = 4096;
    expect_invalid({profile}, {beyond_capacity}, segments,
                   "quota exceeds psegment capacity");

    // the larger of the profile and psegment alignments applies
    auto misaligned = config;
    misaligned.quotas[1].base_offset = 1028;
    geometry = segments;
    geometry[1].io_alignment = 16;
    expect_invalid({profile}, {misaligned}, geometry,
                   "quota does not satisfy I/O alignment");

    geometry = segments;
    geometry[0].medium = "NVMe";
    expect_invalid({profile}, {config}, geometry,
                   "psegment medium does not match profile");
    auto any_medium = profile;
    any_medium.required_medium.clear();
    EXPECT_EQ(ValidatePublishedConfig({any_medium}, {config}, geometry, {}),
              ErrorCode::OK);

    // cross-Partition overlap on one psegment
    const auto second_profile = MakeProfile("other");
    auto second_config = MakeConfig("partition-2", "other");
    second_config.quotas[0].base_offset = 256;
    second_config.quotas[1].base_offset = 1536;
    expect_invalid({profile, second_profile}, {config, second_config}, segments,
                   "cross-Partition quota overlap on segment-a");
}

TEST(VSegmentPureViewTest, ValidateViewStructureRejectsEveryInvalidLayout) {
    EXPECT_EQ(ValidateViewStructure(MakeView()), ErrorCode::OK);

    std::string detail;
    auto expect_invalid = [&](const VSegmentView& view, const char* message) {
        detail.clear();
        EXPECT_EQ(ValidateViewStructure(view, &detail),
                  ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(detail, message);
    };

    auto view = MakeView();
    view.vsegment_id.clear();
    expect_invalid(view, "view identity is empty");

    view = MakeView();
    view.partition_id.clear();
    expect_invalid(view, "view identity is empty");

    view = MakeView();
    view.mapping_algorithm = static_cast<MappingAlgorithm>(7);
    expect_invalid(view, "unsupported mapping_algorithm");

    view = MakeView();
    view.stripe_size = 0;
    expect_invalid(view, "view layout is empty");

    view = MakeView();
    view.members.clear();
    expect_invalid(view, "view layout is empty");

    // three members cannot split 512 bytes evenly
    view = MakeView();
    view.members.push_back({"segment-c", 2048, 256});
    expect_invalid(view, "logical capacity is not divisible by members");

    // a zero-length member
    view = MakeView();
    view.logical_capacity = 0;
    expect_invalid(view, "member length is incompatible with stripe_size");

    // a 64-byte member cannot hold a 128-byte stripe
    view = MakeView();
    view.stripe_size = 128;
    view.logical_capacity = 128;
    view.members = {{"segment-a", 0, 64}, {"segment-b", 1024, 64}};
    expect_invalid(view, "member length is incompatible with stripe_size");

    view = MakeView();
    view.members[0].segment_id.clear();
    expect_invalid(view, "invalid member extent");

    view = MakeView();
    view.members[1].length = 128;
    expect_invalid(view, "invalid member extent");

    view = MakeView();
    view.members[0].base_offset = std::numeric_limits<uint64_t>::max();
    expect_invalid(view, "invalid member extent");

    view = MakeView();
    view.members[1].segment_id = view.members[0].segment_id;
    expect_invalid(view, "invalid member extent");

    // the checksum is verified last and reports its own error code
    view = MakeView();
    view.checksum ^= 1;
    detail.clear();
    EXPECT_EQ(ValidateViewStructure(view, &detail),
              ErrorCode::CHECKSUM_MISMATCH);
    EXPECT_TRUE(detail.empty());
}

TEST(VSegmentPureViewTest, ValidateViewChecksProfileGeometry) {
    const auto profile = MakeProfile();
    EXPECT_EQ(ValidateView(MakeView(), profile), ErrorCode::OK);

    std::string detail;
    auto invalid_profile = profile;
    invalid_profile.member_count = 1;
    EXPECT_EQ(ValidateView(MakeView(), invalid_profile, &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "member_count must be at least 2");

    auto view = MakeView();
    view.vsegment_id.clear();
    EXPECT_EQ(ValidateView(view, profile, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "view identity is empty");

    view = MakeView();
    view.stripe_size = 128;
    view.checksum = ComputeViewChecksum(view);
    EXPECT_EQ(ValidateView(view, profile, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "view stripe_size does not match profile");

    VSegmentView three;
    three.vsegment_id = "vs-3";
    three.partition_id = "partition-1";
    three.stripe_size = 64;
    three.logical_capacity = 768;
    three.members = {{"segment-a", 0, 256},
                     {"segment-b", 1024, 256},
                     {"segment-c", 2048, 256}};
    three.checksum = ComputeViewChecksum(three);
    EXPECT_EQ(ValidateViewStructure(three), ErrorCode::OK);
    EXPECT_EQ(ValidateView(three, profile, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "view member count does not match profile");

    VSegmentView big;
    big.vsegment_id = "vs-big";
    big.partition_id = "partition-1";
    big.stripe_size = 64;
    big.logical_capacity = 1024;
    big.members = {{"segment-a", 0, 512}, {"segment-b", 1024, 512}};
    big.checksum = ComputeViewChecksum(big);
    EXPECT_EQ(ValidateViewStructure(big), ErrorCode::OK);
    EXPECT_EQ(ValidateView(big, profile, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "view logical_capacity does not match profile");

    // a structurally invalid view keeps its own error
    view = MakeView();
    view.checksum ^= 1;
    EXPECT_EQ(ValidateView(view, profile, &detail),
              ErrorCode::CHECKSUM_MISMATCH);
}

TEST(VSegmentPureQuotaTest, ValidateQuotaSnapshotRejectsInconsistentInput) {
    PartitionPhysicalQuotaSnapshot snapshot;
    snapshot.config_generation = 1;
    snapshot.policy_digest = "policy";
    snapshot.default_profile = "default";
    snapshot.profile_specs = {MakeProfile()};
    snapshot.quotas = {{"partition-1", "default", "DRAM",
                        {{"segment-a", 0, 512}, {"segment-b", 1024, 512}}}};
    const auto segments = MakeSegments();
    EXPECT_EQ(ValidateQuotaSnapshot(snapshot, segments), ErrorCode::OK);

    std::string detail;
    auto expect_invalid = [&](const PartitionPhysicalQuotaSnapshot& input,
                              const std::vector<PSegmentGeometry>& geometry,
                              const char* message) {
        detail.clear();
        EXPECT_EQ(ValidateQuotaSnapshot(input, geometry, &detail),
                  ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(detail, message);
    };

    auto invalid = snapshot;
    invalid.config_generation = 0;
    expect_invalid(invalid, segments,
                   "quota snapshot generation must be positive");

    invalid = snapshot;
    invalid.policy_digest.clear();
    expect_invalid(invalid, segments,
                   "quota snapshot policy_digest is empty");

    invalid = snapshot;
    invalid.default_profile.clear();
    expect_invalid(invalid, segments,
                   "quota snapshot default_profile is empty");

    invalid = snapshot;
    invalid.profile_specs = {MakeProfile(), MakeProfile()};
    expect_invalid(invalid, segments, "duplicate quota snapshot profile");

    invalid = snapshot;
    invalid.profile_specs[0].member_count = 1;
    expect_invalid(invalid, segments, "member_count must be at least 2");

    invalid = snapshot;
    invalid.default_profile = "missing";
    expect_invalid(invalid, segments,
                   "default_profile is not present in profile_specs");

    auto geometry = segments;
    geometry[0].segment_id.clear();
    expect_invalid(snapshot, geometry, "invalid psegment geometry");
    geometry = segments;
    geometry[1].capacity = 0;
    expect_invalid(snapshot, geometry, "invalid psegment geometry");
    geometry = segments;
    geometry[1].io_alignment = 0;
    expect_invalid(snapshot, geometry, "invalid psegment geometry");
    geometry = segments;
    geometry.push_back(segments[0]);
    expect_invalid(snapshot, geometry, "duplicate psegment geometry");

    invalid = snapshot;
    invalid.quotas[0].partition_id.clear();
    expect_invalid(invalid, segments,
                   "invalid empty quota identity or extents");
    invalid = snapshot;
    invalid.quotas[0].profile_name.clear();
    expect_invalid(invalid, segments,
                   "invalid empty quota identity or extents");
    invalid = snapshot;
    invalid.quotas[0].extents.clear();
    expect_invalid(invalid, segments,
                   "invalid empty quota identity or extents");
    invalid = snapshot;
    invalid.quotas.push_back(snapshot.quotas[0]);
    expect_invalid(invalid, segments, "duplicate partition/profile quota");
    invalid = snapshot;
    invalid.quotas[0].profile_name = "missing";
    expect_invalid(invalid, segments, "quota references unknown profile");
    invalid = snapshot;
    invalid.quotas[0].medium = "NVMe";
    expect_invalid(invalid, segments, "quota medium does not match profile");

    invalid = snapshot;
    invalid.quotas[0].extents[0].segment_id = "segment-z";
    expect_invalid(invalid, segments, "quota references unknown psegment");

    geometry = segments;
    geometry[0].healthy = false;
    expect_invalid(snapshot, geometry, "quota references ineligible psegment");
    geometry = segments;
    geometry[0].supports_unaligned_io = false;
    expect_invalid(snapshot, geometry, "quota references ineligible psegment");
    geometry = segments;
    geometry[0].medium = "NVMe";
    expect_invalid(snapshot, geometry, "quota psegment medium mismatch");

    invalid = snapshot;
    invalid.quotas[0].extents[0].length = 0;
    expect_invalid(invalid, segments, "quota extent exceeds psegment");
    invalid = snapshot;
    invalid.quotas[0].extents[0].base_offset =
        std::numeric_limits<uint64_t>::max();
    invalid.quotas[0].extents[0].length = 2;
    expect_invalid(invalid, segments, "quota extent exceeds psegment");
    invalid = snapshot;
    invalid.quotas[0].extents[0].length = 4096;
    expect_invalid(invalid, segments, "quota extent exceeds psegment");

    invalid = snapshot;
    invalid.quotas[0].extents[1].base_offset = 1028;
    geometry = segments;
    geometry[1].io_alignment = 16;
    expect_invalid(invalid, geometry, "quota extent is not aligned");

    // two Partitions may not own overlapping ranges of one psegment
    invalid = snapshot;
    invalid.quotas.push_back(
        {"partition-2", "default", "DRAM",
         {{"segment-a", 256, 512}, {"segment-b", 1536, 512}}});
    expect_invalid(invalid, segments,
                   "quota snapshot has overlapping extents on segment-a");
}

TEST(VSegmentPureQuotaTest, BuildPartitionConfigSelectsOneProfileQuota) {
    PartitionPhysicalQuotaSnapshot snapshot;
    snapshot.config_generation = 7;
    snapshot.policy_digest = "policy";
    snapshot.default_profile = "default";
    auto profile = MakeProfile();
    profile.initial_vsegment_count = 3;
    snapshot.profile_specs = {profile, MakeProfile("other")};
    snapshot.quotas = {
        {"partition-1", "default", "DRAM",
         {{"segment-a", 0, 512}, {"segment-b", 1024, 512}}},
        {"partition-2", "other", "DRAM", {{"segment-c", 0, 256}}}};

    PartitionVSegmentConfig config;
    std::string detail;
    EXPECT_EQ(BuildPartitionConfig(snapshot, "partition-1", "default", nullptr,
                                   &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "output config is null");

    EXPECT_EQ(BuildPartitionConfig(snapshot, "partition-1", "missing", &config,
                                   &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "unknown profile in quota snapshot");

    // the profile exists but this Partition has no quota for it
    EXPECT_EQ(BuildPartitionConfig(snapshot, "partition-2", "default", &config,
                                   &detail),
              ErrorCode::VSEGMENT_STATIC_QUOTA_INSUFFICIENT);
    EXPECT_EQ(BuildPartitionConfig(snapshot, "partition-9", "default", &config,
                                   &detail),
              ErrorCode::VSEGMENT_STATIC_QUOTA_INSUFFICIENT);

    ASSERT_EQ(BuildPartitionConfig(snapshot, "partition-1", "default", &config,
                                   &detail),
              ErrorCode::OK);
    EXPECT_EQ(config.partition_id, "partition-1");
    EXPECT_EQ(config.profile_name, "default");
    EXPECT_EQ(config.initial_vsegment_count, 3u);
    EXPECT_EQ(config.config_generation, 7u);
    ASSERT_EQ(config.quotas.size(), 2u);
    EXPECT_EQ(config.quotas[0].segment_id, "segment-a");
    EXPECT_EQ(config.quotas[0].base_offset, 0u);
    EXPECT_EQ(config.quotas[0].length, 512u);
    EXPECT_EQ(config.quotas[1].segment_id, "segment-b");
    EXPECT_EQ(config.quotas[1].base_offset, 1024u);
}

// ---------------------------------------------------------------------------
// vsegment.cpp: PartitionQuotaAllocator
// ---------------------------------------------------------------------------

TEST(VSegmentPureAllocatorTest, AllocateRejectsInvalidRequests) {
    PartitionQuotaAllocator allocator(MakeConfig());
    const auto profile = MakeProfile();

    auto unknown_profile = profile;
    unknown_profile.name = "other";
    auto result = allocator.Allocate("vs-1", unknown_profile);
    EXPECT_EQ(result.error, ErrorCode::VSEGMENT_STATIC_QUOTA_INSUFFICIENT);
    EXPECT_EQ(result.detail, "Partition has no quota for profile other");

    result = allocator.Allocate("", profile);
    EXPECT_EQ(result.error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(result.detail, "vsegment_id is empty");

    auto invalid_profile = profile;
    invalid_profile.member_count = 1;
    result = allocator.Allocate("vs-1", invalid_profile);
    EXPECT_EQ(result.error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(result.detail, "member_count must be at least 2");

    // an overlapping quota configuration is rejected at allocation time
    auto overlapping = MakeConfig();
    overlapping.quotas.push_back({"segment-a", 128, 64});
    PartitionQuotaAllocator overlapping_allocator(overlapping);
    result = overlapping_allocator.Allocate("vs-1", profile);
    EXPECT_EQ(result.error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(result.detail, "overlapping quota ranges for segment-a");

    // a segment without a large enough free range is not eligible
    auto small = MakeConfig();
    small.quotas[1].length = 128;
    PartitionQuotaAllocator small_allocator(small);
    result = small_allocator.Allocate("vs-1", profile);
    EXPECT_EQ(result.error, ErrorCode::VSEGMENT_STATIC_QUOTA_INSUFFICIENT);
    EXPECT_NE(result.detail.find("only 1 are available"), std::string::npos);
    EXPECT_EQ(small_allocator.FreeBytes("segment-b"), 128u);
}

TEST(VSegmentPureAllocatorTest, AllocateSkipsExcludedSegments) {
    PartitionQuotaAllocator allocator(MakeConfig());
    const auto profile = MakeProfile();

    const std::set<std::string> excluded{"segment-a"};
    auto result = allocator.Allocate("vs-1", profile, &excluded);
    EXPECT_EQ(result.error, ErrorCode::VSEGMENT_STATIC_QUOTA_INSUFFICIENT);
    EXPECT_NE(result.detail.find("only 1 are available"), std::string::npos);
    EXPECT_NE(
        result.detail.find("(1 excluded by runtime invalid-endpoint reports)"),
        std::string::npos);
    EXPECT_EQ(allocator.FreeBytes("segment-a"), 512u);

    // an exclusion that matches no quota changes nothing
    const std::set<std::string> unrelated{"segment-z"};
    result = allocator.Allocate("vs-1", profile, &unrelated);
    ASSERT_TRUE(result);
    ASSERT_EQ(result.view.members.size(), 2u);
    EXPECT_EQ(allocator.FreeBytes("segment-a"), 256u);

    // with a spare segment the excluded one is skipped
    auto config = MakeConfig();
    config.quotas.push_back({"segment-c", 2048, 512});
    PartitionQuotaAllocator spare(config);
    result = spare.Allocate("vs-1", profile, &excluded);
    ASSERT_TRUE(result);
    ASSERT_EQ(result.view.members.size(), 2u);
    for (const auto& member : result.view.members)
        EXPECT_NE(member.segment_id, "segment-a");
    EXPECT_EQ(spare.FreeBytes("segment-a"), 512u);
}

TEST(VSegmentPureAllocatorTest, RestoreValidatesViewsAndSplitsFreeRanges) {
    PartitionQuotaAllocator allocator(MakeConfig());
    const auto profile = MakeProfile();
    std::string detail;

    auto other_profile = profile;
    other_profile.name = "other";
    EXPECT_EQ(allocator.Restore(MakeView("vs-1"), other_profile),
              ErrorCode::VSEGMENT_STATIC_QUOTA_INSUFFICIENT);

    auto corrupted = MakeView("vs-1");
    corrupted.checksum ^= 1;
    EXPECT_EQ(allocator.Restore(corrupted, profile, &detail),
              ErrorCode::CHECKSUM_MISMATCH);

    auto foreign = MakeView("vs-1");
    foreign.partition_id = "partition-2";
    foreign.checksum = ComputeViewChecksum(foreign);
    EXPECT_EQ(allocator.Restore(foreign, profile, &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "view belongs to another partition");

    auto outside = MakeView("vs-1");
    outside.members[0].segment_id = "segment-z";
    outside.checksum = ComputeViewChecksum(outside);
    EXPECT_EQ(allocator.Restore(outside, profile, &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "member is outside Partition quota");

    // a member in the middle of a free range splits it in two
    auto middle = MakeView("vs-middle");
    middle.members[0].base_offset = 128;
    middle.checksum = ComputeViewChecksum(middle);
    ASSERT_EQ(allocator.Restore(middle, profile, &detail), ErrorCode::OK)
        << detail;
    EXPECT_EQ(allocator.FreeBytes("segment-a"), 256u);
    EXPECT_EQ(allocator.FreeBytes("segment-b"), 256u);

    // the same vsegment id cannot be restored twice
    EXPECT_EQ(allocator.Restore(middle, profile, &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "duplicate vsegment in restore state");

    // a member that overlaps an already restored view
    auto overlapping = MakeView("vs-overlap");
    overlapping.checksum = ComputeViewChecksum(overlapping);
    EXPECT_EQ(allocator.Restore(overlapping, profile, &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "member overlaps another restored view");

    // releasing merges the extents back into the quota
    EXPECT_EQ(allocator.Release(middle), ErrorCode::OK);
    EXPECT_EQ(allocator.FreeBytes("segment-a"), 512u);
    EXPECT_EQ(allocator.FreeBytes("segment-b"), 512u);
}

TEST(VSegmentPureAllocatorTest, ReleaseRejectsUnknownOrAlteredViews) {
    PartitionQuotaAllocator allocator(MakeConfig());
    const auto profile = MakeProfile();
    auto first = allocator.Allocate("vs-1", profile);
    ASSERT_TRUE(first);
    auto second = allocator.Allocate("vs-2", profile);
    ASSERT_TRUE(second);
    EXPECT_EQ(allocator.FreeBytes("segment-a"), 0u);

    EXPECT_EQ(allocator.Release(MakeView("vs-unknown")),
              ErrorCode::SEGMENT_NOT_FOUND);
    auto altered = first.view;
    altered.checksum ^= 1;
    EXPECT_EQ(allocator.Release(altered), ErrorCode::INVALID_VERSION);
    EXPECT_EQ(allocator.FreeBytes("segment-a"), 0u);

    EXPECT_EQ(allocator.Release(first.view), ErrorCode::OK);
    EXPECT_EQ(allocator.Release(first.view), ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_EQ(allocator.FreeBytes("segment-a"), 256u);
    EXPECT_EQ(allocator.Release(second.view), ErrorCode::OK);
    EXPECT_EQ(allocator.FreeBytes("segment-a"), 512u);
}

TEST(VSegmentPureAllocatorTest, PerProfileFreeBytesAreIsolated) {
    std::vector<PartitionVSegmentConfig> configs{
        MakeConfig("partition-1", "default"),
        MakeConfig("partition-1", "other")};
    PartitionQuotaAllocator allocator(configs);
    EXPECT_EQ(allocator.FreeBytes("default", "segment-a"), 512u);
    EXPECT_EQ(allocator.FreeBytes("other", "segment-a"), 512u);
    EXPECT_EQ(allocator.FreeBytes("segment-a"), 1024u);
    EXPECT_EQ(allocator.FreeBytes("missing-profile", "segment-a"), 0u);
    EXPECT_EQ(allocator.FreeBytes("default", "segment-z"), 0u);

    auto allocated = allocator.Allocate("vs-1", MakeProfile("default"));
    ASSERT_TRUE(allocated);
    EXPECT_EQ(allocated.view.partition_id, "partition-1");
    EXPECT_EQ(allocator.FreeBytes("default", "segment-a"), 256u);
    EXPECT_EQ(allocator.FreeBytes("other", "segment-a"), 512u);
    EXPECT_EQ(allocator.FreeBytes("segment-a"), 768u);
}

// ---------------------------------------------------------------------------
// vsegment_runtime.cpp: LogicalRangeAllocator
// ---------------------------------------------------------------------------

TEST(VSegmentPureLogicalAllocatorTest,
     ReserveRejectsInvalidInputAndInsufficientSpace) {
    LogicalRangeAllocator allocator(1024);
    EXPECT_EQ(allocator.Reserve("", 8).error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(allocator.Reserve("op", 0).error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(allocator.ReservationCount(), 0u);
    EXPECT_EQ(allocator.FreeBytes(), 1024u);

    EXPECT_EQ(allocator.Reserve("too-big", 2048).error,
              ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(allocator.ReservationCount(), 0u);

    auto whole = allocator.Reserve("whole", 1024);
    ASSERT_TRUE(whole);
    EXPECT_EQ(whole.range.offset, 0u);
    EXPECT_EQ(whole.range.length, 1024u);
    EXPECT_EQ(allocator.FreeBytes(), 0u);
    EXPECT_EQ(allocator.ReservedBytes(), 1024u);
    EXPECT_EQ(allocator.Reserve("one-more", 1).error,
              ErrorCode::NO_AVAILABLE_HANDLE);
}

TEST(VSegmentPureLogicalAllocatorTest, ZeroCapacityAllocatorHasNoFreeRange) {
    LogicalRangeAllocator allocator(0);
    EXPECT_EQ(allocator.FreeBytes(), 0u);
    EXPECT_TRUE(allocator.Empty());
    EXPECT_EQ(allocator.Reserve("op", 1).error,
              ErrorCode::NO_AVAILABLE_HANDLE);
}

TEST(VSegmentPureLogicalAllocatorTest,
     CommitRejectsInvalidAndDuplicateAllocations) {
    LogicalRangeAllocator allocator(1024);
    EXPECT_EQ(allocator.Commit("op", "", nullptr), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(allocator.Commit("never-reserved", "object-1", nullptr),
              ErrorCode::INVALID_WRITE);

    ASSERT_TRUE(allocator.Reserve("op-1", 64));
    LogicalRange committed;
    ASSERT_EQ(allocator.Commit("op-1", "object-1", &committed), ErrorCode::OK);
    EXPECT_EQ(committed.offset, 0u);
    EXPECT_EQ(committed.length, 64u);
    EXPECT_EQ(allocator.CommittedCount(), 1u);
    EXPECT_EQ(allocator.ReservationCount(), 0u);

    // idempotent retry for the same pair, rejection for another allocation
    LogicalRange retried;
    EXPECT_EQ(allocator.Commit("op-1", "object-1", &retried), ErrorCode::OK);
    EXPECT_EQ(retried, committed);
    EXPECT_EQ(allocator.Commit("op-1", "object-2", nullptr),
              ErrorCode::INVALID_WRITE);

    // a second operation cannot take an allocation id that is already committed
    ASSERT_TRUE(allocator.Reserve("op-2", 64));
    EXPECT_EQ(allocator.Commit("op-2", "object-1", nullptr),
              ErrorCode::OBJECT_ALREADY_EXISTS);
    EXPECT_EQ(allocator.ReservationCount(), 1u);
    EXPECT_EQ(allocator.CommittedCount(), 1u);

    // a completed operation reserves its own range again only for the same
    // length
    auto again = allocator.Reserve("op-1", 64);
    ASSERT_TRUE(again);
    EXPECT_EQ(again.range, committed);
    EXPECT_EQ(allocator.Reserve("op-1", 32).error, ErrorCode::INVALID_WRITE);
    EXPECT_EQ(allocator.ReservationCount(), 1u);
}

TEST(VSegmentPureLogicalAllocatorTest, AbortAndCancelRejectUnknownOperations) {
    LogicalRangeAllocator allocator(1024);
    EXPECT_EQ(allocator.Abort("missing"), ErrorCode::INVALID_WRITE);
    EXPECT_EQ(allocator.CancelReservation("missing"), ErrorCode::INVALID_WRITE);

    ASSERT_TRUE(allocator.Reserve("op-1", 64));
    ASSERT_EQ(allocator.Abort("op-1"), ErrorCode::OK);
    EXPECT_EQ(allocator.Abort("op-1"), ErrorCode::OK);
    EXPECT_EQ(allocator.FreeBytes(), 1024u);
    EXPECT_EQ(allocator.ReservationCount(), 0u);

    // an aborted operation can never be reserved again
    EXPECT_EQ(allocator.Reserve("op-1", 64).error, ErrorCode::INVALID_WRITE);

    // a committed operation cannot be aborted
    ASSERT_TRUE(allocator.Reserve("op-2", 64));
    ASSERT_EQ(allocator.Commit("op-2", "object-2", nullptr), ErrorCode::OK);
    EXPECT_EQ(allocator.Abort("op-2"), ErrorCode::INVALID_WRITE);
    EXPECT_EQ(allocator.CommittedCount(), 1u);
}

TEST(VSegmentPureLogicalAllocatorTest,
     FindOperationRangePrefersLiveReservations) {
    LogicalRangeAllocator allocator(1024);
    EXPECT_FALSE(allocator.FindOperationRange("missing").has_value());

    ASSERT_TRUE(allocator.Reserve("pending", 64));
    auto pending = allocator.FindOperationRange("pending");
    ASSERT_TRUE(pending.has_value());
    EXPECT_EQ(*pending, (LogicalRange{0, 64}));

    ASSERT_EQ(allocator.Commit("pending", "object-1", nullptr), ErrorCode::OK);
    auto committed = allocator.FindOperationRange("pending");
    ASSERT_TRUE(committed.has_value());
    EXPECT_EQ(*committed, (LogicalRange{0, 64}));

    ASSERT_TRUE(allocator.Reserve("aborted", 32));
    ASSERT_EQ(allocator.Abort("aborted"), ErrorCode::OK);
    EXPECT_FALSE(allocator.FindOperationRange("aborted").has_value());

    EXPECT_EQ(allocator.Release("object-1", {0, 64}), ErrorCode::OK);
    EXPECT_FALSE(allocator.FindOperationRange("pending").has_value());
}

TEST(VSegmentPureLogicalAllocatorTest,
     RekeyAllocationRenamesCommittedIdentity) {
    LogicalRangeAllocator allocator(1024);
    EXPECT_EQ(allocator.RekeyAllocation("", "object-2"),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(allocator.RekeyAllocation("object-1", ""),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(allocator.RekeyAllocation("object-1", "object-1"),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(allocator.RekeyAllocation("object-1", "object-2"),
              ErrorCode::OBJECT_NOT_FOUND);

    ASSERT_TRUE(allocator.Reserve("op-1", 64));
    LogicalRange range;
    ASSERT_EQ(allocator.Commit("op-1", "object-1", &range), ErrorCode::OK);
    ASSERT_TRUE(allocator.Reserve("op-2", 64));
    ASSERT_EQ(allocator.Commit("op-2", "object-2", nullptr), ErrorCode::OK);
    EXPECT_EQ(allocator.RekeyAllocation("object-1", "object-2"),
              ErrorCode::OBJECT_ALREADY_EXISTS);

    ASSERT_EQ(allocator.RekeyAllocation("object-1", "object-3"), ErrorCode::OK);
    EXPECT_EQ(allocator.CommittedCount(), 2u);
    EXPECT_EQ(allocator.FreeBytes(), 896u);
    EXPECT_EQ(allocator.Release("object-1", range),
              ErrorCode::OBJECT_NOT_FOUND);
    // the completion record follows the rename
    EXPECT_EQ(allocator.Commit("op-1", "object-1", nullptr),
              ErrorCode::INVALID_WRITE);
    EXPECT_EQ(allocator.Commit("op-1", "object-3", nullptr), ErrorCode::OK);
    EXPECT_EQ(allocator.Release("object-3", range), ErrorCode::OK);
    EXPECT_EQ(allocator.FreeBytes(), 960u);
}

TEST(VSegmentPureLogicalAllocatorTest,
     AccessorsAndForgetCompletedTrackLifecycle) {
    LogicalRangeAllocator allocator(1024);
    EXPECT_TRUE(allocator.Empty());
    EXPECT_EQ(allocator.ReservedBytes(), 0u);
    EXPECT_EQ(allocator.CommittedCount(), 0u);
    EXPECT_EQ(allocator.ForgetCompleted("missing"), ErrorCode::OBJECT_NOT_FOUND);

    ASSERT_TRUE(allocator.Reserve("op-1", 64));
    ASSERT_TRUE(allocator.Reserve("op-2", 32));
    EXPECT_EQ(allocator.ReservedBytes(), 96u);
    EXPECT_EQ(allocator.ReservationCount(), 2u);
    EXPECT_FALSE(allocator.Empty());

    ASSERT_EQ(allocator.Commit("op-1", "object-1", nullptr), ErrorCode::OK);
    EXPECT_EQ(allocator.CommittedCount(), 1u);
    EXPECT_EQ(allocator.ReservedBytes(), 32u);
    EXPECT_FALSE(allocator.Empty());
    // a committed operation is still referenced by its allocation
    EXPECT_EQ(allocator.ForgetCompleted("op-1"),
              ErrorCode::OBJECT_REPLICA_BUSY);

    ASSERT_EQ(allocator.Abort("op-2"), ErrorCode::OK);
    EXPECT_EQ(allocator.ForgetCompleted("op-2"), ErrorCode::OK);
    EXPECT_EQ(allocator.ForgetCompleted("op-2"), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_FALSE(allocator.Empty());  // the committed allocation remains

    ASSERT_EQ(allocator.Release("object-1", {0, 64}), ErrorCode::OK);
    EXPECT_TRUE(allocator.Empty());
    // a released operation may be forgotten
    EXPECT_EQ(allocator.ForgetCompleted("op-1"), ErrorCode::OK);
    EXPECT_EQ(allocator.FreeBytes(), 1024u);
}

TEST(VSegmentPureLogicalAllocatorTest, RestoreRejectsInconsistentSnapshots) {
    LogicalRangeAllocator allocator(1024);
    ASSERT_TRUE(allocator.Reserve("keep", 64));

    LogicalAllocationSnapshot snapshot;
    snapshot.logical_capacity = 512;
    std::string detail;
    EXPECT_EQ(allocator.Restore(snapshot, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "logical capacity changed during restore");

    snapshot.logical_capacity = 1024;
    snapshot.free_ranges = {{512, 512}};
    snapshot.reservations = {{"", {0, 64}}};
    EXPECT_EQ(allocator.Restore(snapshot, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "duplicate or empty reservation identity");

    snapshot.reservations = {{"op-1", {0, 64}}, {"op-1", {64, 64}}};
    EXPECT_EQ(allocator.Restore(snapshot, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "duplicate or empty reservation identity");

    snapshot.reservations.clear();
    snapshot.completed_operations = {
        MakeCompleted("op-1", "", OperationOutcome::ABORTED, {0, 64}),
        MakeCompleted("op-1", "", OperationOutcome::RELEASED, {64, 64})};
    EXPECT_EQ(allocator.Restore(snapshot, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "duplicate completed operation identity");

    snapshot.completed_operations = {
        MakeCompleted("op-1", "", OperationOutcome::COMMITTED, {0, 64})};
    EXPECT_EQ(allocator.Restore(snapshot, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "invalid committed allocation identity");

    snapshot.completed_operations = {
        MakeCompleted("op-1", "object-1", OperationOutcome::COMMITTED,
                      {0, 64}),
        MakeCompleted("op-2", "object-1", OperationOutcome::COMMITTED,
                      {64, 64})};
    EXPECT_EQ(allocator.Restore(snapshot, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "invalid committed allocation identity");

    snapshot.completed_operations.clear();
    snapshot.free_ranges = {{0, 0}};
    EXPECT_EQ(allocator.Restore(snapshot, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "invalid or overlapping logical ranges");

    snapshot.free_ranges = {{std::numeric_limits<uint64_t>::max(), 64}};
    EXPECT_EQ(allocator.Restore(snapshot, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "invalid or overlapping logical ranges");

    snapshot.free_ranges = {{1024, 64}};
    EXPECT_EQ(allocator.Restore(snapshot, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "invalid or overlapping logical ranges");

    snapshot.free_ranges = {{512, 512}};
    snapshot.reservations = {{"op-1", {256, 512}}};
    EXPECT_EQ(allocator.Restore(snapshot, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "invalid or overlapping logical ranges");

    snapshot.reservations.clear();
    snapshot.free_ranges = {{0, 512}, {256, 512}};
    EXPECT_EQ(allocator.Restore(snapshot, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "invalid or overlapping logical ranges");

    snapshot.free_ranges = {{0, 512}};
    snapshot.completed_operations = {MakeCompleted(
        "op-1", "object-1", OperationOutcome::COMMITTED, {256, 64})};
    EXPECT_EQ(allocator.Restore(snapshot, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "invalid or overlapping logical ranges");

    // none of the rejected snapshots touched the live allocator
    EXPECT_EQ(allocator.FreeBytes(), 960u);
    EXPECT_EQ(allocator.ReservationCount(), 1u);
    EXPECT_TRUE(allocator.FindOperationRange("keep").has_value());

    // a consistent snapshot replaces the state
    snapshot.free_ranges = {{512, 512}};
    snapshot.reservations = {{"op-1", {0, 256}}};
    snapshot.completed_operations = {MakeCompleted(
        "op-2", "object-2", OperationOutcome::COMMITTED, {256, 256})};
    ASSERT_EQ(allocator.Restore(snapshot, &detail), ErrorCode::OK) << detail;
    EXPECT_EQ(allocator.FreeBytes(), 512u);
    EXPECT_EQ(allocator.ReservedBytes(), 256u);
    EXPECT_EQ(allocator.ReservationCount(), 1u);
    EXPECT_EQ(allocator.CommittedCount(), 1u);
    EXPECT_FALSE(allocator.FindOperationRange("keep").has_value());
    auto reserved = allocator.FindOperationRange("op-1");
    ASSERT_TRUE(reserved.has_value());
    EXPECT_EQ(*reserved, (LogicalRange{0, 256}));
}

TEST(VSegmentPureLogicalAllocatorTest,
     SnapshotOrdersCompletedOperationsByRevisionThenId) {
    LogicalRangeAllocator allocator(1024);
    LogicalAllocationSnapshot snapshot;
    snapshot.logical_capacity = 1024;
    snapshot.free_ranges = {{768, 256}};
    // two legacy records without a completion revision, then one with a
    // revision: the tie must be broken by operation id
    snapshot.completed_operations = {
        MakeCompleted("op-b", "", OperationOutcome::ABORTED, {0, 64}),
        MakeCompleted("op-a", "", OperationOutcome::ABORTED, {64, 64}),
        MakeCompleted("op-c", "object-c", OperationOutcome::COMMITTED,
                      {128, 64})};
    snapshot.completed_operations[2].completion_revision = 5;
    std::string detail;
    ASSERT_EQ(allocator.Restore(snapshot, &detail), ErrorCode::OK) << detail;

    const auto exported = allocator.Snapshot();
    ASSERT_EQ(exported.completed_operations.size(), 3u);
    EXPECT_EQ(exported.completed_operations[0].operation_id, "op-a");
    EXPECT_EQ(exported.completed_operations[1].operation_id, "op-b");
    EXPECT_EQ(exported.completed_operations[2].operation_id, "op-c");
    EXPECT_EQ(exported.completed_operations[2].completion_revision.value_or(0),
              5u);

    // a new completion continues after the restored revision
    ASSERT_TRUE(allocator.Reserve("op-d", 64));
    ASSERT_EQ(allocator.Commit("op-d", "object-d", nullptr), ErrorCode::OK);
    const auto after = allocator.Snapshot();
    ASSERT_EQ(after.completed_operations.size(), 4u);
    EXPECT_EQ(after.completed_operations.back().operation_id, "op-d");
    EXPECT_EQ(after.completed_operations.back().completion_revision.value_or(0),
              6u);
}

// ---------------------------------------------------------------------------
// vsegment_runtime.cpp: ResolveTransfer and CreationCoordinator
// ---------------------------------------------------------------------------

TEST(VSegmentPureResolveTest, RejectsInvalidRangesAndClientSlices) {
    const auto view = MakeView();

    EXPECT_EQ(ResolveTransfer(view, 0, 0, {}).error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(ResolveTransfer(view, std::numeric_limits<uint64_t>::max(), 8,
                              {{0, 8}})
                  .error,
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(ResolveTransfer(view, 512, 8, {{0, 8}}).error,
              ErrorCode::INVALID_PARAMS);
    // an empty slice list cannot cover a non-empty request
    EXPECT_EQ(ResolveTransfer(view, 0, 8, {}).error, ErrorCode::INVALID_PARAMS);

    EXPECT_EQ(ResolveTransfer(view, 0, 8, {{1000, 0}}).error,
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(ResolveTransfer(view, 0, 8,
                              {{std::numeric_limits<uint64_t>::max(), 8}})
                  .error,
              ErrorCode::INVALID_PARAMS);
    // a buffer length that overflows uint64
    const uint64_t huge = std::numeric_limits<uint64_t>::max() / 2 + 1;
    EXPECT_EQ(ResolveTransfer(view, 0, 8, {{0, huge}, {0, huge}}).error,
              ErrorCode::INVALID_PARAMS);
    // a slice total that does not match the request
    EXPECT_EQ(ResolveTransfer(view, 0, 8, {{1000, 16}}).error,
              ErrorCode::INVALID_PARAMS);

    // an invalid view is reported before the range checks
    auto empty_members = view;
    empty_members.members.clear();
    EXPECT_EQ(ResolveTransfer(empty_members, 0, 8, {{1000, 8}}).error,
              ErrorCode::INVALID_PARAMS);

    // prevalidated callers still cannot divide by zero
    auto zero_stripe = view;
    zero_stripe.stripe_size = 0;
    EXPECT_EQ(ResolveTransfer(zero_stripe, 0, 8, {{1000, 8}}, true).error,
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(ResolveTransfer(empty_members, 0, 8, {{1000, 8}}, true).error,
              ErrorCode::INVALID_PARAMS);

    // and a prevalidated valid view resolves normally
    auto resolved = ResolveTransfer(view, 0, 8, {{1000, 8}}, true);
    ASSERT_TRUE(resolved);
    ASSERT_EQ(resolved.requests.size(), 1u);
    EXPECT_EQ(resolved.requests[0].segment_id, "segment-a");
    EXPECT_EQ(resolved.requests[0].physical_offset, 0u);
    EXPECT_EQ(resolved.requests[0].client_address, 1000u);
}

TEST(VSegmentPureResolveTest,
     PrevalidatedViewDetectsPhysicalOverflowAndExtentOverrun) {
    VSegmentView overflow_view;
    overflow_view.vsegment_id = "vs-overflow";
    overflow_view.partition_id = "partition-1";
    overflow_view.stripe_size = 64;
    overflow_view.logical_capacity = 512;
    overflow_view.members = {
        {"segment-a", std::numeric_limits<uint64_t>::max() - 100, 256},
        {"segment-b", 0, 256}};
    // logical 256 is the third round of member 0
    auto overflow =
        ResolveTransfer(overflow_view, 256, 8, {{1000, 8}}, true);
    EXPECT_EQ(overflow.error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(overflow.detail, "physical offset overflows");
    EXPECT_TRUE(overflow.requests.empty());

    VSegmentView short_view;
    short_view.vsegment_id = "vs-short";
    short_view.partition_id = "partition-1";
    short_view.stripe_size = 64;
    short_view.logical_capacity = 512;
    short_view.members = {{"segment-a", 0, 64}, {"segment-b", 1024, 64}};
    // logical 128 is the second round of member 0, which owns one stripe only
    auto overrun = ResolveTransfer(short_view, 128, 8, {{1000, 8}}, true);
    EXPECT_EQ(overrun.error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(overrun.detail, "mapping exceeds member extent");
    EXPECT_TRUE(overrun.requests.empty());
}

TEST(VSegmentPureCoordinatorTest, RejectsEmptyKeyAndMissingFactory) {
    CreationCoordinator coordinator;
    auto no_key = coordinator.GetOrCreate(
        "", [] { return VSegmentAllocationResult{}; });
    EXPECT_EQ(no_key.error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(no_key.detail, "creation_key and factory are required");

    auto no_factory =
        coordinator.GetOrCreate("key", CreationCoordinator::Factory{});
    EXPECT_EQ(no_factory.error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(no_factory.detail, "creation_key and factory are required");
}

TEST(VSegmentPureCoordinatorTest, ConvertsFactoryExceptionsIntoInternalError) {
    CreationCoordinator coordinator;
    auto thrown = coordinator.GetOrCreate("throws", []() -> VSegmentAllocationResult {
        throw std::runtime_error("boom");
    });
    EXPECT_EQ(thrown.error, ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(thrown.detail, "boom");

    auto unknown = coordinator.GetOrCreate("unknown", []() -> VSegmentAllocationResult {
        throw 42;
    });
    EXPECT_EQ(unknown.error, ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(unknown.detail,
              "vsegment creation failed with an unknown exception");
}

TEST(VSegmentPureCoordinatorTest,
     CompletedCreationsAreNotCachedAndForgetIsSafe) {
    CreationCoordinator coordinator;
    int calls = 0;
    auto factory = [&calls] {
        ++calls;
        VSegmentAllocationResult result;
        result.view.vsegment_id = "vs-" + std::to_string(calls);
        return result;
    };
    auto first = coordinator.GetOrCreate("key", factory);
    auto second = coordinator.GetOrCreate("key", factory);
    EXPECT_EQ(calls, 2);
    EXPECT_EQ(first.view.vsegment_id, "vs-1");
    EXPECT_EQ(second.view.vsegment_id, "vs-2");

    coordinator.Forget("key");
    coordinator.Forget("missing");

    // forgetting from inside the factory must not drop the in-flight entry
    auto third = coordinator.GetOrCreate("key", [&coordinator, &calls] {
        ++calls;
        coordinator.Forget("key");
        VSegmentAllocationResult result;
        result.view.vsegment_id = "vs-3";
        return result;
    });
    EXPECT_EQ(third.view.vsegment_id, "vs-3");
    EXPECT_EQ(calls, 3);
}

// ---------------------------------------------------------------------------
// vsegment_transfer.cpp: VSegmentTransferPlanner
// ---------------------------------------------------------------------------

TEST(VSegmentPurePlannerTest, RejectsInvalidDescriptorInput) {
    VSegmentTransferPlanner planner;
    std::vector<VSegmentLayoutEntry> layouts{MakeLayoutEntry(MakeView())};

    EXPECT_EQ(planner.Plan({"", "vs-1", 0, 8}, {{1000, 8}}, &layouts).error,
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(
        planner.Plan({"partition-1", "", 0, 8}, {{1000, 8}}, &layouts).error,
        ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(
        planner.Plan({"partition-1", "vs-1", 0, 0}, {{1000, 0}}, &layouts)
            .error,
        ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(planner.Plan({"partition-1", "vs-1", 0, 8}, {{1000, 8}},
                             &layouts));
}

TEST(VSegmentPurePlannerTest,
     RejectsUnsupportedMappingAndInvalidResolvedRange) {
    VSegmentTransferPlanner planner;
    const auto view = MakeView();

    auto unsupported = MakeLayoutEntry(view);
    unsupported.mapping_algorithm = 1;
    std::vector<VSegmentLayoutEntry> unsupported_layouts{unsupported};
    auto plan = planner.Plan({"partition-1", "vs-1", 0, 8}, {{1000, 8}},
                             &unsupported_layouts);
    EXPECT_EQ(plan.error, ErrorCode::CHECKSUM_MISMATCH);
    EXPECT_NE(plan.detail.find("inline layout view is invalid"),
              std::string::npos);
    EXPECT_TRUE(plan.requests.empty());

    std::vector<VSegmentLayoutEntry> layouts{MakeLayoutEntry(view)};
    // the resolved range must fit the view
    plan = planner.Plan({"partition-1", "vs-1", 508, 8}, {{1000, 8}}, &layouts);
    EXPECT_EQ(plan.error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(plan.detail, "invalid view or logical range");
    EXPECT_TRUE(plan.requests.empty());

    // the client slices must cover the descriptor length
    plan = planner.Plan({"partition-1", "vs-1", 0, 8}, {{1000, 16}}, &layouts);
    EXPECT_EQ(plan.error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(plan.detail, "Client Slice length does not match request");
    EXPECT_TRUE(plan.requests.empty());
}

TEST(VSegmentPurePlannerTest,
     SplitsAcrossSlicesAndAppliesPerMemberBaseAddresses) {
    VSegmentTransferPlanner planner;
    const auto view = MakeView();
    std::vector<VSegmentLayoutEntry> layouts{
        MakeLayoutEntry(view, 0x100000, 0x100000)};
    VSegmentDescriptor replica{"partition-1", "vs-1", 0, 128};
    auto plan = planner.Plan(replica, {{1000, 48}, {2000, 80}}, &layouts);
    ASSERT_TRUE(plan) << plan.detail;
    ASSERT_EQ(plan.requests.size(), 3u);

    // first slice, first member
    EXPECT_EQ(plan.requests[0].endpoint, "inline://segment-a");
    EXPECT_EQ(plan.requests[0].transfer.sequence, 0u);
    EXPECT_EQ(plan.requests[0].transfer.client_buffer_offset, 0u);
    EXPECT_EQ(plan.requests[0].transfer.client_address, 1000u);
    EXPECT_EQ(plan.requests[0].transfer.segment_id, "segment-a");
    EXPECT_EQ(plan.requests[0].transfer.physical_offset, 0x100000u);
    EXPECT_EQ(plan.requests[0].transfer.length, 48u);

    // second slice, same member: the endpoint must survive the first request
    EXPECT_EQ(plan.requests[1].endpoint, "inline://segment-a");
    EXPECT_EQ(plan.requests[1].transfer.sequence, 1u);
    EXPECT_EQ(plan.requests[1].transfer.client_buffer_offset, 48u);
    EXPECT_EQ(plan.requests[1].transfer.client_address, 2000u);
    EXPECT_EQ(plan.requests[1].transfer.physical_offset, 0x100000u + 48u);
    EXPECT_EQ(plan.requests[1].transfer.length, 16u);

    // second member with its own base address
    EXPECT_EQ(plan.requests[2].endpoint, "inline://segment-b");
    EXPECT_EQ(plan.requests[2].transfer.sequence, 2u);
    EXPECT_EQ(plan.requests[2].transfer.client_buffer_offset, 64u);
    EXPECT_EQ(plan.requests[2].transfer.client_address, 2016u);
    EXPECT_EQ(plan.requests[2].transfer.segment_id, "segment-b");
    EXPECT_EQ(plan.requests[2].transfer.physical_offset, 0x200000u + 1024u);
    EXPECT_EQ(plan.requests[2].transfer.length, 64u);
}

// ---------------------------------------------------------------------------
// vsegment_metrics.cpp
// ---------------------------------------------------------------------------

TEST(VSegmentPureMetricsTest, GaugesAreReadableThroughGettersAndSerialization) {
    auto& metrics = VSegmentMetrics::Instance();
    VSegmentGaugeValues values;
    values.quota_bytes = 4096;
    values.total_capacity_bytes = 2048;
    values.allocated_bytes = 512;
    values.reserved_bytes = 128;
    values.available_bytes = 1536;
    values.formed_capacity_bytes = 1024;
    values.formed_free_bytes = 512;
    values.reservations = 2;
    values.committed_allocations = 3;
    values.pending_creations = 4;
    metrics.SetGauges(values);

    EXPECT_EQ(metrics.quota_bytes(), 4096u);
    EXPECT_EQ(metrics.total_capacity_bytes(), 2048u);
    EXPECT_EQ(metrics.allocated_bytes(), 512u);
    EXPECT_EQ(metrics.reserved_bytes(), 128u);
    EXPECT_EQ(metrics.available_bytes(), 1536u);
    EXPECT_EQ(metrics.formed_capacity_bytes(), 1024u);
    EXPECT_EQ(metrics.formed_free_bytes(), 512u);
    EXPECT_DOUBLE_EQ(metrics.used_ratio(), 512.0 / 2048.0);
    EXPECT_EQ(MetricSample("mooncake_vsegment_reservations"), 2u);
    EXPECT_EQ(MetricSample("mooncake_vsegment_committed_allocations"), 3u);
    EXPECT_EQ(MetricSample("mooncake_vsegment_pending_creations"), 4u);

    // the gauges are process-global: leave no values behind
    metrics.SetGauges(VSegmentGaugeValues{});
    EXPECT_EQ(metrics.quota_bytes(), 0u);
    EXPECT_EQ(metrics.total_capacity_bytes(), 0u);
    EXPECT_DOUBLE_EQ(metrics.used_ratio(), 0.0);
}

TEST(VSegmentPureMetricsTest, EveryCounterIncrementsItsExportedSample) {
    auto& metrics = VSegmentMetrics::Instance();
    struct Counter {
        const char* name;
        void (VSegmentMetrics::*increment)();
    };
    const Counter counters[] = {
        {"mooncake_vsegment_create_success_total",
         &VSegmentMetrics::IncCreateSuccess},
        {"mooncake_vsegment_create_failure_total",
         &VSegmentMetrics::IncCreateFailure},
        {"mooncake_vsegment_release_success_total",
         &VSegmentMetrics::IncReleaseSuccess},
        {"mooncake_vsegment_release_failure_total",
         &VSegmentMetrics::IncReleaseFailure},
        {"mooncake_vsegment_persistence_failure_total",
         &VSegmentMetrics::IncPersistenceFailure},
        {"mooncake_vsegment_recovery_failure_total",
         &VSegmentMetrics::IncRecoveryFailure},
        {"mooncake_vsegment_stale_route_total",
         &VSegmentMetrics::IncStaleRoute},
    };
    for (const auto& counter : counters) {
        const auto before = MetricSample(counter.name);
        ASSERT_NE(before, std::numeric_limits<uint64_t>::max()) << counter.name;
        (metrics.*counter.increment)();
        EXPECT_EQ(MetricSample(counter.name), before + 1) << counter.name;
    }
}

// ---------------------------------------------------------------------------
// vsegment_ha.cpp: replay and state-entry application
// ---------------------------------------------------------------------------

TEST(VSegmentPureHaTest, ReplayRejectsInvalidArguments) {
    const auto base = MakeBaseSnapshot();
    PartitionVSegmentSnapshot recovered;
    EXPECT_EQ(ReplayVSegmentState(base, {}, nullptr), ErrorCode::INVALID_PARAMS);

    auto no_partition = base;
    no_partition.partition_id.clear();
    EXPECT_EQ(ReplayVSegmentState(no_partition, {}, &recovered),
              ErrorCode::INVALID_PARAMS);

    // an empty entry list keeps the base state
    ASSERT_EQ(ReplayVSegmentState(base, {}, &recovered), ErrorCode::OK);
    EXPECT_EQ(recovered.partition_id, "partition-1");
    EXPECT_EQ(recovered.metadata_revision, 10u);
    EXPECT_EQ(recovered.route_epoch, 4u);
}

TEST(VSegmentPureHaTest, ReplaySkipsForeignEntriesAndStaleRevisions) {
    const auto base = MakeBaseSnapshot();

    OpLogEntry remove;
    remove.op_type = OpType::REMOVE;
    remove.payload = "{}";
    remove.checksum = ComputeOpLogChecksum(remove.payload);
    OpLogEntry reserve;
    reserve.op_type = OpType::VSEGMENT_RESERVE;
    reserve.payload = "{}";
    reserve.checksum = ComputeOpLogChecksum(reserve.payload);

    // a full state at the current revision and one below it are both skipped
    auto same_revision = MakeRecord("partition-1", 4, 10, "logical_reserve",
                                    true);
    same_revision.state = base;
    same_revision.state.vsegments.push_back(
        MakeState("default", Lifecycle::ACTIVE, "vs-skipped"));
    auto older_revision = MakeRecord("partition-1", 4, 9, "logical_reserve",
                                     true);
    older_revision.state = base;
    older_revision.state.metadata_revision = 9;

    auto delta = MakeRecord("partition-1", 4, 11, "logical_reserve", false);
    delta.delta.upserted_vsegments.push_back(
        MakeState("default", Lifecycle::ACTIVE, "vs-new"));
    delta.delta.upserted_operations["op-new"] = "vs-new";

    PartitionVSegmentSnapshot recovered;
    std::string detail;
    ASSERT_EQ(ReplayVSegmentState(base,
                                  {remove, reserve,
                                   MakeStateEntry(same_revision),
                                   MakeStateEntry(older_revision),
                                   MakeStateEntry(delta)},
                                  &recovered, &detail),
              ErrorCode::OK)
        << detail;
    EXPECT_EQ(recovered.metadata_revision, 11u);
    EXPECT_EQ(recovered.route_epoch, 4u);
    ASSERT_EQ(recovered.vsegments.size(), 1u);
    EXPECT_EQ(recovered.vsegments[0].view.vsegment_id, "vs-new");
    EXPECT_EQ(recovered.operation_vsegments.at("op-new"), "vs-new");
}

TEST(VSegmentPureHaTest, ReplayRejectsChecksumMismatchAndMalformedPayload) {
    const auto base = MakeBaseSnapshot();
    PartitionVSegmentSnapshot recovered;
    std::string detail;

    auto record = MakeRecord("partition-1", 4, 11, "logical_reserve", false);
    auto entry = MakeStateEntry(record);
    entry.checksum ^= 1;
    EXPECT_EQ(ReplayVSegmentState(base, {entry}, &recovered, &detail),
              ErrorCode::CHECKSUM_MISMATCH);
    EXPECT_EQ(detail, "vsegment OpLog checksum mismatch");

    OpLogEntry malformed;
    malformed.op_type = OpType::VSEGMENT_STATE;
    malformed.payload = "{invalid json";
    malformed.checksum = ComputeOpLogChecksum(malformed.payload);
    EXPECT_EQ(ReplayVSegmentState(base, {malformed}, &recovered),
              ErrorCode::INVALID_PARAMS);
}

TEST(VSegmentPureHaTest, ReplayRejectsPartitionMismatch) {
    const auto base = MakeBaseSnapshot();
    PartitionVSegmentSnapshot recovered;
    std::string detail;

    auto other_partition = MakeRecord("partition-2", 4, 11, "logical_reserve",
                                      true);
    other_partition.state.partition_id = "partition-2";
    other_partition.state.route_epoch = 4;
    other_partition.state.metadata_revision = 11;
    EXPECT_EQ(ReplayVSegmentState(base, {MakeStateEntry(other_partition)},
                                  &recovered, &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "vsegment OpLog Partition mismatch");

    auto mismatched_state = MakeRecord("partition-1", 4, 11, "logical_reserve",
                                       true);
    mismatched_state.state.partition_id = "partition-2";
    mismatched_state.state.route_epoch = 4;
    mismatched_state.state.metadata_revision = 11;
    EXPECT_EQ(ReplayVSegmentState(base, {MakeStateEntry(mismatched_state)},
                                  &recovered, &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "vsegment OpLog Partition mismatch");

    // a delta record carries no state and is therefore accepted
    auto delta = MakeRecord("partition-1", 4, 11, "logical_reserve", false);
    ASSERT_EQ(ReplayVSegmentState(base, {MakeStateEntry(delta)}, &recovered),
              ErrorCode::OK);
    EXPECT_EQ(recovered.metadata_revision, 11u);
}

TEST(VSegmentPureHaTest, ReplayEnforcesEpochAndRevisionConsistency) {
    const auto base = MakeBaseSnapshot();
    PartitionVSegmentSnapshot recovered;

    // a full state whose epoch differs from the record
    auto epoch_mismatch = MakeRecord("partition-1", 5, 11, "logical_reserve",
                                     true);
    epoch_mismatch.state.partition_id = "partition-1";
    epoch_mismatch.state.route_epoch = 6;
    epoch_mismatch.state.metadata_revision = 11;
    EXPECT_EQ(ReplayVSegmentState(base, {MakeStateEntry(epoch_mismatch)},
                                  &recovered),
              ErrorCode::STALE_ROUTE);

    // a full state whose revision differs from the record
    auto revision_mismatch = MakeRecord("partition-1", 4, 11, "logical_reserve",
                                        true);
    revision_mismatch.state.partition_id = "partition-1";
    revision_mismatch.state.route_epoch = 4;
    revision_mismatch.state.metadata_revision = 12;
    EXPECT_EQ(ReplayVSegmentState(base, {MakeStateEntry(revision_mismatch)},
                                  &recovered),
              ErrorCode::INVALID_VERSION);

    // an initial checkpoint from an empty base accepts any revision
    PartitionVSegmentSnapshot empty_base;
    empty_base.partition_id = "partition-1";
    auto checkpoint = MakeRecord("partition-1", 7, 42, "vsegment_create", true);
    checkpoint.state.partition_id = "partition-1";
    checkpoint.state.route_epoch = 7;
    checkpoint.state.metadata_revision = 42;
    ASSERT_EQ(ReplayVSegmentState(empty_base, {MakeStateEntry(checkpoint)},
                                  &recovered),
              ErrorCode::OK);
    EXPECT_EQ(recovered.metadata_revision, 42u);
    EXPECT_EQ(recovered.route_epoch, 7u);

    // ... but still rejects an inconsistent inner revision
    checkpoint.state.metadata_revision = 41;
    EXPECT_EQ(ReplayVSegmentState(empty_base, {MakeStateEntry(checkpoint)},
                                  &recovered),
              ErrorCode::INVALID_VERSION);

    // a delta on an empty base must start at revision 1
    auto delta_from_empty = MakeRecord("partition-1", 7, 2, "logical_reserve",
                                       false);
    EXPECT_EQ(ReplayVSegmentState(empty_base,
                                  {MakeStateEntry(delta_from_empty)},
                                  &recovered),
              ErrorCode::OPLOG_ENTRY_NOT_FOUND);
}

TEST(VSegmentPureHaTest, ReplayAppliesDeltaReplacementsAndRemovals) {
    auto base = MakeBaseSnapshot();
    base.vsegments.push_back(MakeState("default", Lifecycle::ACTIVE, "vs-1"));
    base.vsegments.push_back(MakeState("default", Lifecycle::ACTIVE, "vs-2"));
    base.operation_vsegments["op-1"] = "vs-1";
    base.operation_vsegments["op-2"] = "vs-2";

    auto delta = MakeRecord("partition-1", 4, 11, "logical_reserve", false);
    delta.delta.removed_vsegment_ids.push_back("vs-2");
    delta.delta.upserted_vsegments.push_back(
        MakeState("default", Lifecycle::DRAINING, "vs-1"));
    delta.delta.upserted_vsegments.push_back(
        MakeState("default", Lifecycle::ACTIVE, "vs-3"));
    delta.delta.removed_operation_ids.push_back("op-1");
    delta.delta.upserted_operations["op-2"] = "vs-3";
    delta.delta.upserted_operations["op-3"] = "vs-3";

    PartitionVSegmentSnapshot recovered;
    std::string detail;
    ASSERT_EQ(ReplayVSegmentState(base, {MakeStateEntry(delta)}, &recovered,
                                  &detail),
              ErrorCode::OK)
        << detail;
    ASSERT_EQ(recovered.vsegments.size(), 2u);
    EXPECT_EQ(recovered.vsegments[0].view.vsegment_id, "vs-1");
    EXPECT_EQ(recovered.vsegments[0].lifecycle, Lifecycle::DRAINING);
    EXPECT_EQ(recovered.vsegments[1].view.vsegment_id, "vs-3");
    EXPECT_EQ(recovered.operation_vsegments.size(), 2u);
    EXPECT_EQ(recovered.operation_vsegments.at("op-2"), "vs-3");
    EXPECT_EQ(recovered.operation_vsegments.at("op-3"), "vs-3");
    EXPECT_EQ(recovered.operation_vsegments.count("op-1"), 0u);
    EXPECT_EQ(recovered.metadata_revision, 11u);
}

TEST(VSegmentPureHaTest, ReplayRejectsDeltaWithEmptyVSegmentId) {
    auto base = MakeBaseSnapshot();
    base.vsegments.push_back(MakeState("default", Lifecycle::ACTIVE, "vs-1"));

    auto delta = MakeRecord("partition-1", 4, 11, "logical_reserve", false);
    auto nameless = MakeState("default", Lifecycle::ACTIVE, "vs-temp");
    nameless.view.vsegment_id.clear();
    delta.delta.upserted_vsegments.push_back(nameless);

    PartitionVSegmentSnapshot recovered;
    std::string detail;
    EXPECT_EQ(ReplayVSegmentState(base, {MakeStateEntry(delta)}, &recovered,
                                  &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "delta contains an empty vsegment id");
}

TEST(VSegmentPureHaTest, ApplyStateEntryFiltersRecordsAndPropagatesErrors) {
    std::unordered_map<std::string, PartitionVSegmentSnapshot> states;
    std::string detail;

    // aligned-mode reservation records are skipped without parsing
    OpLogEntry reserve;
    reserve.op_type = OpType::VSEGMENT_RESERVE;
    reserve.payload = "not a state record";
    reserve.checksum = ComputeOpLogChecksum(reserve.payload);
    EXPECT_EQ(ApplyVSegmentStateEntry(reserve, states), ErrorCode::OK);
    OpLogEntry release;
    release.op_type = OpType::VSEGMENT_RELEASE;
    release.payload = "{}";
    EXPECT_EQ(ApplyVSegmentStateEntry(release, states), ErrorCode::OK);
    EXPECT_TRUE(states.empty());

    // any other record type is rejected
    OpLogEntry remove;
    remove.op_type = OpType::REMOVE;
    remove.payload = "{}";
    EXPECT_EQ(ApplyVSegmentStateEntry(remove, states, &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "not a vsegment state record");

    // a state record without a partition identity
    auto empty_partition = MakeRecord("", 1, 1, "vsegment_create", true);
    EXPECT_EQ(ApplyVSegmentStateEntry(MakeStateEntry(empty_partition), states,
                                      &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(states.empty());

    // a state record with a malformed payload
    OpLogEntry malformed;
    malformed.op_type = OpType::VSEGMENT_STATE;
    malformed.payload = "{invalid json";
    malformed.checksum = ComputeOpLogChecksum(malformed.payload);
    EXPECT_EQ(ApplyVSegmentStateEntry(malformed, states),
              ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(states.empty());

    // a first full checkpoint installs the partition
    auto checkpoint = MakeRecord("partition-1", 3, 42, "vsegment_create", true);
    checkpoint.state.partition_id = "partition-1";
    checkpoint.state.route_epoch = 3;
    checkpoint.state.metadata_revision = 42;
    ASSERT_EQ(ApplyVSegmentStateEntry(MakeStateEntry(checkpoint), states),
              ErrorCode::OK);
    ASSERT_EQ(states.size(), 1u);
    EXPECT_EQ(states.at("partition-1").metadata_revision, 42u);

    // a revision gap is rejected and leaves the installed state untouched
    auto gap = MakeRecord("partition-1", 3, 44, "logical_reserve", false);
    EXPECT_EQ(ApplyVSegmentStateEntry(MakeStateEntry(gap), states, &detail),
              ErrorCode::OPLOG_ENTRY_NOT_FOUND);
    EXPECT_EQ(states.at("partition-1").metadata_revision, 42u);

    // a stale epoch is rejected as well
    auto stale = MakeRecord("partition-1", 2, 43, "logical_reserve", false);
    EXPECT_EQ(ApplyVSegmentStateEntry(MakeStateEntry(stale), states, &detail),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(states.at("partition-1").metadata_revision, 42u);

    // a contiguous delta advances it
    auto next = MakeRecord("partition-1", 3, 43, "logical_reserve", false);
    next.delta.upserted_operations["op"] = "vs-1";
    ASSERT_EQ(ApplyVSegmentStateEntry(MakeStateEntry(next), states),
              ErrorCode::OK);
    EXPECT_EQ(states.at("partition-1").metadata_revision, 43u);
    EXPECT_EQ(states.at("partition-1").operation_vsegments.at("op"), "vs-1");

    // a delta for a brand-new partition must start at revision 1
    auto orphan = MakeRecord("partition-9", 1, 5, "logical_reserve", false);
    EXPECT_EQ(ApplyVSegmentStateEntry(MakeStateEntry(orphan), states, &detail),
              ErrorCode::OPLOG_ENTRY_NOT_FOUND);
    EXPECT_EQ(states.count("partition-9"), 0u);
}

TEST(VSegmentPureHaCommitterTest, RejectsInvalidCommitArguments) {
    PartitionVSegmentSnapshot state;
    state.partition_id = "partition-1";
    state.metadata_revision = 1;

    std::shared_ptr<VSegmentDeferredCommitHandle> handle;
    std::string detail;

    OrderedOpLogVSegmentCommitter no_writer(nullptr);
    EXPECT_EQ(no_writer.CommitDeferred(state, "vsegment_create", &handle,
                                       &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "invalid deferred vsegment OpLog commit");

    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{},
        [](const OpLogBatchRecord&, const DurablePrefix&) {
            return ErrorCode::OK;
        });
    OrderedOpLogVSegmentCommitter committer(&writer);

    EXPECT_EQ(committer.CommitDeferred(state, "", &handle, &detail),
              ErrorCode::INVALID_PARAMS);
    auto no_partition = state;
    no_partition.partition_id.clear();
    EXPECT_EQ(committer.CommitDeferred(no_partition, "logical_reserve",
                                       &handle, &detail),
              ErrorCode::INVALID_PARAMS);
    auto zero_revision = state;
    zero_revision.metadata_revision = 0;
    EXPECT_EQ(committer.CommitDeferred(zero_revision, "logical_reserve",
                                       &handle, &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(
        committer.CommitDeferred(state, "logical_reserve", nullptr, &detail),
        ErrorCode::INVALID_PARAMS);
    // Commit propagates the rejection without waiting for durability
    EXPECT_EQ(committer.Commit(state, "", &detail), ErrorCode::INVALID_PARAMS);

    EXPECT_EQ(committer.WaitDurable(nullptr, &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "null deferred vsegment OpLog handle");

    EXPECT_EQ(committer.CommitReservation("", "op", "vs-1", {0, 8}, 1),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(committer.CommitReservation("partition-1", "", "vs-1", {0, 8}, 1),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(committer.CommitReservation("partition-1", "op", "", {0, 8}, 1),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(committer.CommitReservation("partition-1", "op", "vs-1", {0, 0},
                                          1),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(committer.CommitRelease("", "op", 1), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(committer.CommitRelease("partition-1", "", 1),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(no_writer.CommitReservation("partition-1", "op", "vs-1", {0, 8},
                                          1),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(no_writer.CommitRelease("partition-1", "op", 1),
              ErrorCode::INVALID_PARAMS);
}

TEST(VSegmentPureHaCommitterTest, WaitDurableReportsWriterFailure) {
    // No Start(): the entry is accepted but never becomes durable, and
    // stopping the writer fails the wait instead of blocking forever.
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{},
        [](const OpLogBatchRecord&, const DurablePrefix&) {
            return ErrorCode::OK;
        });
    OrderedOpLogVSegmentCommitter committer(&writer);

    PartitionVSegmentSnapshot state;
    state.partition_id = "partition-1";
    state.metadata_revision = 1;
    std::shared_ptr<VSegmentDeferredCommitHandle> handle;
    std::string detail;
    ASSERT_EQ(committer.CommitDeferred(state, "vsegment_create", &handle,
                                       &detail),
              ErrorCode::OK);
    ASSERT_NE(handle, nullptr);

    writer.Stop();
    EXPECT_EQ(committer.WaitDurable(handle, &detail),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST(VSegmentPureHaCommitterTest,
     WritesCheckpointDeltaAndReservationRecords) {
    std::mutex capture_mutex;
    std::vector<OpLogEntry> captured;
    OrderedOpLogWriter writer(
        OrderedOpLogWriterConfig{},
        [&](const OpLogBatchRecord& record, const DurablePrefix&) {
            std::lock_guard<std::mutex> lock(capture_mutex);
            for (const auto& entry : record.entries) captured.push_back(entry);
            return ErrorCode::OK;
        });
    writer.Start();
    OrderedOpLogVSegmentCommitter committer(&writer);

    PartitionVSegmentSnapshot base;
    base.partition_id = "partition-1";
    base.config_generation = 1;
    base.route_epoch = 3;
    base.metadata_revision = 1;
    base.vsegments.push_back(MakeState("default", Lifecycle::ACTIVE, "vs-1"));
    base.vsegments.push_back(MakeState("default", Lifecycle::ACTIVE, "vs-2"));
    base.operation_vsegments["op-1"] = "vs-1";
    base.operation_vsegments["op-2"] = "vs-2";
    ASSERT_EQ(committer.Commit(base, "vsegment_create", nullptr), ErrorCode::OK);

    auto second = base;
    second.metadata_revision = 2;
    second.vsegments.erase(second.vsegments.begin() + 1);
    second.vsegments[0].lifecycle = Lifecycle::DRAINING;
    second.vsegments.push_back(MakeState("default", Lifecycle::ACTIVE, "vs-3"));
    second.operation_vsegments.erase("op-1");
    second.operation_vsegments["op-2"] = "vs-3";
    second.operation_vsegments["op-3"] = "vs-3";
    ASSERT_EQ(committer.Commit(second, "logical_reserve", nullptr),
              ErrorCode::OK);

    ASSERT_EQ(committer.CommitReservation("partition-1", "op-4", "vs-3",
                                          {64, 32}, 3),
              ErrorCode::OK);
    ASSERT_EQ(committer.CommitRelease("partition-1", "op-4", 3), ErrorCode::OK);

    // an unchanged state still writes an (empty) delta; waiting for its
    // durability also covers the reservation records above
    auto third = second;
    third.metadata_revision = 3;
    ASSERT_EQ(committer.Commit(third, "logical_commit", nullptr), ErrorCode::OK);
    writer.Stop();

    std::lock_guard<std::mutex> lock(capture_mutex);
    ASSERT_EQ(captured.size(), 5u);
    EXPECT_EQ(captured[0].op_type, OpType::VSEGMENT_STATE);
    EXPECT_EQ(captured[1].op_type, OpType::VSEGMENT_STATE);
    EXPECT_EQ(captured[2].op_type, OpType::VSEGMENT_RESERVE);
    EXPECT_EQ(captured[3].op_type, OpType::VSEGMENT_RELEASE);
    EXPECT_EQ(captured[4].op_type, OpType::VSEGMENT_STATE);
    for (const auto& entry : captured) EXPECT_TRUE(VerifyOpLogChecksum(entry));

    VSegmentOpLogRecord first_record;
    VSegmentOpLogRecord second_record;
    VSegmentOpLogRecord third_record;
    struct_json::from_json(first_record, captured[0].payload);
    struct_json::from_json(second_record, captured[1].payload);
    struct_json::from_json(third_record, captured[4].payload);
    EXPECT_TRUE(first_record.full_state);
    EXPECT_EQ(first_record.metadata_revision, 1u);
    EXPECT_EQ(first_record.state.vsegments.size(), 2u);
    EXPECT_FALSE(second_record.full_state);
    EXPECT_EQ(second_record.metadata_revision, 2u);
    EXPECT_EQ(second_record.delta.removed_vsegment_ids,
              std::vector<std::string>{"vs-2"});
    EXPECT_EQ(second_record.delta.removed_operation_ids,
              std::vector<std::string>{"op-1"});
    EXPECT_EQ(second_record.delta.upserted_vsegments.size(), 2u);
    EXPECT_EQ(second_record.delta.upserted_operations.size(), 2u);
    EXPECT_FALSE(third_record.full_state);
    EXPECT_TRUE(third_record.delta.upserted_vsegments.empty());
    EXPECT_TRUE(third_record.delta.removed_vsegment_ids.empty());
    EXPECT_TRUE(third_record.delta.upserted_operations.empty());
    EXPECT_TRUE(third_record.delta.removed_operation_ids.empty());

    // the reservation and release records carry the O(1) payloads
    PartitionOpLogEntry reserve_record;
    struct_json::from_json(reserve_record, captured[2].payload);
    EXPECT_EQ(reserve_record.partition_id, "partition-1");
    EXPECT_EQ(reserve_record.operation_id, "op-4");
    EXPECT_EQ(reserve_record.route_epoch, 3u);
    EXPECT_EQ(reserve_record.metadata_revision, 0u);
    EXPECT_EQ(reserve_record.event_type,
              static_cast<int32_t>(PartitionOpEventType::kReserve));
    VSegmentReservationPayload reservation;
    struct_json::from_json(reservation, reserve_record.payload);
    EXPECT_EQ(reservation.vsegment_id, "vs-3");
    EXPECT_EQ(reservation.offset, 64u);
    EXPECT_EQ(reservation.length, 32u);

    PartitionOpLogEntry release_record;
    struct_json::from_json(release_record, captured[3].payload);
    EXPECT_EQ(release_record.operation_id, "op-4");
    EXPECT_EQ(release_record.event_type,
              static_cast<int32_t>(PartitionOpEventType::kAbort));
    EXPECT_TRUE(release_record.payload.empty());

    // the delta chain replays back into the expected state
    std::vector<OpLogEntry> state_entries{captured[0], captured[1],
                                          captured[4]};
    PartitionVSegmentSnapshot replay_base;
    replay_base.partition_id = "partition-1";
    PartitionVSegmentSnapshot recovered;
    std::string detail;
    ASSERT_EQ(ReplayVSegmentState(replay_base, state_entries, &recovered,
                                  &detail),
              ErrorCode::OK)
        << detail;
    ASSERT_EQ(recovered.vsegments.size(), 2u);
    EXPECT_EQ(recovered.vsegments[0].view.vsegment_id, "vs-1");
    EXPECT_EQ(recovered.vsegments[0].lifecycle, Lifecycle::DRAINING);
    EXPECT_EQ(recovered.vsegments[1].view.vsegment_id, "vs-3");
    EXPECT_EQ(recovered.operation_vsegments.size(), 2u);
    EXPECT_EQ(recovered.operation_vsegments.at("op-2"), "vs-3");
    EXPECT_EQ(recovered.operation_vsegments.at("op-3"), "vs-3");
    EXPECT_EQ(recovered.metadata_revision, 3u);
    EXPECT_EQ(recovered.route_epoch, 3u);

    // and the same entries apply through the standby entry point
    std::unordered_map<std::string, PartitionVSegmentSnapshot> states;
    EXPECT_EQ(ApplyVSegmentStateEntry(captured[2], states), ErrorCode::OK);
    EXPECT_EQ(ApplyVSegmentStateEntry(captured[3], states), ErrorCode::OK);
    EXPECT_TRUE(states.empty());
    for (const auto& entry : state_entries) {
        ASSERT_EQ(ApplyVSegmentStateEntry(entry, states), ErrorCode::OK);
    }
    EXPECT_EQ(states.at("partition-1").metadata_revision, 3u);
}

// ---------------------------------------------------------------------------
// vsegment_manager.h: committer defaults and VSegmentCommitBatch
// ---------------------------------------------------------------------------

class MinimalCommitter : public VSegmentStateCommitter {
   public:
    ErrorCode Commit(const PartitionVSegmentSnapshot& state,
                     const std::string& mutation,
                     std::string* detail) override {
        last_state = state;
        mutations.push_back(mutation);
        if (detail) *detail = "committed";
        return ErrorCode::OK;
    }

    std::vector<std::string> mutations;
    PartitionVSegmentSnapshot last_state;
};

class FailingWaitCommitter : public VSegmentStateCommitter {
   public:
    ErrorCode Commit(const PartitionVSegmentSnapshot& /*state*/,
                     const std::string& /*mutation*/,
                     std::string* /*detail*/) override {
        return ErrorCode::OK;
    }

    ErrorCode WaitDurable(
        const std::shared_ptr<VSegmentDeferredCommitHandle>& handle,
        std::string* detail) override {
        if (detail) *detail = "not durable";
        return handle ? ErrorCode::PERSISTENT_FAIL : ErrorCode::OK;
    }
};

TEST(VSegmentPureCommitterTest, BaseCommitterDefaultsAndCommitBatch) {
    auto minimal = std::make_shared<MinimalCommitter>();
    PartitionVSegmentSnapshot state;
    state.partition_id = "partition-1";
    state.metadata_revision = 1;

    // the default CommitDeferred falls back to the synchronous Commit and
    // leaves no durability handle behind
    auto handle = std::make_shared<VSegmentDeferredCommitHandle>();
    std::string detail;
    EXPECT_EQ(minimal->CommitDeferred(state, "vsegment_create", &handle,
                                      &detail),
              ErrorCode::OK);
    EXPECT_EQ(handle, nullptr);
    EXPECT_EQ(detail, "committed");
    ASSERT_EQ(minimal->mutations.size(), 1u);
    EXPECT_EQ(minimal->mutations[0], "vsegment_create");
    EXPECT_EQ(minimal->last_state.partition_id, "partition-1");

    // a null handle output is accepted
    EXPECT_EQ(minimal->CommitDeferred(state, "logical_reserve", nullptr,
                                      nullptr),
              ErrorCode::OK);
    EXPECT_EQ(minimal->WaitDurable(nullptr, &detail), ErrorCode::OK);

    // reservation records are only available on OpLog-aware committers
    EXPECT_EQ(minimal->CommitReservation("partition-1", "op", "vs-1", {0, 8},
                                         1),
              ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    EXPECT_EQ(minimal->CommitRelease("partition-1", "op", 1),
              ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);

    // a batch ignores empty handles and keeps a failed wait for the next Flush
    VSegmentCommitBatch batch;
    batch.Add(minimal, nullptr);
    EXPECT_EQ(batch.Flush(&detail), ErrorCode::OK);

    auto failing = std::make_shared<FailingWaitCommitter>();
    auto pending = std::make_shared<VSegmentDeferredCommitHandle>();
    batch.Add(failing, pending);
    detail.clear();
    EXPECT_EQ(batch.Flush(&detail), ErrorCode::PERSISTENT_FAIL);
    EXPECT_EQ(detail, "not durable");
    EXPECT_EQ(batch.Flush(), ErrorCode::PERSISTENT_FAIL);
    batch.DiscardDurabilityWaits();
    EXPECT_EQ(batch.Flush(), ErrorCode::OK);
}

// ---------------------------------------------------------------------------
// vsegment_manager.cpp
// ---------------------------------------------------------------------------

TEST(VSegmentPureManagerTest, RejectsInvalidPutStartAndCreateArguments) {
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, MakeCommitter());

    auto empty_operation = manager.StartPut("", 64);
    EXPECT_EQ(empty_operation.error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(empty_operation.detail,
              "invalid PutStart operation, length, or profile");
    EXPECT_EQ(manager.StartPut("op", 0).error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(manager.StartPut("op", 64, "missing").error,
              ErrorCode::INVALID_PARAMS);

    auto unknown_create = manager.Create("missing");
    EXPECT_EQ(unknown_create.error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(unknown_create.detail, "unknown vsegment profile: missing");

    auto unknown_request = manager.RequestCreate("missing");
    EXPECT_EQ(unknown_request.error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(unknown_request.detail, "unknown vsegment profile: missing");

    // nothing was allocated on the way
    EXPECT_EQ(manager.Stats().active, 0u);
    EXPECT_EQ(manager.Stats().preparing, 0u);
}

TEST(VSegmentPureManagerTest,
     StartPutReusesReservationAndRejectsLengthChange) {
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, MakeCommitter());
    auto created = manager.Create("default");
    ASSERT_TRUE(created);

    auto first = manager.StartPut("op-1", 64);
    ASSERT_TRUE(first) << first.detail;
    EXPECT_EQ(first.operation_id, "op-1");
    EXPECT_EQ(first.replica.partition_id, "partition-1");
    EXPECT_EQ(first.replica.vsegment_id, created.view.vsegment_id);
    EXPECT_EQ(first.replica.logical_offset, 0u);
    EXPECT_EQ(first.replica.length, 64u);
    EXPECT_EQ(first.replica.operation_id, "op-1");

    auto retry = manager.StartPut("op-1", 64);
    ASSERT_TRUE(retry) << retry.detail;
    EXPECT_EQ(retry.replica.vsegment_id, first.replica.vsegment_id);
    EXPECT_EQ(retry.replica.logical_offset, first.replica.logical_offset);
    EXPECT_EQ(manager.Stats().reservations, 1u);

    auto changed = manager.StartPut("op-1", 32);
    EXPECT_EQ(changed.error, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(changed.detail,
              "operation_id was already reserved with another length");
    EXPECT_EQ(manager.Stats().reservations, 1u);
}

TEST(VSegmentPureManagerTest, StartPutAfterCommitReusesCommittedRange) {
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, MakeCommitter());
    auto created = manager.Create("default");
    ASSERT_TRUE(created);
    const std::string vsegment_id = created.view.vsegment_id;

    ASSERT_TRUE(manager.ReservePut(vsegment_id, "op-1", 64));
    LogicalRange committed;
    ASSERT_EQ(manager.CommitPut(vsegment_id, "op-1", "object-1", &committed),
              ErrorCode::OK);

    auto again = manager.StartPut("op-1", 64);
    ASSERT_TRUE(again) << again.detail;
    EXPECT_EQ(again.replica.vsegment_id, vsegment_id);
    EXPECT_EQ(again.replica.logical_offset, committed.offset);
    EXPECT_EQ(again.replica.length, committed.length);
    EXPECT_EQ(manager.Stats().reservations, 0u);
    EXPECT_EQ(manager.Stats().committed_allocations, 1u);

    auto other_length = manager.StartPut("op-1", 32);
    EXPECT_EQ(other_length.error, ErrorCode::INVALID_WRITE);
    EXPECT_EQ(other_length.detail, "operation has already completed");
}

TEST(VSegmentPureManagerTest, StartPutRejectsOperationCompletedInAllocatorOnly) {
    VSegmentManager source(MakeConfig(), {MakeProfile()}, MakeCommitter());
    auto created = source.Create("default");
    ASSERT_TRUE(created);
    auto snapshot = source.Snapshot();
    ASSERT_EQ(snapshot.vsegments.size(), 1u);
    // A recovered allocator may know about a terminal operation whose mapping
    // was already dropped.
    snapshot.vsegments[0].logical_allocation.completed_operations.push_back(
        MakeCompleted("op-x", "", OperationOutcome::ABORTED, {0, 64}));

    VSegmentManager recovered(MakeConfig(), {MakeProfile()}, MakeCommitter());
    std::string detail;
    ASSERT_EQ(recovered.Restore(snapshot, &detail), ErrorCode::OK) << detail;

    auto rejected = recovered.StartPut("op-x", 64);
    EXPECT_EQ(rejected.error, ErrorCode::INVALID_WRITE);
    EXPECT_EQ(rejected.detail, "operation has already completed");
    EXPECT_EQ(recovered.Stats().reservations, 0u);

    auto accepted = recovered.StartPut("op-y", 64);
    ASSERT_TRUE(accepted) << accepted.detail;
    EXPECT_EQ(accepted.replica.logical_offset, 0u);
}

TEST(VSegmentPureManagerTest, StartPutSkipsExcludedVSegments) {
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, MakeCommitter());
    auto first = manager.Create("default");
    ASSERT_TRUE(first);
    auto second = manager.Create("default");
    ASSERT_TRUE(second);
    EXPECT_NE(first.view.vsegment_id, second.view.vsegment_id);

    // make the first vsegment the one with less free space
    ASSERT_TRUE(manager.ReservePut(first.view.vsegment_id, "warm", 64));

    auto started = manager.StartPut("op-1", 64, "default", 0,
                                    {first.view.vsegment_id});
    ASSERT_TRUE(started) << started.detail;
    EXPECT_EQ(started.replica.vsegment_id, second.view.vsegment_id);

    // excluding every candidate asks for a new vsegment
    auto none = manager.StartPut("op-2", 64, "default", 0,
                                 {first.view.vsegment_id,
                                  second.view.vsegment_id});
    EXPECT_EQ(none.error, ErrorCode::VSEGMENT_CREATING);
}

TEST(VSegmentPureManagerTest, RejectsRequestsFromStaleEpochsAndDetachedOwner) {
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, MakeCommitter());
    auto created = manager.Create("default");
    ASSERT_TRUE(created);
    const std::string vsegment_id = created.view.vsegment_id;

    EXPECT_EQ(manager.RouteEpoch(), 0u);
    ASSERT_EQ(manager.SetRouteEpoch(5), ErrorCode::OK);
    EXPECT_EQ(manager.RouteEpoch(), 5u);
    EXPECT_EQ(manager.SetRouteEpoch(0), ErrorCode::STALE_ROUTE);
    EXPECT_EQ(manager.Deactivate(0), ErrorCode::STALE_ROUTE);
    EXPECT_EQ(manager.Deactivate(4), ErrorCode::STALE_ROUTE);
    ASSERT_EQ(manager.Deactivate(5), ErrorCode::OK);
    EXPECT_EQ(manager.RouteEpoch(), 5u);

    // a detached manager refuses every mutation and every view read
    EXPECT_EQ(manager.SetRouteEpoch(6), ErrorCode::STALE_ROUTE);
    EXPECT_EQ(manager.Create("default").error, ErrorCode::STALE_ROUTE);
    EXPECT_EQ(manager.StartPut("op", 64, "default", 5).error,
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(manager.ReservePut(vsegment_id, "op", 64, 5).error,
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(manager.CommitPut(vsegment_id, "op", "object", nullptr, 5),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(manager.AbortPut(vsegment_id, "op", 5), ErrorCode::STALE_ROUTE);
    EXPECT_EQ(manager.RollbackPutReservation(vsegment_id, "op", 5),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(manager.ReleaseObject(vsegment_id, "object", {0, 64}, 5),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(manager.RekeyObject(vsegment_id, "a", "b", 5),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(manager.ForgetOperation("op"), ErrorCode::STALE_ROUTE);
    EXPECT_EQ(manager.TransitionLifecycle(vsegment_id, Lifecycle::DRAINING),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(manager.ReconcileObjectReferences({}), ErrorCode::STALE_ROUTE);
    EXPECT_FALSE(manager.FindView(vsegment_id, nullptr));
}

TEST(VSegmentPureManagerTest, RejectsUnknownVSegmentAndUnknownOperation) {
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, MakeCommitter());
    auto created = manager.Create("default");
    ASSERT_TRUE(created);
    const std::string vsegment_id = created.view.vsegment_id;

    EXPECT_EQ(manager.ReservePut("missing", "op", 64).error,
              ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_EQ(manager.CommitPut("missing", "op", "object"),
              ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_EQ(manager.AbortPut("missing", "op"), ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_EQ(manager.RollbackPutReservation("missing", "op"),
              ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_EQ(manager.ReleaseObject("missing", "object", {0, 64}),
              ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_EQ(manager.RekeyObject("missing", "a", "b"),
              ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_EQ(manager.TransitionLifecycle("missing", Lifecycle::DRAINING),
              ErrorCode::SEGMENT_NOT_FOUND);
    VSegmentView view;
    EXPECT_FALSE(manager.FindView("missing", &view));

    EXPECT_EQ(manager.AbortPut(vsegment_id, "never"), ErrorCode::INVALID_WRITE);
    EXPECT_EQ(manager.RollbackPutReservation(vsegment_id, "never"),
              ErrorCode::INVALID_WRITE);
    EXPECT_EQ(manager.CommitPut(vsegment_id, "never", "object"),
              ErrorCode::INVALID_WRITE);
    EXPECT_EQ(manager.ReleaseObject(vsegment_id, "never", {0, 64}),
              ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(manager.ForgetOperation("never"), ErrorCode::OBJECT_NOT_FOUND);

    // a reservation on another vsegment cannot be replayed here
    ASSERT_TRUE(manager.ReservePut(vsegment_id, "op-1", 64));
    auto second = manager.Create("default");
    ASSERT_TRUE(second);
    EXPECT_EQ(manager.ReservePut(second.view.vsegment_id, "op-1", 64).error,
              ErrorCode::INVALID_WRITE);
}

TEST(VSegmentPureManagerTest, RekeyObjectRenamesCommittedAllocation) {
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, MakeCommitter());
    auto created = manager.Create("default");
    ASSERT_TRUE(created);
    const std::string vsegment_id = created.view.vsegment_id;

    ASSERT_TRUE(manager.ReservePut(vsegment_id, "op-1", 64));
    LogicalRange range;
    ASSERT_EQ(manager.CommitPut(vsegment_id, "op-1", "object-1", &range),
              ErrorCode::OK);
    ASSERT_TRUE(manager.ReservePut(vsegment_id, "op-2", 64));
    ASSERT_EQ(manager.CommitPut(vsegment_id, "op-2", "object-2", nullptr),
              ErrorCode::OK);

    EXPECT_EQ(manager.RekeyObject(vsegment_id, "", "object-3"),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(manager.RekeyObject(vsegment_id, "object-1", ""),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(manager.RekeyObject(vsegment_id, "object-1", "object-1"),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(manager.RekeyObject(vsegment_id, "missing", "object-3"),
              ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(manager.RekeyObject(vsegment_id, "object-1", "object-2"),
              ErrorCode::OBJECT_ALREADY_EXISTS);

    ASSERT_EQ(manager.RekeyObject(vsegment_id, "object-1", "object-3"),
              ErrorCode::OK);
    EXPECT_EQ(manager.Stats().committed_allocations, 2u);
    EXPECT_EQ(manager.ReleaseObject(vsegment_id, "object-1", range),
              ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(manager.ReleaseObject(vsegment_id, "object-3", range),
              ErrorCode::OK);
    EXPECT_EQ(manager.Stats().committed_allocations, 1u);
}

TEST(VSegmentPureManagerTest, RekeyPersistenceFailureRollsBack) {
    if (VSegmentOplogAlignedMode()) {
        GTEST_SKIP() << "full-mode only: aligned mode writes no rekey record";
    }
    auto committer = MakeCommitter();
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, committer);
    auto created = manager.Create("default");
    ASSERT_TRUE(created);
    const std::string vsegment_id = created.view.vsegment_id;

    ASSERT_TRUE(manager.ReservePut(vsegment_id, "op-1", 64));
    LogicalRange range;
    ASSERT_EQ(manager.CommitPut(vsegment_id, "op-1", "object-1", &range),
              ErrorCode::OK);

    committer->fail_mutations.insert("logical_rekey");
    EXPECT_EQ(manager.RekeyObject(vsegment_id, "object-1", "object-2"),
              ErrorCode::PERSISTENT_FAIL);
    // the old allocation id is still the committed one
    EXPECT_EQ(manager.CommitPut(vsegment_id, "op-1", "object-2", nullptr),
              ErrorCode::INVALID_WRITE);
    committer->fail_mutations.clear();
    EXPECT_EQ(manager.CommitPut(vsegment_id, "op-1", "object-1", nullptr),
              ErrorCode::OK);
    EXPECT_EQ(manager.ReleaseObject(vsegment_id, "object-1", range),
              ErrorCode::OK);
}

TEST(VSegmentPureManagerTest,
     AbortAndRollbackPersistenceFailuresRestoreState) {
    auto committer = MakeCommitter();
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, committer);
    auto created = manager.Create("default");
    ASSERT_TRUE(created);
    const std::string vsegment_id = created.view.vsegment_id;

    ASSERT_TRUE(manager.ReservePut(vsegment_id, "op-1", 64));
    committer->fail_all = true;
    EXPECT_EQ(manager.AbortPut(vsegment_id, "op-1"), ErrorCode::PERSISTENT_FAIL);
    EXPECT_EQ(manager.Stats().reservations, 1u);
    EXPECT_EQ(manager.Snapshot().operation_vsegments.count("op-1"), 1u);
    committer->fail_all = false;
    EXPECT_EQ(manager.AbortPut(vsegment_id, "op-1"), ErrorCode::OK);
    EXPECT_EQ(manager.Stats().reservations, 0u);

    ASSERT_TRUE(manager.ReservePut(vsegment_id, "op-2", 64));
    committer->fail_all = true;
    EXPECT_EQ(manager.RollbackPutReservation(vsegment_id, "op-2"),
              ErrorCode::PERSISTENT_FAIL);
    EXPECT_EQ(manager.Stats().reservations, 1u);
    EXPECT_EQ(manager.Snapshot().operation_vsegments.count("op-2"), 1u);
    committer->fail_all = false;
    EXPECT_EQ(manager.RollbackPutReservation(vsegment_id, "op-2"),
              ErrorCode::OK);
    EXPECT_EQ(manager.Stats().reservations, 0u);
    EXPECT_EQ(manager.Snapshot().operation_vsegments.count("op-2"), 0u);
    // the rollback left no tombstone, so the operation may be retried
    ASSERT_TRUE(manager.ReservePut(vsegment_id, "op-2", 64));
}

TEST(VSegmentPureManagerTest, FullModePersistenceFailuresRollBack) {
    if (VSegmentOplogAlignedMode()) {
        GTEST_SKIP() << "full-mode only: aligned mode writes O(1) records";
    }
    auto committer = MakeCommitter();
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, committer);
    auto created = manager.Create("default");
    ASSERT_TRUE(created);
    const std::string vsegment_id = created.view.vsegment_id;

    ASSERT_TRUE(manager.ReservePut(vsegment_id, "op-1", 64));
    LogicalRange range;
    committer->fail_mutations.insert("logical_commit");
    EXPECT_EQ(manager.CommitPut(vsegment_id, "op-1", "object-1", &range),
              ErrorCode::PERSISTENT_FAIL);
    EXPECT_EQ(manager.Stats().reservations, 1u);
    EXPECT_EQ(manager.Stats().committed_allocations, 0u);
    committer->fail_mutations.clear();
    ASSERT_EQ(manager.CommitPut(vsegment_id, "op-1", "object-1", &range),
              ErrorCode::OK);
    EXPECT_EQ(manager.Stats().committed_allocations, 1u);

    committer->fail_mutations.insert("logical_release");
    EXPECT_EQ(manager.ReleaseObject(vsegment_id, "object-1", range),
              ErrorCode::PERSISTENT_FAIL);
    EXPECT_EQ(manager.Stats().committed_allocations, 1u);
    EXPECT_EQ(manager.Snapshot().operation_vsegments.count("op-1"), 1u);
    committer->fail_mutations.clear();
    ASSERT_EQ(manager.ReleaseObject(vsegment_id, "object-1", range),
              ErrorCode::OK);
    EXPECT_EQ(manager.Stats().committed_allocations, 0u);
    EXPECT_EQ(manager.Snapshot().operation_vsegments.count("op-1"), 0u);

    ASSERT_TRUE(manager.ReservePut(vsegment_id, "op-2", 32));
    ASSERT_EQ(manager.AbortPut(vsegment_id, "op-2"), ErrorCode::OK);
    committer->fail_mutations.insert("operation_gc");
    EXPECT_EQ(manager.ForgetOperation("op-2"), ErrorCode::PERSISTENT_FAIL);
    EXPECT_EQ(manager.Snapshot().operation_vsegments.count("op-2"), 1u);
    committer->fail_mutations.clear();
    EXPECT_EQ(manager.ForgetOperation("op-2"), ErrorCode::OK);
    EXPECT_EQ(manager.Snapshot().operation_vsegments.count("op-2"), 0u);
}

TEST(VSegmentPureManagerTest,
     TransitionLifecycleAcceptsNoOpAndRejectsBackwardMoves) {
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, MakeCommitter());
    auto created = manager.Create("default");
    ASSERT_TRUE(created);
    const std::string vsegment_id = created.view.vsegment_id;

    EXPECT_EQ(manager.TransitionLifecycle(vsegment_id, Lifecycle::ACTIVE),
              ErrorCode::OK);
    EXPECT_EQ(manager.TransitionLifecycle(vsegment_id, Lifecycle::PREPARING),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(manager.TransitionLifecycle(vsegment_id, Lifecycle::RETIRED),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    ASSERT_EQ(manager.TransitionLifecycle(vsegment_id, Lifecycle::DRAINING),
              ErrorCode::OK);
    EXPECT_EQ(manager.TransitionLifecycle(vsegment_id, Lifecycle::ACTIVE),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(manager.TransitionLifecycle(vsegment_id, Lifecycle::DRAINING),
              ErrorCode::OK);

    ASSERT_EQ(manager.TransitionLifecycle(vsegment_id, Lifecycle::RETIRED),
              ErrorCode::OK);
    EXPECT_EQ(manager.TransitionLifecycle(vsegment_id, Lifecycle::DRAINING),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(manager.Stats().retired, 1u);
}

TEST(VSegmentPureManagerTest,
     CreateAdoptsPreparingVSegmentAndRollsBackFailedBegin) {
    {
        // a failed create_commit leaves a PREPARING vsegment that the next
        // Create adopts with a single commit record
        auto committer = MakeCommitter();
        VSegmentManager manager(MakeConfig(), {MakeProfile()}, committer);
        committer->fail_mutations.insert("vsegment_create_commit");
        auto failed = manager.Create("default");
        EXPECT_EQ(failed.error, ErrorCode::PERSISTENT_FAIL);
        EXPECT_EQ(manager.Stats().preparing, 1u);
        EXPECT_EQ(manager.Stats().active, 0u);
        const auto pending = manager.Snapshot();
        ASSERT_EQ(pending.vsegments.size(), 1u);
        EXPECT_EQ(pending.vsegments[0].lifecycle, Lifecycle::PREPARING);

        committer->fail_mutations.clear();
        auto adopted = manager.Create("default");
        ASSERT_TRUE(adopted);
        EXPECT_EQ(adopted.view.vsegment_id, pending.vsegments[0].view.vsegment_id);
        EXPECT_EQ(manager.Stats().preparing, 0u);
        EXPECT_EQ(manager.Stats().active, 1u);
        EXPECT_EQ(committer->Mutations().back(), "vsegment_create_commit");
    }
    {
        // a failed create_begin rolls the whole creation back
        auto committer = MakeCommitter();
        VSegmentManager manager(MakeConfig(), {MakeProfile()}, committer);
        committer->fail_mutations.insert("vsegment_create_begin");
        auto failed = manager.Create("default");
        EXPECT_EQ(failed.error, ErrorCode::PERSISTENT_FAIL);
        EXPECT_EQ(manager.Stats().preparing, 0u);
        EXPECT_EQ(manager.Stats().active, 0u);
        committer->fail_mutations.clear();
        ASSERT_TRUE(manager.Create("default"));
        EXPECT_EQ(manager.Stats().active, 1u);
    }
}

TEST(VSegmentPureManagerTest, EnsureInitialVSegmentsRejectsUnknownProfileQuota) {
    auto config = MakeConfig();
    config.profile_name = "missing-profile";
    VSegmentManager manager(config, {MakeProfile()}, MakeCommitter());

    std::string detail;
    EXPECT_EQ(manager.EnsureInitialVSegments(&detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "Partition quota references unknown profile");
    EXPECT_EQ(manager.Stats().quota_bytes, 0u);
    EXPECT_EQ(manager.Stats().capacity_bytes, 0u);

    // the published profile has no quota of its own
    auto created = manager.Create("default");
    EXPECT_EQ(created.error, ErrorCode::VSEGMENT_STATIC_QUOTA_INSUFFICIENT);
    EXPECT_EQ(created.detail, "Partition has no quota for profile default");
}

TEST(VSegmentPureManagerTest, EmptyQuotaConfigsRejectRestore) {
    std::vector<PartitionVSegmentConfig> no_configs;
    std::vector<VSegmentProfile> profiles{MakeProfile()};
    VSegmentManager manager(no_configs, profiles, "default", MakeCommitter());

    auto stats = manager.Stats();
    EXPECT_EQ(stats.quota_bytes, 0u);
    EXPECT_EQ(stats.capacity_bytes, 0u);

    PartitionVSegmentSnapshot snapshot;
    snapshot.partition_id = "partition-1";
    std::string detail;
    EXPECT_EQ(manager.Restore(snapshot, &detail),
              ErrorCode::VSEGMENT_STATIC_QUOTA_INSUFFICIENT);
    EXPECT_EQ(detail, "Partition has no profile quota");
}

TEST(VSegmentPureManagerTest, RestoreRejectsInconsistentSnapshots) {
    VSegmentManager source(MakeConfig(), {MakeProfile()}, MakeCommitter());
    auto created = source.Create("default");
    ASSERT_TRUE(created);
    const auto snapshot = source.Snapshot();
    ASSERT_EQ(snapshot.vsegments.size(), 1u);
    std::string detail;

    // a manager that already owns vsegments cannot be restored into
    EXPECT_EQ(source.Restore(snapshot, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "restore requires an empty manager");

    // Every rejected snapshot gets a fresh manager: the operation-reference
    // checks only run after the vsegments were already installed.
    auto expect_restore_error = [&](const PartitionVSegmentSnapshot& input,
                                    ErrorCode expected,
                                    const char* message) {
        VSegmentManager manager(MakeConfig(), {MakeProfile()}, MakeCommitter());
        std::string restore_detail;
        EXPECT_EQ(manager.Restore(input, &restore_detail), expected);
        EXPECT_EQ(restore_detail, message);
    };

    auto wrong_partition = snapshot;
    wrong_partition.partition_id = "partition-2";
    expect_restore_error(wrong_partition, ErrorCode::INVALID_VERSION,
                         "snapshot Partition or generation mismatch");

    auto unknown_profile = snapshot;
    unknown_profile.vsegments[0].profile_name = "other";
    expect_restore_error(unknown_profile, ErrorCode::INVALID_PARAMS,
                         "snapshot view has no matching profile");

    auto invalid_lifecycle = snapshot;
    invalid_lifecycle.vsegments[0].lifecycle = static_cast<Lifecycle>(9);
    expect_restore_error(invalid_lifecycle, ErrorCode::INVALID_PARAMS,
                         "invalid vsegment lifecycle");

    auto dangling = snapshot;
    dangling.operation_vsegments["op-x"] = "vs-missing";
    expect_restore_error(dangling, ErrorCode::INVALID_PARAMS,
                         "operation references missing vsegment");

    auto empty_operation = snapshot;
    empty_operation.operation_vsegments[""] =
        snapshot.vsegments[0].view.vsegment_id;
    expect_restore_error(empty_operation, ErrorCode::INVALID_PARAMS,
                         "operation references missing vsegment");

    auto bad_logical = snapshot;
    bad_logical.vsegments[0].logical_allocation.logical_capacity = 1;
    expect_restore_error(bad_logical, ErrorCode::INVALID_PARAMS,
                         "logical capacity changed during restore");

    auto outside = snapshot;
    outside.vsegments[0].view.members[0].segment_id = "segment-z";
    outside.vsegments[0].view.checksum =
        ComputeViewChecksum(outside.vsegments[0].view);
    expect_restore_error(outside, ErrorCode::INVALID_PARAMS,
                         "member is outside Partition quota");

    // two views cannot claim the same physical range
    auto overlapping = snapshot;
    auto clone = snapshot.vsegments[0];
    clone.view.vsegment_id = "vs-clone";
    clone.view.checksum = ComputeViewChecksum(clone.view);
    overlapping.vsegments.push_back(clone);
    expect_restore_error(overlapping, ErrorCode::INVALID_PARAMS,
                         "member overlaps another restored view");

    // a RETIRED vsegment in the snapshot is not restored
    auto retired = snapshot;
    retired.vsegments[0].lifecycle = Lifecycle::RETIRED;
    VSegmentManager retired_manager(MakeConfig(), {MakeProfile()},
                                   MakeCommitter());
    EXPECT_EQ(retired_manager.Restore(retired, &detail), ErrorCode::OK)
        << detail;
    EXPECT_TRUE(retired_manager.Snapshot().vsegments.empty());

    // an invalid quota configuration is rejected before anything is restored
    auto broken_config = MakeConfig();
    broken_config.quotas.push_back({"segment-a", 128, 64});
    VSegmentManager broken(broken_config, {MakeProfile()}, MakeCommitter());
    EXPECT_EQ(broken.Restore(snapshot, &detail), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "overlapping quota ranges for segment-a");

    // the pristine snapshot still restores
    VSegmentManager recovered(MakeConfig(), {MakeProfile()}, MakeCommitter());
    ASSERT_EQ(recovered.Restore(snapshot, &detail), ErrorCode::OK) << detail;
    EXPECT_EQ(recovered.Stats().active, 1u);
    VSegmentView view;
    EXPECT_TRUE(recovered.FindView(snapshot.vsegments[0].view.vsegment_id,
                                   &view));
}

TEST(VSegmentPureManagerTest, ReconcileRejectsInvalidReferences) {
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, MakeCommitter());
    auto created = manager.Create("default");
    ASSERT_TRUE(created);
    const std::string vsegment_id = created.view.vsegment_id;
    std::string detail;

    VSegmentObjectReference wrong_partition;
    wrong_partition.replica.partition_id = "partition-2";
    wrong_partition.replica.vsegment_id = vsegment_id;
    wrong_partition.replica.logical_offset = 0;
    wrong_partition.replica.length = 64;
    wrong_partition.replica.operation_id = "op";
    wrong_partition.allocation_id = "object-1";
    wrong_partition.committed = true;
    EXPECT_EQ(manager.ReconcileObjectReferences({wrong_partition}, &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "invalid recovered object reference");

    EXPECT_EQ(manager.ReconcileObjectReferences(
                  {MakeReference("", 0, 64, "op", "object-1", true)}, &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(manager.ReconcileObjectReferences(
                  {MakeReference(vsegment_id, 0, 64, "op", "", true)}, &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(manager.ReconcileObjectReferences(
                  {MakeReference(vsegment_id, 0, 0, "op", "object-1", true)},
                  &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(manager.ReconcileObjectReferences(
                  {MakeReference("vs-missing", 0, 64, "op", "object-1", true)},
                  &detail),
              ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_EQ(detail, "object references missing vsegment");
    // a pending object needs an operation identity
    EXPECT_EQ(manager.ReconcileObjectReferences(
                  {MakeReference(vsegment_id, 0, 64, "", "object-1", false)},
                  &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "pending object has no operation identity");
    // two references may not share one operation identity
    EXPECT_EQ(manager.ReconcileObjectReferences(
                  {MakeReference(vsegment_id, 0, 64, "same-op", "object-1", true),
                   MakeReference(vsegment_id, 64, 64, "same-op", "object-2",
                                 true)},
                  &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "duplicate recovered operation identity");

    // none of the rejected references degraded the partition
    auto started = manager.StartPut("op-new", 64);
    ASSERT_TRUE(started) << started.detail;

    // a committed reference without an operation id is keyed by its allocation
    ASSERT_EQ(manager.ReconcileObjectReferences(
                  {MakeReference(vsegment_id, 0, 64, "", "object-1", true)}),
              ErrorCode::OK);
    const auto state = manager.Snapshot();
    EXPECT_EQ(state.operation_vsegments.count("recovered/object-1"), 1u);
    EXPECT_EQ(manager.Stats().committed_allocations, 1u);
}

TEST(VSegmentPureManagerTest,
     ReconcileDegradesPartitionOnOverlapAndRecovers) {
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, MakeCommitter());
    auto created = manager.Create("default");
    ASSERT_TRUE(created);
    const std::string vsegment_id = created.view.vsegment_id;
    std::string detail;

    EXPECT_EQ(manager.ReconcileObjectReferences(
                  {MakeReference(vsegment_id, 0, 64, "op-1", "object-1", true),
                   MakeReference(vsegment_id, 32, 64, "op-2", "object-2", true)},
                  &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "overlapping or out-of-range object reference");

    // a degraded partition refuses new reservations
    EXPECT_EQ(manager.StartPut("op-3", 64).error,
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // an out-of-range reference keeps it degraded
    EXPECT_EQ(manager.ReconcileObjectReferences(
                  {MakeReference(vsegment_id, 480, 64, "op-1", "object-1",
                                 true)},
                  &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "overlapping or out-of-range object reference");
    EXPECT_EQ(manager.StartPut("op-4", 64).error,
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // a successful reconcile lifts the degraded state
    ASSERT_EQ(manager.ReconcileObjectReferences(
                  {MakeReference(vsegment_id, 0, 64, "op-1", "object-1", true)},
                  &detail),
              ErrorCode::OK)
        << detail;
    auto started = manager.StartPut("op-5", 64);
    ASSERT_TRUE(started) << started.detail;
    EXPECT_EQ(started.replica.logical_offset, 64u);

    // a failed checkpoint rolls the allocator back and degrades again
    auto committer = MakeCommitter();
    VSegmentManager failing(MakeConfig(), {MakeProfile()}, committer);
    auto failing_created = failing.Create("default");
    ASSERT_TRUE(failing_created);
    committer->fail_mutations.insert("recovery_reconcile");
    EXPECT_EQ(failing.ReconcileObjectReferences(
                  {MakeReference(failing_created.view.vsegment_id, 0, 64, "op-1",
                                 "object-1", true)},
                  &detail),
              ErrorCode::PERSISTENT_FAIL);
    EXPECT_EQ(failing.Stats().committed_allocations, 0u);
    EXPECT_EQ(failing.StartPut("op-2", 64).error,
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST(VSegmentPureManagerTest, ReconcileFiltersPendingReservations) {
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, MakeCommitter());
    auto created = manager.Create("default");
    ASSERT_TRUE(created);
    const std::string vsegment_id = created.view.vsegment_id;

    PendingReservation first{vsegment_id, "pending-1", {0, 64}};
    PendingReservation overlapping{vsegment_id, "pending-2", {32, 64}};
    PendingReservation disjoint{vsegment_id, "pending-3", {128, 64}};
    PendingReservation empty_range{vsegment_id, "pending-4", {256, 0}};
    PendingReservation no_vsegment{"", "pending-5", {384, 64}};
    PendingReservation no_operation{vsegment_id, "", {448, 64}};
    ASSERT_EQ(manager.ReconcileObjectReferences(
                  {}, nullptr,
                  {first, overlapping, disjoint, empty_range, no_vsegment,
                   no_operation}),
              ErrorCode::OK);

    EXPECT_EQ(manager.Stats().reservations, 2u);
    const auto state = manager.Snapshot();
    EXPECT_EQ(state.operation_vsegments.count("pending-1"), 1u);
    EXPECT_EQ(state.operation_vsegments.count("pending-2"), 0u);
    EXPECT_EQ(state.operation_vsegments.count("pending-3"), 1u);
    EXPECT_EQ(state.operation_vsegments.count("pending-4"), 0u);
    EXPECT_EQ(state.operation_vsegments.count("pending-5"), 0u);
    ASSERT_EQ(state.vsegments.size(), 1u);
    EXPECT_EQ(state.vsegments[0].logical_allocation.free_ranges.size(), 2u);

    // a pending record that a committed object already covers is skipped
    ASSERT_EQ(manager.ReconcileObjectReferences(
                  {MakeReference(vsegment_id, 0, 64, "covered-op", "object-1",
                                 true)},
                  nullptr,
                  {PendingReservation{vsegment_id, "covered-op", {128, 64}}}),
              ErrorCode::OK);
    EXPECT_EQ(manager.Stats().reservations, 0u);
    EXPECT_EQ(manager.Stats().committed_allocations, 1u);
}

TEST(VSegmentPureManagerTest, ExcludedSegmentsProviderSkipsDeadPsegments) {
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, MakeCommitter());
    std::set<std::string> excluded{"segment-a"};
    manager.SetExcludedSegmentsProvider([&excluded] { return excluded; });

    auto failed = manager.Create("default");
    EXPECT_EQ(failed.error, ErrorCode::VSEGMENT_STATIC_QUOTA_INSUFFICIENT);
    EXPECT_NE(failed.detail.find("only 1 are available"), std::string::npos);
    EXPECT_NE(
        failed.detail.find("(1 excluded by runtime invalid-endpoint reports)"),
        std::string::npos);

    // an exclusion that matches no quota leaves creation alone
    excluded = {"segment-z"};
    auto created = manager.Create("default");
    ASSERT_TRUE(created);
    EXPECT_EQ(created.view.members.size(), 2u);

    // the provider is consulted for every creation
    excluded = {"segment-b"};
    auto second = manager.Create("default");
    EXPECT_EQ(second.error, ErrorCode::VSEGMENT_STATIC_QUOTA_INSUFFICIENT);
    EXPECT_NE(
        second.detail.find("(1 excluded by runtime invalid-endpoint reports)"),
        std::string::npos);
    EXPECT_EQ(manager.Stats().active, 1u);
}

TEST(VSegmentPureManagerTest, StatsCountDuplicateQuotaEntriesOnce) {
    auto duplicated = MakeConfig();
    duplicated.quotas = {
        {"segment-a", 0, 512}, {"segment-a", 512, 512}, {"segment-b", 1024, 512}};
    VSegmentManager duplicated_manager(duplicated, {MakeProfile()},
                                       MakeCommitter());
    auto duplicated_stats = duplicated_manager.Stats();
    EXPECT_EQ(duplicated_stats.quota_bytes, 1024u);
    EXPECT_EQ(duplicated_stats.capacity_bytes, 1024u);

    auto distinct = MakeConfig();
    distinct.quotas = {{"segment-a", 0, 1024}, {"segment-b", 1024, 512}};
    VSegmentManager distinct_manager(distinct, {MakeProfile()},
                                     MakeCommitter());
    auto distinct_stats = distinct_manager.Stats();
    EXPECT_EQ(distinct_stats.quota_bytes, 1536u);
    EXPECT_EQ(distinct_stats.capacity_bytes, 1536u);

    // a profile without a usable extent contributes nothing
    auto zero_extent = MakeProfile();
    zero_extent.member_extent_size = 0;
    VSegmentManager zero_manager(MakeConfig(), {zero_extent}, MakeCommitter());
    auto zero_stats = zero_manager.Stats();
    EXPECT_EQ(zero_stats.quota_bytes, 0u);
    EXPECT_EQ(zero_stats.capacity_bytes, 0u);
}

TEST(VSegmentPureManagerTest, NullCommitterFailsPersistence) {
    std::shared_ptr<VSegmentStateCommitter> no_committer;
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, no_committer);

    auto created = manager.Create("default");
    EXPECT_EQ(created.error, ErrorCode::PERSISTENT_FAIL);
    EXPECT_EQ(created.detail, "vsegment state committer is not configured");
    EXPECT_EQ(manager.Stats().active, 0u);
    EXPECT_EQ(manager.Stats().preparing, 0u);

    std::string detail;
    EXPECT_EQ(manager.EnsureInitialVSegments(&detail),
              ErrorCode::PERSISTENT_FAIL);
    EXPECT_EQ(detail, "vsegment state committer is not configured");
    EXPECT_EQ(manager.Stats().active, 0u);

    // a manager without a durability handle waits for nothing
    EXPECT_EQ(manager.WaitForDurable(nullptr, &detail), ErrorCode::OK);
}

TEST(VSegmentPureManagerTest, FindViewRequiresActiveOrDrainingLifecycle) {
    VSegmentManager manager(MakeConfig(), {MakeProfile()}, MakeCommitter());
    auto created = manager.Create("default");
    ASSERT_TRUE(created);
    const std::string vsegment_id = created.view.vsegment_id;

    EXPECT_TRUE(manager.FindView(vsegment_id, nullptr));
    VSegmentView view;
    EXPECT_TRUE(manager.FindView(vsegment_id, &view));
    EXPECT_EQ(view.checksum, created.view.checksum);

    ASSERT_EQ(manager.TransitionLifecycle(vsegment_id, Lifecycle::DRAINING),
              ErrorCode::OK);
    EXPECT_TRUE(manager.FindView(vsegment_id, &view));

    ASSERT_EQ(manager.TransitionLifecycle(vsegment_id, Lifecycle::RETIRED),
              ErrorCode::OK);
    EXPECT_FALSE(manager.FindView(vsegment_id, &view));
}

// ---------------------------------------------------------------------------
// vsegment_service.cpp
// ---------------------------------------------------------------------------

TEST(VSegmentPureServiceTest, RejectsInvalidAddPartitionArguments) {
    VSegmentService service(MakeQuotaSnapshot());
    EXPECT_EQ(service.AddPartition("", 1, MakeCommitter()),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(service.AddPartition("partition-1", 0, MakeCommitter()),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(service.AddPartition("partition-1", 1, nullptr),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(service.PartitionCount(), 0u);
    EXPECT_EQ(service.VSegmentCount(), 0u);

    // a partition that only publishes non-default profiles is not installable
    auto quota = MakeQuotaSnapshot();
    quota.default_profile = "other";
    VSegmentService other(quota);
    EXPECT_EQ(other.AddPartition("partition-1", 1, MakeCommitter()),
              ErrorCode::VSEGMENT_STATIC_QUOTA_INSUFFICIENT);
}

TEST(VSegmentPureServiceTest,
     RejectsDuplicatePartitionAndStaleRecoveredEpoch) {
    VSegmentService service(MakeQuotaSnapshot());
    ASSERT_EQ(service.AddPartition("partition-1", 5, MakeCommitter()),
              ErrorCode::OK);
    EXPECT_EQ(service.AddPartition("partition-1", 6, MakeCommitter()),
              ErrorCode::SEGMENT_ALREADY_EXISTS);
    EXPECT_EQ(service.PartitionCount(), 1u);

    // a recovered snapshot from a newer epoch must not be installed
    PartitionVSegmentSnapshot recovered;
    recovered.partition_id = "partition-1";
    recovered.route_epoch = 9;
    VSegmentService other(MakeQuotaSnapshot());
    EXPECT_EQ(other.AddPartition("partition-1", 5, MakeCommitter(), &recovered),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(other.PartitionCount(), 0u);
}

TEST(VSegmentPureServiceTest, RejectsRequestsForUnknownPartition) {
    VSegmentService service(MakeQuotaSnapshot());
    VSegmentView view;

    EXPECT_EQ(service.RemovePartition("missing", 1),
              ErrorCode::SEGMENT_NOT_FOUND);
    PartitionVSegmentSnapshot snapshot;
    EXPECT_EQ(service.SnapshotPartition("missing", &snapshot),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(service.SnapshotPartition("partition-1", nullptr),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(service.StartPut("missing", 1, "op", 64).error,
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(service.StartPutOwned("missing", "op", 64).error,
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(service.StartPutReplicasOwned("missing", {"op"}, 64).error(),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(service.AbortPut("missing", "vs-1", 1, "op"),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(service.AbortPutOwned("missing", "vs-1", "op"),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(service.CommitPut(VSegmentDescriptor{"missing", "vs-1", 0, 64}, 1,
                                "op", "object"),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(service.CommitPutOwned(
                  VSegmentDescriptor{"missing", "vs-1", 0, 64}, "op", "object"),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(service.ReleaseObject(
                  VSegmentDescriptor{"missing", "vs-1", 0, 64}, "object"),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(service.RekeyObject(
                  VSegmentDescriptor{"missing", "vs-1", 0, 64}, "a", "b"),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(service.LoadView("missing", "vs-1", &view), ErrorCode::STALE_ROUTE);
    EXPECT_EQ(service.ReconcileObjectReferences("missing", {}),
              ErrorCode::STALE_ROUTE);
    EXPECT_TRUE(service.SnapshotAllPartitions().empty());

    // descriptor validation happens before the partition lookup
    EXPECT_EQ(service.ReleaseObject(
                  VSegmentDescriptor{"partition-1", "vs-1", 0, 64}, ""),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(service.ReleaseObject(VSegmentDescriptor{"", "vs-1", 0, 64},
                                    "object"),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(service.ReleaseObject(VSegmentDescriptor{"partition-1", "", 0, 64},
                                    "object"),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(service.ReleaseObject(VSegmentDescriptor{"partition-1", "vs-1", 0, 0},
                                    "object"),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(service.RekeyObject(
                  VSegmentDescriptor{"partition-1", "vs-1", 0, 64}, "", "b"),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(service.RekeyObject(
                  VSegmentDescriptor{"partition-1", "vs-1", 0, 64}, "a", ""),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(service.RekeyObject(VSegmentDescriptor{"", "vs-1", 0, 64}, "a",
                                  "b"),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(service.RekeyObject(VSegmentDescriptor{"partition-1", "", 0, 64},
                                  "a", "b"),
              ErrorCode::INVALID_PARAMS);
}

TEST(VSegmentPureServiceTest,
     ReconcilePartitionRouteValidatesRoutesAndOwnership) {
    VSegmentService service(MakeQuotaSnapshot());
    partition::PartitionRoute route;
    route.partition_id.partition_id = "partition-1";
    route.owner_submaster_id = "submaster-a";
    route.route_epoch = 3;
    route.state = static_cast<int32_t>(partition::PartitionState::kActive);
    std::string detail;

    auto empty_partition = route;
    empty_partition.partition_id.partition_id.clear();
    EXPECT_EQ(service.ReconcilePartitionRoute(empty_partition, "submaster-a",
                                              MakeCommitter(), nullptr, &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(service.ReconcilePartitionRoute(route, "", MakeCommitter()),
              ErrorCode::INVALID_PARAMS);
    auto zero_epoch = route;
    zero_epoch.route_epoch = 0;
    EXPECT_EQ(service.ReconcilePartitionRoute(zero_epoch, "submaster-a",
                                              MakeCommitter()),
              ErrorCode::INVALID_PARAMS);
    auto unknown_state = route;
    unknown_state.state = 42;
    EXPECT_EQ(service.ReconcilePartitionRoute(unknown_state, "submaster-a",
                                              MakeCommitter(), nullptr,
                                              &detail),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail, "unknown PartitionRoute state");

    // a route owned elsewhere installs nothing
    EXPECT_EQ(service.ReconcilePartitionRoute(route, "submaster-b",
                                              MakeCommitter()),
              ErrorCode::OK);
    EXPECT_EQ(service.PartitionCount(), 0u);

    // the owner installs the partition and its initial vsegment
    EXPECT_EQ(service.ReconcilePartitionRoute(route, "submaster-a",
                                              MakeCommitter()),
              ErrorCode::OK);
    EXPECT_EQ(service.PartitionCount(), 1u);
    EXPECT_EQ(service.VSegmentCount(), 1u);

    // a newer epoch fences older writers
    auto newer = route;
    newer.route_epoch = 4;
    EXPECT_EQ(service.ReconcilePartitionRoute(newer, "submaster-a",
                                              MakeCommitter()),
              ErrorCode::OK);
    EXPECT_EQ(service.StartPut("partition-1", 3, "stale", 16).error,
              ErrorCode::STALE_ROUTE);

    // ownership moved away removes the partition; repeating it is a no-op
    auto moved = newer;
    moved.owner_submaster_id = "submaster-b";
    EXPECT_EQ(service.ReconcilePartitionRoute(moved, "submaster-a",
                                              MakeCommitter()),
              ErrorCode::OK);
    EXPECT_EQ(service.PartitionCount(), 0u);
    EXPECT_EQ(service.ReconcilePartitionRoute(moved, "submaster-a",
                                              MakeCommitter()),
              ErrorCode::OK);
}

TEST(VSegmentPureServiceTest, LoadViewRejectsInactiveVSegment) {
    VSegmentService service(MakeQuotaSnapshot());
    ASSERT_EQ(service.AddPartition("partition-1", 1, MakeCommitter()),
              ErrorCode::OK);

    VSegmentView view;
    std::string detail;
    EXPECT_EQ(service.LoadView("partition-1", "vs-missing", &view, &detail),
              ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_EQ(detail, "vsegment view is not active");
}

TEST(VSegmentPureServiceTest, RekeyObjectRenamesCommittedAllocation) {
    VSegmentService service(MakeQuotaSnapshot());
    ASSERT_EQ(service.AddPartition("partition-1", 1, MakeCommitter()),
              ErrorCode::OK);

    VSegmentPutStartResult started;
    for (int attempt = 0; attempt < 200; ++attempt) {
        started = service.StartPut("partition-1", 1, "op-1", 64);
        if (started.error != ErrorCode::VSEGMENT_CREATING) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    ASSERT_TRUE(started) << started.detail;
    ASSERT_EQ(service.CommitPut(started.replica, 1, "op-1", "object-1"),
              ErrorCode::OK);

    EXPECT_EQ(service.RekeyObject(started.replica, "object-1", "object-1"),
              ErrorCode::INVALID_PARAMS);
    ASSERT_EQ(service.RekeyObject(started.replica, "object-1", "object-2"),
              ErrorCode::OK);
    // the retired allocation id no longer resolves, and releasing an unknown
    // object stays successful
    EXPECT_EQ(service.ReleaseObject(started.replica, "object-1"), ErrorCode::OK);
    EXPECT_EQ(service.RekeyObject(started.replica, "object-2", "object-3"),
              ErrorCode::OK);
    EXPECT_EQ(service.ReleaseObject(started.replica, "object-3"), ErrorCode::OK);
}

TEST(VSegmentPureServiceTest, StartPutReplicasRejectsInvalidOperationId) {
    VSegmentService service(MakeQuotaSnapshot());
    ASSERT_EQ(service.AddPartition("partition-1", 1, MakeCommitter()),
              ErrorCode::OK);

    auto empty = service.StartPutReplicasOwned("partition-1", {}, 64);
    ASSERT_TRUE(empty.has_value());
    EXPECT_TRUE(empty->empty());

    auto invalid = service.StartPutReplicasOwned("partition-1", {"op-1", ""},
                                                 64);
    ASSERT_FALSE(invalid.has_value());
    EXPECT_EQ(invalid.error(), ErrorCode::INVALID_PARAMS);

    // the first reservation was rolled back without leaving a tombstone
    PartitionVSegmentSnapshot state;
    ASSERT_EQ(service.SnapshotPartition("partition-1", &state), ErrorCode::OK);
    ASSERT_EQ(state.vsegments.size(), 1u);
    EXPECT_TRUE(state.vsegments[0].logical_allocation.reservations.empty());
    EXPECT_TRUE(state.operation_vsegments.empty());

    auto retry = service.StartPutReplicasOwned("partition-1", {"op-1"}, 64);
    ASSERT_TRUE(retry.has_value());
    ASSERT_EQ(retry->size(), 1u);
}

TEST(VSegmentPureServiceTest,
     MetricsRefreshIntervalFallsBackToDefaultForInvalidEnvironment) {
    constexpr char kIntervalEnv[] =
        "MOONCAKE_VSEGMENT_METRICS_REFRESH_INTERVAL_MS";
    const char* invalid_values[] = {"",        "abc",       "12ms",
                                    "-5",      "18446744073709551616",
                                    "99999999999999999999"};
    for (const char* invalid : invalid_values) {
        ScopedEnv env(kIntervalEnv);
        ASSERT_EQ(setenv(kIntervalEnv, invalid, 1), 0);
        VSegmentService service(MakeQuotaSnapshot());
        ASSERT_EQ(service.AddPartition("partition-1", 1, MakeCommitter()),
                  ErrorCode::OK);
        // poison the gauges: the default 1000 ms window must throttle the
        // non-forced refresh that follows the forced one
        VSegmentGaugeValues poison;
        poison.quota_bytes = 4242;
        VSegmentMetrics::Instance().SetGauges(poison);
        service.RefreshMetrics();
        EXPECT_EQ(VSegmentMetrics::Instance().quota_bytes(), 4242u)
            << "value=" << invalid;
    }

    // an explicit zero disables throttling
    ScopedEnv env(kIntervalEnv);
    ASSERT_EQ(setenv(kIntervalEnv, "0", 1), 0);
    VSegmentService service(MakeQuotaSnapshot());
    ASSERT_EQ(service.AddPartition("partition-1", 1, MakeCommitter()),
              ErrorCode::OK);
    VSegmentGaugeValues poison;
    poison.quota_bytes = 4242;
    VSegmentMetrics::Instance().SetGauges(poison);
    service.RefreshMetrics();
    EXPECT_EQ(VSegmentMetrics::Instance().quota_bytes(), 1024u);

    VSegmentMetrics::Instance().SetGauges(VSegmentGaugeValues{});
}

}  // namespace
}  // namespace mooncake::vsegment
