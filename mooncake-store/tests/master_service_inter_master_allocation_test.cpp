// The inter-master allocation keepalive registry on the segment-owning master
// (master_service.cpp): InterMasterAllocateReplicas, InterMasterFreeReplicas,
// RetireColdAllocation, ReclaimColdAllocations and ColdAllocationGrace.
//
// The registry, the retired list and the reclaim scan are private to
// MasterService, and the test peer exposes none of them, so this suite reaches
// them through the `test::MasterServiceHATest` friend that master_service.h
// already declares. The fixture therefore carries that exact name, which means
// this file MUST be built as its own test executable and must never be compiled
// together with tests/ha/master_service_ha_test.cpp (same class, same
// namespace).
//
// Nothing here attaches a CvmController (no etcd, no supervisor, no Transfer
// Engine), so every branch that needs cvm_controller_ is out of reach: the
// CanServe gate, the tenant/owner-epoch validation, the cached cold-epoch
// comparison in allocate/free, and the whole body of the reclaim scan. The
// cases below are the controller-free ones.

#include "master_service.h"
#include "types.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace mooncake::test {

class MasterServiceHATest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        google::InitGoogleLogging("MasterServiceInterMasterAllocationTest");
        FLAGS_logtostderr = 1;
    }

    static void TearDownTestSuite() { google::ShutdownGoogleLogging(); }

    static constexpr size_t kDefaultSegmentBase = 0x300000000;
    static constexpr size_t kDefaultSegmentSize = 1024 * 1024 * 16;
    inline static const TenantId kDefaultTenant = TenantId::Default();

    // HA off: no etcd connection, no HA backend, no supervisor. The segment
    // manager and the keepalive registry are plain in-memory state.
    static MasterServiceConfig MakeConfig() {
        return MasterServiceConfig::builder().set_enable_ha(false).build();
    }

    Segment MakeSegment(std::string name = "test_segment",
                        size_t base = kDefaultSegmentBase,
                        size_t size = kDefaultSegmentSize) const {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = std::move(name);
        segment.base = base;
        segment.size = size;
        segment.te_endpoint = segment.name;
        return segment;
    }

    struct MountedSegmentContext {
        UUID segment_id;
        UUID client_id;
    };

    MountedSegmentContext PrepareSimpleSegment(
        MasterService& service, std::string name = "test_segment",
        size_t base = kDefaultSegmentBase,
        size_t size = kDefaultSegmentSize) const {
        Segment segment = MakeSegment(std::move(name), base, size);
        UUID client_id = generate_uuid();
        auto mount_result = service.MountSegment(segment, client_id);
        EXPECT_TRUE(mount_result.has_value());
        return {.segment_id = segment.id, .client_id = client_id};
    }

    // ---- keepalive registry, reached through the friend declaration ----
    // A registered token is never 0 (allocate rejects it), so 0 doubles as
    // "no entry" for the accessors below.

    static size_t KeepaliveSize(const MasterService& service) {
        return service.inter_master_keepalive_.size();
    }

    static bool HasKeepaliveEntry(const MasterService& service,
                                  const std::string& tenant_id,
                                  const std::string& key) {
        return service.inter_master_keepalive_.contains(
            TenantId(tenant_id).MakeScopedKey(key));
    }

    static uint64_t KeepaliveToken(const MasterService& service,
                                   const std::string& tenant_id,
                                   const std::string& key) {
        const auto it = service.inter_master_keepalive_.find(
            TenantId(tenant_id).MakeScopedKey(key));
        return it == service.inter_master_keepalive_.end() ? 0
                                                           : it->second.token;
    }

    static size_t KeepaliveReplicaCount(const MasterService& service,
                                        const std::string& tenant_id,
                                        const std::string& key) {
        const auto it = service.inter_master_keepalive_.find(
            TenantId(tenant_id).MakeScopedKey(key));
        return it == service.inter_master_keepalive_.end()
                   ? 0
                   : it->second.replicas.size();
    }

    static uint32_t KeepalivePartitionId(const MasterService& service,
                                         const std::string& tenant_id,
                                         const std::string& key) {
        const auto it = service.inter_master_keepalive_.find(
            TenantId(tenant_id).MakeScopedKey(key));
        return it == service.inter_master_keepalive_.end()
                   ? 0
                   : it->second.partition_id;
    }

    static uint64_t KeepaliveOwnerEpoch(const MasterService& service,
                                        const std::string& tenant_id,
                                        const std::string& key) {
        const auto it = service.inter_master_keepalive_.find(
            TenantId(tenant_id).MakeScopedKey(key));
        return it == service.inter_master_keepalive_.end()
                   ? 0
                   : it->second.owner_epoch;
    }

    // ---- retired (cold) allocations ----

    static size_t RetiredSize(const MasterService& service) {
        return service.retired_inter_master_allocations_.size();
    }

    static uint64_t RetiredColdEpoch(const MasterService& service,
                                     size_t index) {
        return service.retired_inter_master_allocations_.at(index).cold_epoch;
    }

    static size_t RetiredReplicaCount(const MasterService& service,
                                      size_t index) {
        return service.retired_inter_master_allocations_.at(index).allocation
            .replicas.size();
    }

    static size_t RetiredBytes(const MasterService& service, size_t index) {
        size_t bytes = 0;
        for (const auto& replica :
             service.retired_inter_master_allocations_.at(index).allocation
                 .replicas) {
            bytes += replica.get_memory_buffer_size();
        }
        return bytes;
    }

    static std::chrono::steady_clock::time_point RetiredReclaimAfter(
        const MasterService& service, size_t index) {
        const auto& retired =
            service.retired_inter_master_allocations_.at(index);
        return retired.reclaim_after;
    }

    // The grace window a cold allocation outlives its cold epoch for.
    static std::chrono::milliseconds ColdGrace(const MasterService& service) {
        return service.ColdAllocationGrace();
    }

#ifdef STORE_USE_ETCD
    // Moves one keepalive entry into the retired list, the way the cold-epoch
    // branches of the allocate and free paths do. False when the key holds no
    // entry.
    static bool RetireEntryForTesting(MasterService& service,
                                      const std::string& tenant_id,
                                      const std::string& key,
                                      uint64_t cold_epoch) {
        std::lock_guard<std::mutex> lock(
            service.inter_master_keepalive_mutex_);
        auto it = service.inter_master_keepalive_.find(
            TenantId(tenant_id).MakeScopedKey(key));
        if (it == service.inter_master_keepalive_.end()) {
            return false;
        }
        service.RetireColdAllocation(std::move(it->second), cold_epoch);
        service.inter_master_keepalive_.erase(it);
        return true;
    }

    // One reclaim scan, driven synchronously instead of by the slot heartbeat.
    static void ReclaimForTesting(MasterService& service) {
        service.ReclaimColdAllocations();
    }
#endif
};

// ColdAllocationGrace is compiled in every build, so it stays outside the
// etcd guard: the lease TTL (milliseconds) and the PutStart release timeout
// (seconds) are both set through the MasterService config.
TEST_F(MasterServiceHATest, ColdAllocationGraceTakesTheLargerWindow) {
    {
        // Release timeout (600 s) far above the lease TTL (50 ms).
        MasterService service(MasterServiceConfig::builder()
                                  .set_enable_ha(false)
                                  .set_default_kv_lease_ttl(50)
                                  .set_put_start_discard_timeout_sec(1)
                                  .set_put_start_release_timeout_sec(600)
                                  .build());
        EXPECT_EQ(ColdGrace(service).count(), 600 * 1000);
    }
    {
        // Lease TTL (15 min) above the release timeout (2 s).
        MasterService service(MasterServiceConfig::builder()
                                  .set_enable_ha(false)
                                  .set_default_kv_lease_ttl(15 * 60 * 1000)
                                  .set_put_start_discard_timeout_sec(1)
                                  .set_put_start_release_timeout_sec(2)
                                  .build());
        EXPECT_EQ(ColdGrace(service).count(), 15 * 60 * 1000);
    }
    {
        // Equal windows: the lease branch wins the tie.
        MasterService service(MasterServiceConfig::builder()
                                  .set_enable_ha(false)
                                  .set_default_kv_lease_ttl(2000)
                                  .set_put_start_discard_timeout_sec(1)
                                  .set_put_start_release_timeout_sec(2)
                                  .build());
        EXPECT_EQ(ColdGrace(service).count(), 2000);
    }
    {
        // Stock configuration: 10 s lease TTL against a 10 min release.
        MasterService service(MakeConfig());
        EXPECT_EQ(ColdGrace(service).count(), 600 * 1000);
    }
}

#ifdef STORE_USE_ETCD

// Every invalid input of the parameter guard, each on its own and all at once,
// leaves the registry empty.
TEST_F(MasterServiceHATest, InterMasterAllocateRejectsInvalidParams) {
    MasterService service(MakeConfig());
    PrepareSimpleSegment(service, "invalid_params_segment");
    const std::string tenant = kDefaultTenant.value();

    // Token 0 is reserved for the wildcard free.
    auto zero_token =
        service.InterMasterAllocateReplicas(tenant, "key", 1024, 1, {}, 0);
    ASSERT_FALSE(zero_token.has_value());
    EXPECT_EQ(zero_token.error(), ErrorCode::INVALID_PARAMS);

    auto empty_key =
        service.InterMasterAllocateReplicas(tenant, "", 1024, 1, {}, 1);
    ASSERT_FALSE(empty_key.has_value());
    EXPECT_EQ(empty_key.error(), ErrorCode::INVALID_PARAMS);

    auto zero_length =
        service.InterMasterAllocateReplicas(tenant, "key", 0, 1, {}, 1);
    ASSERT_FALSE(zero_length.has_value());
    EXPECT_EQ(zero_length.error(), ErrorCode::INVALID_PARAMS);

    auto zero_replicas =
        service.InterMasterAllocateReplicas(tenant, "key", 1024, 0, {}, 1);
    ASSERT_FALSE(zero_replicas.has_value());
    EXPECT_EQ(zero_replicas.error(), ErrorCode::INVALID_PARAMS);

    auto all_invalid =
        service.InterMasterAllocateReplicas(tenant, "", 0, 0, {}, 0);
    ASSERT_FALSE(all_invalid.has_value());
    EXPECT_EQ(all_invalid.error(), ErrorCode::INVALID_PARAMS);

    EXPECT_EQ(KeepaliveSize(service), 0u);
}

// No mounted segment: the local allocator manager has no name to allocate in.
TEST_F(MasterServiceHATest, InterMasterAllocateWithoutSegmentsHasNoHandle) {
    MasterService service(MakeConfig());
    const std::string tenant = kDefaultTenant.value();

    auto no_preference =
        service.InterMasterAllocateReplicas(tenant, "key", 1024, 1, {}, 1);
    ASSERT_FALSE(no_preference.has_value());
    EXPECT_EQ(no_preference.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    auto preferred = service.InterMasterAllocateReplicas(
        tenant, "key", 1024, 1, {"ghost_segment"}, 2);
    ASSERT_FALSE(preferred.has_value());
    EXPECT_EQ(preferred.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    EXPECT_EQ(KeepaliveSize(service), 0u);
}

// Strict preferred segments: a preferred name that is not mounted must not
// fall back to the mounted one.
TEST_F(MasterServiceHATest,
       InterMasterAllocateRejectsUnmountedPreferredSegment) {
    MasterService service(MakeConfig());
    PrepareSimpleSegment(service, "mounted_segment");
    const std::string tenant = kDefaultTenant.value();

    auto unmounted = service.InterMasterAllocateReplicas(
        tenant, "key", 1024, 1, {"not_mounted"}, 1);
    ASSERT_FALSE(unmounted.has_value());
    EXPECT_EQ(unmounted.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    auto several_unmounted = service.InterMasterAllocateReplicas(
        tenant, "key", 1024, 1, {"not_mounted", "also_not_mounted"}, 2);
    ASSERT_FALSE(several_unmounted.has_value());
    EXPECT_EQ(several_unmounted.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    EXPECT_EQ(KeepaliveSize(service), 0u);
}

// A mix of mounted and unmounted preferred segments allocates in the mounted
// one only, and a preferred list that cannot satisfy the replica count is
// refused instead of leaking into the excluded segment.
TEST_F(MasterServiceHATest, InterMasterAllocateHonorsMountedPreferredSegments) {
    MasterService service(MakeConfig());
    PrepareSimpleSegment(service, "preferred_a", kDefaultSegmentBase,
                         kDefaultSegmentSize);
    PrepareSimpleSegment(service, "preferred_b",
                         kDefaultSegmentBase + kDefaultSegmentSize,
                         kDefaultSegmentSize);
    const std::string tenant = kDefaultTenant.value();

    auto first = service.InterMasterAllocateReplicas(
        tenant, "key_a", 1024, 1, {"preferred_a", "not_mounted"}, 1);
    ASSERT_TRUE(first.has_value()) << toString(first.error());
    ASSERT_EQ(first->size(), 1u);
    const auto& first_buffer =
        (*first)[0].get_memory_descriptor().buffer_descriptor;
    EXPECT_EQ(first_buffer.transport_endpoint_, "preferred_a");
    EXPECT_GE(first_buffer.buffer_address_, kDefaultSegmentBase);
    EXPECT_LT(first_buffer.buffer_address_,
              kDefaultSegmentBase + kDefaultSegmentSize);

    // The unmounted name is tried first and skipped; the mounted one wins.
    auto second = service.InterMasterAllocateReplicas(
        tenant, "key_b", 1024, 1, {"not_mounted", "preferred_b"}, 2);
    ASSERT_TRUE(second.has_value()) << toString(second.error());
    ASSERT_EQ(second->size(), 1u);
    EXPECT_EQ((*second)[0].get_memory_descriptor().buffer_descriptor
                  .transport_endpoint_,
              "preferred_b");

    EXPECT_EQ(KeepaliveSize(service), 2u);
    EXPECT_TRUE(HasKeepaliveEntry(service, tenant, "key_a"));
    EXPECT_TRUE(HasKeepaliveEntry(service, tenant, "key_b"));

    // A duplicated preferred name is tried once, and the only other local
    // segment is excluded, so the second replica cannot be placed. A partial
    // allocation is not forwarded and registers nothing.
    auto duplicated = service.InterMasterAllocateReplicas(
        tenant, "key_dup", 1024, 2, {"preferred_a", "preferred_a"}, 3);
    ASSERT_FALSE(duplicated.has_value());
    EXPECT_EQ(duplicated.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_FALSE(HasKeepaliveEntry(service, tenant, "key_dup"));
    EXPECT_EQ(KeepaliveSize(service), 2u);
}

// A successful allocation returns the requested replica count and registers
// one keepalive entry that holds the real handles for that token.
TEST_F(MasterServiceHATest, InterMasterAllocateRegistersRequestedReplicas) {
    MasterService service(MakeConfig());
    PrepareSimpleSegment(service, "replica_segment_a", kDefaultSegmentBase,
                         kDefaultSegmentSize);
    PrepareSimpleSegment(service, "replica_segment_b",
                         kDefaultSegmentBase + kDefaultSegmentSize,
                         kDefaultSegmentSize);
    const std::string tenant = kDefaultTenant.value();

    auto allocated =
        service.InterMasterAllocateReplicas(tenant, "key", 1024, 2, {}, 42);
    ASSERT_TRUE(allocated.has_value()) << toString(allocated.error());
    ASSERT_EQ(allocated->size(), 2u);
    std::set<std::string> endpoints;
    for (const auto& descriptor : *allocated) {
        EXPECT_TRUE(descriptor.is_memory_replica());
        endpoints.insert(descriptor.get_memory_descriptor()
                             .buffer_descriptor.transport_endpoint_);
    }
    // Replicas of one slice land on different segments.
    const std::set<std::string> expected_endpoints{"replica_segment_a",
                                                   "replica_segment_b"};
    EXPECT_EQ(endpoints, expected_endpoints);

    EXPECT_EQ(KeepaliveSize(service), 1u);
    EXPECT_TRUE(HasKeepaliveEntry(service, tenant, "key"));
    EXPECT_EQ(KeepaliveToken(service, tenant, "key"), 42u);
    EXPECT_EQ(KeepaliveReplicaCount(service, tenant, "key"), 2u);
    // Without a controller the entry carries no partition and no owner epoch.
    EXPECT_EQ(KeepalivePartitionId(service, tenant, "key"), 0u);
    EXPECT_EQ(KeepaliveOwnerEpoch(service, tenant, "key"), 0u);

    auto freed = service.InterMasterFreeReplicas(tenant, "key", 42);
    ASSERT_TRUE(freed.has_value());
    EXPECT_TRUE(*freed);
    EXPECT_EQ(KeepaliveSize(service), 0u);
}

// A second allocation for the same scoped key replaces the first entry; the
// stale free queued for the first one must not release the newer one.
TEST_F(MasterServiceHATest, InterMasterAllocateReplacesEntryForSameScopedKey) {
    MasterService service(MakeConfig());
    PrepareSimpleSegment(service, "replace_segment");
    const std::string tenant = kDefaultTenant.value();

    ASSERT_TRUE(service.InterMasterAllocateReplicas(tenant, "key", 1024, 1, {},
                                                    1)
                    .has_value());
    EXPECT_EQ(KeepaliveToken(service, tenant, "key"), 1u);

    // The peer writes the key again: still one entry, now the newer token.
    ASSERT_TRUE(service.InterMasterAllocateReplicas(tenant, "key", 2048, 1, {},
                                                    2)
                    .has_value());
    EXPECT_EQ(KeepaliveSize(service), 1u);
    EXPECT_EQ(KeepaliveToken(service, tenant, "key"), 2u);
    EXPECT_EQ(KeepaliveReplicaCount(service, tenant, "key"), 1u);
    // No controller, so the replaced allocation is not a cold one.
    EXPECT_EQ(RetiredSize(service), 0u);

    // An owner epoch without a controller is recorded but never retired: the
    // cached cold epoch of a missing controller is 0.
    ASSERT_TRUE(service.InterMasterAllocateReplicas(tenant, "key", 1024, 1, {},
                                                    3, /*owner_epoch=*/7)
                    .has_value());
    EXPECT_EQ(KeepaliveSize(service), 1u);
    EXPECT_EQ(KeepaliveToken(service, tenant, "key"), 3u);
    EXPECT_EQ(KeepaliveOwnerEpoch(service, tenant, "key"), 7u);
    EXPECT_EQ(RetiredSize(service), 0u);

    auto stale = service.InterMasterFreeReplicas(tenant, "key", 1);
    ASSERT_TRUE(stale.has_value());
    EXPECT_FALSE(*stale);
    EXPECT_EQ(KeepaliveToken(service, tenant, "key"), 3u);

    auto current = service.InterMasterFreeReplicas(tenant, "key", 3);
    ASSERT_TRUE(current.has_value());
    EXPECT_TRUE(*current);
    EXPECT_EQ(KeepaliveSize(service), 0u);
}

// Token matching: an unknown key, a stale token, a repeated free and a wrong
// token all leave the entry alone; the current token and the zero wildcard
// release it.
TEST_F(MasterServiceHATest, InterMasterFreeOnlyReleasesTheAllocationItNames) {
    MasterService service(MakeConfig());
    PrepareSimpleSegment(service, "free_segment");
    const std::string tenant = kDefaultTenant.value();

    // An unknown key is not ours to free, with or without a token.
    auto unknown =
        service.InterMasterFreeReplicas(tenant, "never_allocated", 1);
    ASSERT_TRUE(unknown.has_value());
    EXPECT_FALSE(*unknown);
    auto unknown_wildcard =
        service.InterMasterFreeReplicas(tenant, "never_allocated", 0);
    ASSERT_TRUE(unknown_wildcard.has_value());
    EXPECT_FALSE(*unknown_wildcard);

    ASSERT_TRUE(service.InterMasterAllocateReplicas(tenant, "key", 1024, 1, {},
                                                    1)
                    .has_value());
    ASSERT_TRUE(service.InterMasterAllocateReplicas(tenant, "key", 1024, 1, {},
                                                    2)
                    .has_value());

    auto stale = service.InterMasterFreeReplicas(tenant, "key", 1);
    ASSERT_TRUE(stale.has_value());
    EXPECT_FALSE(*stale);
    EXPECT_TRUE(HasKeepaliveEntry(service, tenant, "key"));

    auto current = service.InterMasterFreeReplicas(tenant, "key", 2);
    ASSERT_TRUE(current.has_value());
    EXPECT_TRUE(*current);
    EXPECT_FALSE(HasKeepaliveEntry(service, tenant, "key"));

    // Freeing again is a no-op: the entry is gone.
    auto again = service.InterMasterFreeReplicas(tenant, "key", 2);
    ASSERT_TRUE(again.has_value());
    EXPECT_FALSE(*again);

    // Zero is the wildcard a migrated-in key uses.
    ASSERT_TRUE(service.InterMasterAllocateReplicas(tenant, "key", 1024, 1, {},
                                                    3)
                    .has_value());
    auto wildcard = service.InterMasterFreeReplicas(tenant, "key", 0);
    ASSERT_TRUE(wildcard.has_value());
    EXPECT_TRUE(*wildcard);
    EXPECT_EQ(KeepaliveSize(service), 0u);
    auto wildcard_again = service.InterMasterFreeReplicas(tenant, "key", 0);
    ASSERT_TRUE(wildcard_again.has_value());
    EXPECT_FALSE(*wildcard_again);

    // A wrong non-zero token leaves the entry alive.
    ASSERT_TRUE(service.InterMasterAllocateReplicas(tenant, "key", 1024, 1, {},
                                                    4)
                    .has_value());
    auto wrong = service.InterMasterFreeReplicas(tenant, "key", 999);
    ASSERT_TRUE(wrong.has_value());
    EXPECT_FALSE(*wrong);
    EXPECT_EQ(KeepaliveToken(service, tenant, "key"), 4u);
    auto released = service.InterMasterFreeReplicas(tenant, "key", 4);
    ASSERT_TRUE(released.has_value());
    EXPECT_TRUE(*released);
}

// The registry is keyed by scoped key, so the same key under another tenant is
// a different entry.
TEST_F(MasterServiceHATest, InterMasterFreeIsScopedToTheTenant) {
    MasterService service(MakeConfig());
    PrepareSimpleSegment(service, "tenant_segment");
    const std::string tenant_a = "inter_master_tenant_a";
    const std::string tenant_b = "inter_master_tenant_b";

    ASSERT_TRUE(service.InterMasterAllocateReplicas(tenant_a, "shared_key",
                                                    1024, 1, {}, 7)
                    .has_value());

    auto other_tenant =
        service.InterMasterFreeReplicas(tenant_b, "shared_key", 7);
    ASSERT_TRUE(other_tenant.has_value());
    EXPECT_FALSE(*other_tenant);
    auto other_tenant_wildcard =
        service.InterMasterFreeReplicas(tenant_b, "shared_key", 0);
    ASSERT_TRUE(other_tenant_wildcard.has_value());
    EXPECT_FALSE(*other_tenant_wildcard);
    EXPECT_TRUE(HasKeepaliveEntry(service, tenant_a, "shared_key"));
    EXPECT_EQ(KeepaliveSize(service), 1u);

    auto owner = service.InterMasterFreeReplicas(tenant_a, "shared_key", 7);
    ASSERT_TRUE(owner.has_value());
    EXPECT_TRUE(*owner);
    EXPECT_EQ(KeepaliveSize(service), 0u);

    // An empty tenant id resolves to the default tenant.
    const std::string default_tenant = kDefaultTenant.value();
    ASSERT_TRUE(service.InterMasterAllocateReplicas(default_tenant,
                                                    "default_key", 1024, 1,
                                                    {}, 8)
                    .has_value());
    auto empty_tenant = service.InterMasterFreeReplicas("", "default_key", 8);
    ASSERT_TRUE(empty_tenant.has_value());
    EXPECT_TRUE(*empty_tenant);
    EXPECT_EQ(KeepaliveSize(service), 0u);
}

// A failed allocation (strategy error, or fewer replicas than requested)
// neither registers nor replaces an entry.
TEST_F(MasterServiceHATest, FailedInterMasterAllocateKeepsTheExistingEntry) {
    MasterService service(MakeConfig());
    PrepareSimpleSegment(service, "failed_alloc_segment");
    const std::string tenant = kDefaultTenant.value();

    ASSERT_TRUE(service.InterMasterAllocateReplicas(tenant, "key", 1024, 1, {},
                                                    1)
                    .has_value());

    // The single mounted segment cannot serve this slice at all.
    auto oversized = service.InterMasterAllocateReplicas(
        tenant, "key", 4 * kDefaultSegmentSize, 1, {}, 2);
    ASSERT_FALSE(oversized.has_value());
    EXPECT_EQ(oversized.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    // Only one segment is mounted, so a second replica cannot be placed and
    // the partial allocation is dropped.
    auto partial =
        service.InterMasterAllocateReplicas(tenant, "key", 1024, 2, {}, 3);
    ASSERT_FALSE(partial.has_value());
    EXPECT_EQ(partial.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    EXPECT_EQ(KeepaliveSize(service), 1u);
    EXPECT_EQ(KeepaliveToken(service, tenant, "key"), 1u);
    EXPECT_EQ(KeepaliveReplicaCount(service, tenant, "key"), 1u);

    auto freed = service.InterMasterFreeReplicas(tenant, "key", 1);
    ASSERT_TRUE(freed.has_value());
    EXPECT_TRUE(*freed);
}

// Retiring a cold allocation moves it out of the registry and starts one grace
// window from the moment this allocator observes the cold epoch.
TEST_F(MasterServiceHATest, RetireColdAllocationStartsTheGraceWindow) {
    MasterService service(MakeConfig());
    PrepareSimpleSegment(service, "retire_segment");
    const std::string tenant = kDefaultTenant.value();

    ASSERT_TRUE(service.InterMasterAllocateReplicas(tenant, "key", 1024, 1, {},
                                                    1)
                    .has_value());
    ASSERT_EQ(RetiredSize(service), 0u);

    const auto grace = ColdGrace(service);
    const auto before = std::chrono::steady_clock::now();
    ASSERT_TRUE(RetireEntryForTesting(service, tenant, "key",
                                      /*cold_epoch=*/9));
    const auto after = std::chrono::steady_clock::now();

    EXPECT_EQ(KeepaliveSize(service), 0u);
    ASSERT_EQ(RetiredSize(service), 1u);
    EXPECT_EQ(RetiredColdEpoch(service, 0), 9u);
    EXPECT_EQ(RetiredReplicaCount(service, 0), 1u);
    // The handles stay alive for the whole grace window.
    EXPECT_GE(RetiredBytes(service, 0), 1024u);
    EXPECT_LE(RetiredBytes(service, 0), kDefaultSegmentSize);

    const auto reclaim_after = RetiredReclaimAfter(service, 0);
    EXPECT_TRUE(reclaim_after >= before + grace);
    EXPECT_TRUE(reclaim_after <= after + grace);

    // Retiring a key that holds no entry changes nothing.
    EXPECT_FALSE(RetireEntryForTesting(service, tenant, "key", 9));
    EXPECT_EQ(RetiredSize(service), 1u);

    // Without a controller the reclaim scan does not run at all.
    ReclaimForTesting(service);
    EXPECT_EQ(RetiredSize(service), 1u);
}

// ReclaimColdAllocations returns before touching anything when no controller
// is attached: live entries stay alive and retired ones are not due.
TEST_F(MasterServiceHATest, ReclaimWithoutControllerKeepsEveryEntry) {
    MasterService service(MakeConfig());
    PrepareSimpleSegment(service, "reclaim_segment");
    const std::string tenant = kDefaultTenant.value();

    // Nothing retired yet: the scan still returns immediately.
    ReclaimForTesting(service);
    EXPECT_EQ(RetiredSize(service), 0u);

    ASSERT_TRUE(service.InterMasterAllocateReplicas(tenant, "key", 1024, 1, {},
                                                    1)
                    .has_value());
    ReclaimForTesting(service);
    EXPECT_EQ(KeepaliveSize(service), 1u);
    EXPECT_TRUE(HasKeepaliveEntry(service, tenant, "key"));

    ASSERT_TRUE(RetireEntryForTesting(service, tenant, "key",
                                      /*cold_epoch=*/3));
    ReclaimForTesting(service);
    EXPECT_EQ(RetiredSize(service), 1u);
    EXPECT_EQ(KeepaliveSize(service), 0u);
}

#endif  // STORE_USE_ETCD

}  // namespace mooncake::test
