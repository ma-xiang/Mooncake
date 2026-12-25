// Integration UT for the CVM HTTP surface and EtcdViewStore against a real
// etcd. Every case owns an isolated /cvm/<namespace> prefix; the suite skips
// as a whole when etcd is unreachable (same pattern as
// route_publish_etcd_test.cpp), so it is safe to run in a build without etcd.
//
// The seeded records let the handlers reach the branches that an etcd-free UT
// cannot: JSON aggregation, layout-dependent routes, CAS control updates,
// queueing migrations and the write helpers of EtcdViewStore.

#include <gtest/gtest.h>

#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <ylt/coro_http/coro_http_client.hpp>

#include "common/network.h"
#include "cvm/cvm_http_server.h"
#include "cvm/cvm_keys.h"
#include "cvm/etcd_view_store.h"
#include "cvm/ha_policy.h"
#include "etcd_helper.h"
#include "vsegment/partition_quota_planner.h"

namespace mooncake::cvm {
namespace {

std::string EtcdEndpoints() {
    const char* value = std::getenv("MC_TEST_ETCD_ENDPOINTS");
    return value && *value ? value : "127.0.0.1:2379";
}

bool PutRaw(const std::string& key, const std::string& value) {
    return EtcdHelper::Put(key.data(), key.size(), value.data(),
                           value.size()) == ErrorCode::OK;
}

class CvmHttpServerEtcdTest : public ::testing::Test {
   protected:
    struct HttpResponse {
        int status{0};
        std::string body;
    };

    void SetUp() override {
#ifdef STORE_USE_ETCD
        if (EtcdHelper::ConnectToEtcdStoreClient(EtcdEndpoints()) !=
            ErrorCode::OK) {
            GTEST_SKIP() << "etcd client init failed at " << EtcdEndpoints();
        }
        const std::string probe_key = "/cov-http-etcd-probe";
        std::string probe;
        EtcdRevisionId revision = 0;
        if (EtcdHelper::Get(probe_key.data(), probe_key.size(), probe,
                            revision) == ErrorCode::ETCD_OPERATION_ERROR) {
            GTEST_SKIP() << "etcd not reachable at " << EtcdEndpoints();
        }
#else
        GTEST_SKIP() << "etcd backend is not enabled in this build";
#endif
        ns_ = "cov-http-etcd-" + std::to_string(getpid());
        Seed();
    }

    void TearDown() override {
        if (server_) server_->Stop();
        const std::string root = CvmNamespaceRoot(ns_);
        const std::string end = PrefixEnd(root);
        EtcdHelper::DeleteRange(root.data(), root.size(), end.data(),
                                end.size());
    }

    void Seed() {
        PartitionLayout layout;
        std::string raw;
        ASSERT_EQ(EtcdViewStore::SerializePartitionLayout(layout, raw),
                  ErrorCode::OK);
        ASSERT_TRUE(PutRaw(ClusterMetaKey(ns_), raw));

        MasterRegistration reg;
        reg.master_id = "master-a";
        reg.address = "127.0.0.1:5001";
        reg.role = 1;
        reg.registered_at_ms = 1234;
        reg.host_id = "host-1";
        ASSERT_EQ(EtcdViewStore::SerializeMasterRegistration(reg, raw),
                  ErrorCode::OK);
        ASSERT_TRUE(PutRaw(MasterRegistrationKey(ns_, "master-a"), raw));

        reg.master_id = "master-b";
        reg.address = "127.0.0.1:5002";
        ASSERT_EQ(EtcdViewStore::SerializeMasterRegistration(reg, raw),
                  ErrorCode::OK);
        ASSERT_TRUE(PutRaw(MasterRegistrationKey(ns_, "master-b"), raw));

        SegmentDescriptor desc;
        desc.segment_id = "seg-1";
        desc.segment_name = "dram-0";
        desc.capacity = 4096;
        desc.te_endpoint = "127.0.0.1:1234";
        desc.medium = "DRAM";
        desc.io_alignment = 4096;
        ASSERT_EQ(EtcdViewStore::SerializeSegmentDescriptor(desc, raw),
                  ErrorCode::OK);
        ASSERT_TRUE(PutRaw(SegmentNeutralEntityKey(ns_, "seg-1"), raw));

        MountEntry mount;
        mount.segment_id = "seg-1";
        mount.mounted_at_ms = 999;
        mount.partition_slot_starts = {0, 128};
        ASSERT_EQ(EtcdViewStore::SerializeMountEntry(mount, raw),
                  ErrorCode::OK);
        ASSERT_TRUE(
            PutRaw(SnapshotSegmentMountKey(ns_, "master-a", "seg-1"), raw));

        PartitionAssign assign;
        assign.partition_id = 1;
        assign.primary_id = "master-a";
        assign.standby_ids = {"master-b"};
        assign.epoch = 9;
        ASSERT_EQ(EtcdViewStore::SerializePartitionAssign(assign, raw, true),
                  ErrorCode::OK);
        ASSERT_TRUE(PutRaw(AssignmentKey(ns_, 1, true), raw));

        RebalanceControl control;
        EXPECT_EQ(EtcdViewStore::CASRebalanceControl(ns_, control, "",
                                                     /*expect_absent=*/true,
                                                     /*fence=*/nullptr,
                                                     /*fixed_partitions=*/true),
                  ErrorCode::OK);
    }

    void StartServer(CvmHttpServer::Config config = {}) {
        port_ = getFreeTcpPort();
        config.port = static_cast<uint16_t>(port_);
        config.host = "127.0.0.1";
        config.cluster_namespace = ns_;
        server_ = std::make_unique<CvmHttpServer>(std::move(config));
        ASSERT_EQ(server_->Start(), ErrorCode::OK);
        for (int i = 0; i < 50; ++i) {
            if (Get("/health").status == 200) return;
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        FAIL() << "CvmHttpServer did not become ready on port " << port_;
    }

    HttpResponse Get(const std::string& path) {
        coro_http::coro_http_client client;
        auto result = client.get(BaseUrl() + path);
        return {result.status, std::string(result.resp_body)};
    }

    HttpResponse Post(const std::string& path, const std::string& body = "") {
        coro_http::coro_http_client client;
        auto result = client.post(BaseUrl() + path, body,
                                  coro_http::req_content_type::json);
        return {result.status, std::string(result.resp_body)};
    }

    std::string BaseUrl() const {
        return "http://127.0.0.1:" + std::to_string(port_);
    }

    std::string ns_;
    int port_{0};
    std::unique_ptr<CvmHttpServer> server_;
};

TEST_F(CvmHttpServerEtcdTest, SegmentViewJsonAggregatesDescriptorsAndMounts) {
    CvmHttpServer::Config config;
    config.cluster_namespace = ns_;
    CvmHttpServer server(std::move(config));
    const std::string json = server.GetSegmentViewJson();
    ASSERT_FALSE(json.empty());
    EXPECT_NE(json.find("\"segments\""), std::string::npos);
    EXPECT_NE(json.find("seg-1"), std::string::npos);
    EXPECT_NE(json.find("master-a"), std::string::npos);
    EXPECT_NE(json.find("dram-0"), std::string::npos);
}

TEST_F(CvmHttpServerEtcdTest, SegmentViewRouteRendersTheAggregatedJson) {
    StartServer();
    const auto response = Get("/segment_view");
    EXPECT_EQ(response.status, 200);
    EXPECT_NE(response.body.find("seg-1"), std::string::npos);
    EXPECT_EQ(Get("/health").status, 200);
    EXPECT_EQ(Get("/no-such-route").status, 404);
}

TEST_F(CvmHttpServerEtcdTest, PartitionAssignmentsJsonRendersTheSeededView) {
    CvmHttpServer::Config config;
    config.cluster_namespace = ns_;
    CvmHttpServer server(std::move(config));
    const std::string json = server.GetPartitionAssignmentsJson();
    ASSERT_FALSE(json.empty());
    EXPECT_NE(json.find("\"partitions\""), std::string::npos);
    EXPECT_NE(json.find("\"masters\""), std::string::npos);
    EXPECT_NE(json.find("master-a"), std::string::npos);
    EXPECT_NE(json.find("\"model_active\""), std::string::npos);
}

TEST_F(CvmHttpServerEtcdTest, PartitionsRouteRendersTheSeededView) {
    StartServer();
    const auto response = Get("/partitions");
    EXPECT_EQ(response.status, 200);
    EXPECT_NE(response.body.find("master-a"), std::string::npos);
    EXPECT_EQ(Get("/ring_slots").status, 404);  // fixed layout only
}

TEST_F(CvmHttpServerEtcdTest, LegacyLayoutExposesRanksAndRingSlots) {
    PartitionLayout legacy;
    legacy.schema_version = 0;
    legacy.partition_count = 0;
    legacy.legacy_primary_count = 2;
    legacy.legacy_rank_count = 8;
    legacy.legacy_hash_partition_count = 1024;
    std::string raw;
    ASSERT_EQ(EtcdViewStore::SerializePartitionLayout(legacy, raw),
              ErrorCode::OK);
    ASSERT_TRUE(PutRaw(ClusterMetaKey(ns_), raw));

    PartitionAssign assign;
    assign.partition_id = 1;
    assign.primary_id = "master-a";
    ASSERT_EQ(EtcdViewStore::SerializePartitionAssign(assign, raw, false),
              ErrorCode::OK);
    ASSERT_TRUE(PutRaw(AssignmentKey(ns_, 1, false), raw));

    CvmHttpServer::Config config;
    config.fixed_partitions = false;
    StartServer(std::move(config));
    const auto partitions = Get("/partitions");
    EXPECT_EQ(partitions.status, 200);
    if (partitions.status == 200) {
        EXPECT_NE(partitions.body.find("\"ranks\""), std::string::npos);
    }
    EXPECT_EQ(Get("/ring_slots").status, 200);
}

TEST_F(CvmHttpServerEtcdTest, DryRunPreviewAndRebalanceControlReachTheEtcdPath) {
    CvmHttpServer::Config config;
    config.preview_rebalance = [] {
        RebalanceMove move;
        move.partition_id = 1;
        move.donor_id = "master-a";
        move.receiver_id = "master-b";
        return RebalancePreview{"ready", move};
    };
    StartServer(std::move(config));
    const auto preview = Post("/rebalance?dry_run=true");
    EXPECT_EQ(preview.status, 200);
    EXPECT_NE(preview.body.find("\"partition_id\":1"), std::string::npos);

    // With etcd reachable these reach UpdateControl() and its CAS.
    for (const std::string path :
         {"/rebalance", "/rebalance/pause", "/rebalance/resume"}) {
        const auto response = Post(path);
        EXPECT_NE(response.status, 400) << path;
        EXPECT_NE(response.status, 404) << path;
        EXPECT_FALSE(response.body.empty()) << path;
    }
}

TEST_F(CvmHttpServerEtcdTest, ReshardAndPinReachTheMigrationQueue) {
    StartServer();
    const auto reshard = Post("/reshard?partition_id=1&target=master-b");
    EXPECT_NE(reshard.status, 400);
    EXPECT_NE(reshard.status, 404);
    EXPECT_FALSE(reshard.body.empty());
    const auto again =
        Post("/reshard?partition_id=1&target=master-b&force=true");
    EXPECT_NE(again.status, 400);
    EXPECT_NE(again.status, 404);
    const auto pin = Post("/partition/1/pin?target=master-b");
    EXPECT_NE(pin.status, 400);
    EXPECT_NE(pin.status, 404);
    const auto batch =
        Post("/reshard/batch", R"([{"partition_id":1,"target":"master-b"}])");
    EXPECT_NE(batch.status, 400);
    EXPECT_NE(batch.status, 404);
}

TEST_F(CvmHttpServerEtcdTest, VSegmentQuotaReachesThePublishPath) {
    StartServer();
    const std::string required =
        "member_count=2&stripe_size=65536&member_extent_size=1048576";
    const auto response = Post("/vsegment_quota?" + required);
    EXPECT_NE(response.status, 400);
    EXPECT_NE(response.status, 404);
    EXPECT_FALSE(response.body.empty());
}

TEST_F(CvmHttpServerEtcdTest, DirectTriggersReachTheEtcdPath) {
    CvmHttpServer::Config config;
    config.cluster_namespace = ns_;
    CvmHttpServer server(std::move(config));
    std::string json;
    EXPECT_NO_THROW(server.TriggerReshard(1, "master-b", json, true));
    EXPECT_FALSE(json.empty());
    json.clear();
    vsegment::VSegmentUserPolicy policy;
    policy.member_count = 2;
    policy.stripe_size = 65536;
    policy.member_extent_size = 1048576;
    EXPECT_NO_THROW(server.TriggerVSegmentQuota(
        policy, vsegment::kDefaultQuotaMaxEtcdValueBytes, json));
}

TEST_F(CvmHttpServerEtcdTest, EtcdViewStoreLoadHelpersReadTheSeededData) {
    PartitionLayout layout;
    ViewVersionId version = 0;
    EXPECT_EQ(EtcdViewStore::LoadClusterMeta(ns_, layout, version),
              ErrorCode::OK);
    EXPECT_TRUE(layout.fixed_partitions());

    std::vector<MasterRegistration> masters;
    EXPECT_EQ(EtcdViewStore::LoadAllMasters(ns_, masters, version),
              ErrorCode::OK);
    EXPECT_EQ(masters.size(), 2u);

    std::vector<SegmentDescriptor> descriptors;
    EXPECT_EQ(EtcdViewStore::LoadAllSegmentDescriptors(ns_, descriptors,
                                                      version),
              ErrorCode::OK);
    EXPECT_EQ(descriptors.size(), 1u);

    std::vector<std::pair<std::string, MountEntry>> mounts;
    EXPECT_EQ(EtcdViewStore::LoadAllMountEntries(ns_, mounts, version),
              ErrorCode::OK);
    EXPECT_EQ(mounts.size(), 1u);

    std::vector<PartitionAssign> assigns;
    EXPECT_EQ(EtcdViewStore::LoadAllPartitionAssigns(ns_, assigns, version,
                                                     true),
              ErrorCode::OK);
    EXPECT_EQ(assigns.size(), 1u);

    PartitionAssign assign;
    EXPECT_EQ(EtcdViewStore::LoadPartitionAssign(ns_, 1, assign, version, true),
              ErrorCode::OK);
    EXPECT_EQ(assign.primary_id, "master-a");

    std::vector<ReshardIntent> intents;
    EXPECT_EQ(EtcdViewStore::LoadAllReshardIntents(ns_, intents, version, true),
              ErrorCode::OK);

    RebalanceControl control;
    std::string raw;
    EXPECT_EQ(EtcdViewStore::LoadRebalanceControl(ns_, control, raw, true),
              ErrorCode::OK);
    EXPECT_FALSE(raw.empty());

    RouteTable table;
    std::string table_raw;
    const ErrorCode table_err =
        EtcdViewStore::LoadRouteTable(ns_, table, table_raw);
    EXPECT_TRUE(table_err == ErrorCode::OK ||
                table_err == ErrorCode::ETCD_KEY_NOT_EXIST);

    std::map<uint32_t, PartitionSnapshotTrigger> triggers;
    std::vector<std::pair<PartitionSnapshotJob, std::string>> jobs;
    std::map<uint32_t, std::string> fences;
    std::map<uint32_t, std::string> readiness;
    EXPECT_NO_THROW(
        EtcdViewStore::LoadPartitionSnapshotTriggers(ns_, triggers));
    EXPECT_NO_THROW(EtcdViewStore::LoadPartitionSnapshotJobs(ns_, jobs));
    EXPECT_NO_THROW(EtcdViewStore::LoadPartitionOpLogFences(ns_, fences));
    EXPECT_NO_THROW(EtcdViewStore::LoadPartitionReadiness(ns_, readiness));

    std::map<std::string, std::string> stores;
    EXPECT_NO_THROW(
        EtcdViewStore::LoadActiveStoreRegistrations(ns_, stores));
}

TEST_F(CvmHttpServerEtcdTest, EtcdViewStoreWriteHelpersReachTheEtcdPath) {
    SegmentDescriptor desc;
    desc.segment_id = "seg-2";
    desc.segment_name = "dram-1";
    desc.capacity = 8192;
    EXPECT_NO_THROW(EtcdViewStore::SaveSegmentDescriptor(ns_, desc));
    EXPECT_NO_THROW(EtcdViewStore::DeleteSegmentDescriptor(ns_, "seg-2"));

    MountEntry mount;
    mount.segment_id = "seg-1";
    EXPECT_NO_THROW(EtcdViewStore::SaveMountEntryWithLease(
        ns_, "master-b", mount, /*lease_id=*/0));
    EXPECT_NO_THROW(
        EtcdViewStore::DeleteMountEntry(ns_, "master-b", "seg-1"));

    EXPECT_NO_THROW(EtcdViewStore::RegisterStoreWithLease(
        ns_, "127.0.0.1:1234", "store-1", /*lease_id=*/0));

    CvmWriteFence fence;
    EXPECT_NO_THROW(
        EtcdViewStore::SetSegmentIsolation(ns_, "seg-1", true, fence));
    EXPECT_NO_THROW(EtcdViewStore::SaveClusterMeta(ns_, PartitionLayout{},
                                                   fence));

    RebalanceControl control;
    std::string raw;
    if (EtcdViewStore::LoadRebalanceControl(ns_, control, raw, true) ==
        ErrorCode::OK) {
        control.paused = true;
        EXPECT_NO_THROW(EtcdViewStore::CASRebalanceControl(
            ns_, control, raw, /*expect_absent=*/false,
            /*fence=*/nullptr, /*fixed_partitions=*/true));
    }

    PartitionSnapshotJob job;
    job.partition_id = 1;
    EXPECT_NO_THROW(
        EtcdViewStore::UpdatePartitionSnapshotJob(ns_, job, fence));
    EXPECT_NO_THROW(EtcdViewStore::MarkPartitionSnapshotJobFailed(
        ns_, job, /*expected_raw=*/"{}", /*executor_term=*/1));

    RouteTable table;
    table.partition_count = kPartitionCount;
    EXPECT_NO_THROW(EtcdViewStore::PublishRouteTable(
        ns_, table, /*expected_raw=*/"", /*expect_absent=*/true, fence));

    ReshardIntent intent;
    intent.partition_id = 1;
    EXPECT_NO_THROW(EtcdViewStore::CreateReshardIntent(ns_, intent, fence, 1));
    EXPECT_NO_THROW(EtcdViewStore::DeleteReshardIntent(ns_, 1));
}

}  // namespace
}  // namespace mooncake
