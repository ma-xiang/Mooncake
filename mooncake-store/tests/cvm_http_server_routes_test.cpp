// Exercises the remaining CvmHttpServer routes without an etcd cluster.
// Every request either stops in the request-validation path or reaches the
// first etcd read, which fails immediately when no client is initialized;
// both paths are deterministic and need no external service.

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <ylt/coro_http/coro_http_client.hpp>

#include "common/network.h"
#include "cvm/cvm_http_server.h"
#include "cvm/ha_policy.h"

namespace mooncake::cvm {
namespace {

class CvmHttpServerRoutesTest : public ::testing::Test {
   protected:
    struct HttpResponse {
        int status{0};
        std::string body;
    };

    void StartServer(CvmHttpServer::Config config = {}) {
        port_ = getFreeTcpPort();
        config.port = static_cast<uint16_t>(port_);
        config.host = "127.0.0.1";
        config.cluster_namespace = "cov-http-routes";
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

    int port_{0};
    std::unique_ptr<CvmHttpServer> server_;
};

TEST_F(CvmHttpServerRoutesTest, HealthAndUnknownRoute) {
    StartServer();
    EXPECT_EQ(Get("/health").status, 200);
    EXPECT_EQ(Get("/health").body, "OK");
    const auto unknown = Get("/no-such-route");
    EXPECT_EQ(unknown.status, 404);
}

TEST_F(CvmHttpServerRoutesTest, SegmentViewIsNotFoundWithoutEtcd) {
    StartServer();
    const auto response = Get("/segment_view");
    EXPECT_EQ(response.status, 404);
    EXPECT_EQ(response.body, "segment view not found");
}

TEST_F(CvmHttpServerRoutesTest, PartitionsIsUnavailableWithoutEtcd) {
    StartServer();
    const auto response = Get("/partitions");
    EXPECT_EQ(response.status, 500);
    EXPECT_NE(response.body.find("partition assignments unavailable"),
              std::string::npos);
}

TEST_F(CvmHttpServerRoutesTest, RingSlotsIsOnlyRegisteredForLegacyLayout) {
    StartServer();  // fixed_partitions defaults to true.
    EXPECT_EQ(Get("/ring_slots").status, 404);
}

TEST_F(CvmHttpServerRoutesTest, RingSlotsReadsAssignmentsForLegacyLayout) {
    CvmHttpServer::Config config;
    config.fixed_partitions = false;
    StartServer(std::move(config));
    const auto response = Get("/ring_slots");
    EXPECT_EQ(response.status, 500);
    EXPECT_NE(response.body.find("partition assignments unavailable"),
              std::string::npos);
}

TEST_F(CvmHttpServerRoutesTest, DryRunPreviewRendersOneMove) {
    CvmHttpServer::Config config;
    config.preview_rebalance = [] {
        RebalanceMove move;
        move.partition_id = 42;
        move.donor_id = "master-a";
        move.receiver_id = "master-b";
        move.expected_epoch = 9;
        return RebalancePreview{"ready", move};
    };
    StartServer(std::move(config));
    const auto response = Post("/rebalance?dry_run=true");
    ASSERT_EQ(response.status, 200);
    EXPECT_NE(response.body.find("\"partition_id\":42"), std::string::npos);
    EXPECT_NE(response.body.find("\"source\":\"master-a\""),
              std::string::npos);
    EXPECT_NE(response.body.find("\"target\":\"master-b\""),
              std::string::npos);
    // expected_epoch is not part of the preview response.
    EXPECT_EQ(response.body.find("expected_epoch"), std::string::npos);
}

TEST_F(CvmHttpServerRoutesTest, DryRunPreviewWithEmptyMoveRendersEmptyArray) {
    CvmHttpServer::Config config;
    config.preview_rebalance = [] {
        return RebalancePreview{"refreshing", std::nullopt};
    };
    StartServer(std::move(config));
    const auto response = Post("/rebalance?dry_run=true");
    EXPECT_EQ(response.status, 200);
    EXPECT_EQ(response.body, "[]");
}

TEST_F(CvmHttpServerRoutesTest, DryRunPreviewWithoutCallbackIsUnavailable) {
    StartServer();
    const auto response = Post("/rebalance?dry_run=true");
    EXPECT_EQ(response.status, 200);
    EXPECT_EQ(response.body, "[]");
}

TEST_F(CvmHttpServerRoutesTest, OnlyTheExactDryRunValueShortCircuits) {
    StartServer();
    for (const std::string path : {"/rebalance", "/rebalance?dry_run=1",
                                    "/rebalance?dry_run=TRUE",
                                    "/rebalance?dry_run=true&x=1"}) {
        const auto response = Post(path);
        // dry_run=true&x=1 still previews; the others reach UpdateControl and
        // fail at the first etcd read.
        if (path.find("true&") != std::string::npos) {
            EXPECT_EQ(response.status, 200) << path;
        } else {
            EXPECT_EQ(response.status, 500) << path;
            EXPECT_NE(response.body.find("\"status\""), std::string::npos)
                << path;
        }
    }
}

TEST_F(CvmHttpServerRoutesTest, RebalancePauseAndResumeReachTheEtcdFailure) {
    StartServer();
    for (const std::string path :
         {"/rebalance", "/rebalance/pause", "/rebalance/resume"}) {
        const auto response = Post(path);
        EXPECT_EQ(response.status, 500) << path;
        EXPECT_NE(response.body.find("\"status\""), std::string::npos) << path;
    }
}

TEST_F(CvmHttpServerRoutesTest, ReshardLegacyAliasesAreOnlyHonoredInLegacyMode) {
    StartServer();  // fixed_partitions = true: aliases are not consulted.
    EXPECT_EQ(Post("/reshard?partition=3&target=master-b").status, 400);
    EXPECT_EQ(Post("/reshard?rank=3&target=master-b").status, 400);
}

TEST_F(CvmHttpServerRoutesTest, ReshardLegacyAliasesReachTheEtcdFailure) {
    CvmHttpServer::Config config;
    config.fixed_partitions = false;
    StartServer(std::move(config));
    EXPECT_EQ(Post("/reshard?partition=3&target=master-b").status, 500);
    EXPECT_EQ(Post("/reshard?rank=4&target=master-b").status, 500);
    // partition_id still wins over the aliases when both are present.
    EXPECT_EQ(Post("/reshard?partition_id=abc&partition=3").status, 400);
    EXPECT_EQ(Post("/reshard?partition_id=20000&target=master-b").status, 400);
}

TEST_F(CvmHttpServerRoutesTest, ReshardValidIdReachesTheEtcdFailure) {
    StartServer();
    const auto response = Post("/reshard?partition_id=5&target=master-b");
    EXPECT_EQ(response.status, 500);
    EXPECT_NE(response.body.find("\"status\""), std::string::npos);
    EXPECT_EQ(response.body.find("accepted"), std::string::npos);
}

TEST_F(CvmHttpServerRoutesTest, ReshardBatchValidBodiesReachTheEtcdFailure) {
    StartServer();
    const std::vector<std::string> bodies = {
        R"([{"partition_id":1,"target":"master-b"}])",
        R"([{"partition_id":1,"target":"master-b","force":true}])",
        R"([{"partition_id":1,"target":"master-b","force":false}])",
        R"([{"partition_id":1,"target":"master-b"},{"partition_id":2,"target":"master-c"}])",
    };
    for (const auto& body : bodies) {
        const auto response = Post("/reshard/batch", body);
        EXPECT_EQ(response.status, 500) << body;
        EXPECT_NE(response.body.find("\"status\""), std::string::npos) << body;
    }
}

TEST_F(CvmHttpServerRoutesTest, ReshardBatchLegacyUsesThePartitionField) {
    CvmHttpServer::Config config;
    config.fixed_partitions = false;
    StartServer(std::move(config));
    const auto legacy =
        Post("/reshard/batch", R"([{"partition":1,"target":"master-b"}])");
    EXPECT_EQ(legacy.status, 500);
    // A legacy batch may contain up to 1024 entries.
    std::string body = "[";
    for (int i = 0; i < 1024; ++i) {
        if (i != 0) body += ",";
        body += R"({"partition":)" + std::to_string(i) +
                R"(,"target":"master-b"})";
    }
    body += "]";
    EXPECT_NE(Post("/reshard/batch", body).status, 400);
}

TEST_F(CvmHttpServerRoutesTest, PinParsesNumericIdsBeforeTheEtcdFailure) {
    StartServer();
    // The route only checks that :pid parses as uint32. The partition-count
    // range check lives in QueueMigrations(), after LoadAllMasters(), so every
    // numeric id reaches the same etcd failure when no client is initialized.
    EXPECT_EQ(Post("/partition/7/pin").status, 500);
    EXPECT_EQ(Post("/partition/0/pin?target=master-b&force=true").status, 500);
    EXPECT_EQ(Post("/partition/1024/pin?target=master-b").status, 500);
    EXPECT_EQ(Post("/partition/999999/pin?target=master-b").status, 500);
}

TEST_F(CvmHttpServerRoutesTest, PinInLegacyLayoutStillReachesTheEtcdFailure) {
    CvmHttpServer::Config config;
    config.fixed_partitions = false;
    StartServer(std::move(config));
    EXPECT_EQ(Post("/partition/1024/pin?target=master-b").status, 500);
    EXPECT_EQ(Post("/partition/16384/pin?target=master-b").status, 500);
}

TEST_F(CvmHttpServerRoutesTest, VSegmentQuotaValidRequestsReachPublishFailure) {
    StartServer();
    const std::string required =
        "member_count=2&stripe_size=65536&member_extent_size=1048576";
    const std::vector<std::string> paths = {
        "/vsegment_quota?" + required,
        "/vsegment_quota?" + required + "&reserved_ratio=0.5",
        "/vsegment_quota?" + required + "&reserved_ratio=0",
        "/vsegment_quota?" + required + "&reserved_ratio=0.999",
        "/vsegment_quota?" + required + "&initial_vsegment_count=16",
        "/vsegment_quota?" + required + "&io_alignment=4096",
        "/vsegment_quota?" + required + "&max_etcd_value_bytes=1048576",
        "/vsegment_quota?" + required + "&required_medium=ssd",
        "/vsegment_quota?" + required +
            "&reserved_ratio=0.25&initial_vsegment_count=8&io_alignment=512&max_etcd_value_bytes=33554432&required_medium=nvme",
    };
    for (const auto& path : paths) {
        const auto response = Post(path);
        EXPECT_EQ(response.status, 500) << path;
        EXPECT_NE(response.body.find("\"status\":\"error\""), std::string::npos)
            << path;
    }
}

TEST_F(CvmHttpServerRoutesTest, VSegmentQuotaRejectsOverflowingOptionalValues) {
    StartServer();
    const std::string required =
        "member_count=2&stripe_size=65536&member_extent_size=1048576";
    for (const std::string bad :
         {"initial_vsegment_count=4294967296",
          "io_alignment=184467440737095516161",
          "max_etcd_value_bytes=184467440737095516161",
          "reserved_ratio=1e309", "reserved_ratio=nan",
          "reserved_ratio=+0.5", "reserved_ratio=0.5x"}) {
        // A trailing space in a query string breaks the HTTP request line
        // before the handler runs (404), so use a trailing letter instead:
        // ParseDoubleParam rejects it with the same INVALID_PARAMS path.
        const auto response = Post("/vsegment_quota?" + required + "&" + bad);
        EXPECT_EQ(response.status, 400) << bad;
    }
}

TEST_F(CvmHttpServerRoutesTest, DirectJsonHelpersAreEmptyWithoutEtcd) {
    StartServer();
    EXPECT_TRUE(server_->GetSegmentViewJson().empty());
    EXPECT_TRUE(server_->GetPartitionAssignmentsJson().empty());
}

TEST_F(CvmHttpServerRoutesTest, DirectTriggersReturnEscapedErrors) {
    StartServer();
    std::string json;
    EXPECT_NE(server_->TriggerReshard(1, "master-b", json, true),
              ErrorCode::OK);
    EXPECT_NE(json.find("\"status\""), std::string::npos);

    vsegment::VSegmentUserPolicy policy;
    policy.member_count = 2;
    policy.stripe_size = 65536;
    policy.member_extent_size = 1048576;
    std::string quota_json;
    EXPECT_NE(server_->TriggerVSegmentQuota(
                  policy, vsegment::kDefaultQuotaMaxEtcdValueBytes, quota_json),
              ErrorCode::OK);
    EXPECT_NE(quota_json.find("\"status\":\"error\""), std::string::npos);
}

TEST(CvmHttpServerLifecycleTest, StartAndStopAreIdempotent) {
    CvmHttpServer::Config config;
    config.port = static_cast<uint16_t>(getFreeTcpPort());
    config.host = "127.0.0.1";
    config.cluster_namespace = "cov-http-lifecycle";
    CvmHttpServer server(std::move(config));
    EXPECT_EQ(server.Start(), ErrorCode::OK);
    EXPECT_EQ(server.Start(), ErrorCode::OK);
    server.Stop();
    server.Stop();
}

}  // namespace
}  // namespace mooncake::cvm
