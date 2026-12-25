#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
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

// Exercises the read-only HTTP surface without an etcd cluster: every case
// below stops in the request-validation path (ParseUintParam /
// ParseUint64Param / ParseDoubleParam / JsonEscape / dry-run preview), so no
// test depends on an external service or a background refresh thread.
class CvmHttpServerApiTest : public ::testing::Test {
   protected:
    struct HttpResponse {
        int status{0};
        std::string body;
    };

    void StartServer(CvmHttpServer::Config config = {}) {
        port_ = getFreeTcpPort();
        config.port = static_cast<uint16_t>(port_);
        config.host = "127.0.0.1";
        config.cluster_namespace = "cov-http-api";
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

    HttpResponse Post(const std::string& path, const std::string& body) {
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

TEST_F(CvmHttpServerApiTest, HealthEndpointIsAlwaysAvailable) {
    StartServer();
    const auto response = Get("/health");
    EXPECT_EQ(response.status, 200);
    EXPECT_EQ(response.body, "OK");
}

TEST_F(CvmHttpServerApiTest, RebalanceDryRunRendersAPlannedMove) {
    CvmHttpServer::Config config;
    config.preview_rebalance = [] {
        RebalanceMove move;
        move.partition_id = 7;
        move.donor_id = "master-a";
        move.receiver_id = "master-b";
        move.expected_epoch = 3;
        return RebalancePreview{"ready", move};
    };
    StartServer(std::move(config));

    const auto response = Post("/rebalance?dry_run=true", "");
    ASSERT_EQ(response.status, 200);
    EXPECT_NE(response.body.find("\"partition_id\":7"), std::string::npos);
    EXPECT_NE(response.body.find("\"source\":\"master-a\""),
              std::string::npos);
    EXPECT_NE(response.body.find("\"target\":\"master-b\""),
              std::string::npos);
}

TEST_F(CvmHttpServerApiTest, RebalanceDryRunWithoutMovesRendersEmptyArray) {
    CvmHttpServer::Config config;
    config.preview_rebalance = [] {
        return RebalancePreview{"refreshing", std::nullopt};
    };
    StartServer(std::move(config));

    const auto response = Post("/rebalance?dry_run=true", "");
    EXPECT_EQ(response.status, 200);
    EXPECT_EQ(response.body, "[]");
}

TEST_F(CvmHttpServerApiTest, RebalanceDryRunWithoutCallbackStillSucceeds) {
    StartServer();
    const auto response = Post("/rebalance?dry_run=true", "");
    EXPECT_EQ(response.status, 200);
    EXPECT_EQ(response.body, "[]");
}

TEST_F(CvmHttpServerApiTest, ReshardRejectsMissingOrMalformedPartitionId) {
    StartServer();
    const std::vector<std::string> paths = {
        "/reshard",
        "/reshard?target=master-b",
        "/reshard?partition_id=&target=master-b",
        "/reshard?partition_id=abc&target=master-b",
        "/reshard?partition_id=-1&target=master-b",
        "/reshard?partition_id=1.5&target=master-b",
        "/reshard?partition_id=1%202&target=master-b",
    };
    for (const auto& path : paths) {
        const auto response = Post(path, "");
        EXPECT_EQ(response.status, 400) << path;
        EXPECT_NE(response.body.find("invalid or missing partition_id"),
                  std::string::npos)
            << path;
    }
}

TEST_F(CvmHttpServerApiTest, ReshardRejectsOutOfRangeAndOverflowingIds) {
    StartServer();
    const std::vector<std::string> paths = {
        "/reshard?partition_id=1024&target=master-b",
        "/reshard?partition_id=999999&target=master-b",
        "/reshard?partition_id=4294967295&target=master-b",
        "/reshard?partition_id=4294967296&target=master-b",
        "/reshard?partition_id=12345678901&target=master-b",
    };
    for (const auto& path : paths) {
        const auto response = Post(path, "");
        EXPECT_EQ(response.status, 400) << path;
    }
}

TEST_F(CvmHttpServerApiTest, ReshardBatchRejectsMalformedBodies) {
    StartServer();
    const std::vector<std::string> bodies = {
        "",
        "not-json",
        "{}",
        "[]",
        "[1]",
        "[\"master-b\"]",
        "[{}]",
        R"([{"partition_id":1}])",
        R"([{"partition_id":"1","target":"master-b"}])",
        R"([{"partition_id":1,"target":3}])",
        R"([{"partition_id":1,"target":"master-b","force":"yes"}])",
    };
    for (const auto& body : bodies) {
        const auto response = Post("/reshard/batch", body);
        EXPECT_EQ(response.status, 400) << body;
        EXPECT_NE(response.body.find("\"status\""), std::string::npos)
            << body;
    }
}

TEST_F(CvmHttpServerApiTest, ReshardBatchRejectsOversizedRequests) {
    StartServer();
    std::string body = "[";
    for (int i = 0; i < 1025; ++i) {
        if (i != 0) body += ",";
        // Missing "target" keeps the request in the validation branch.
        body += "{\"partition_id\":" + std::to_string(i) + "}";
    }
    body += "]";
    const auto response = Post("/reshard/batch", body);
    EXPECT_EQ(response.status, 400);
}

TEST_F(CvmHttpServerApiTest, VSegmentQuotaRequiresTheThreePolicyParameters) {
    StartServer();
    const std::vector<std::string> paths = {
        "/vsegment_quota",
        "/vsegment_quota?member_count=2",
        "/vsegment_quota?member_count=2&stripe_size=65536",
        "/vsegment_quota?member_count=abc&stripe_size=65536&member_extent_size=1048576",
        "/vsegment_quota?member_count=2&stripe_size=-1&member_extent_size=1048576",
        "/vsegment_quota?member_count=2&stripe_size=65536&member_extent_size=",
    };
    for (const auto& path : paths) {
        const auto response = Post(path, "");
        EXPECT_EQ(response.status, 400) << path;
        EXPECT_NE(response.body.find("are required"), std::string::npos)
            << path;
    }
}

TEST_F(CvmHttpServerApiTest, VSegmentQuotaRejectsMalformedOptionalParameters) {
    StartServer();
    const std::string required =
        "member_count=2&stripe_size=65536&member_extent_size=1048576";
    const std::vector<std::string> optional_bad = {
        "reserved_ratio=abc",
        "reserved_ratio=1.2.3",
        "reserved_ratio=.",
        "initial_vsegment_count=-1",
        "initial_vsegment_count=4294967296",
        "io_alignment=-1",
        "io_alignment=abc",
        "max_etcd_value_bytes=abc",
        "max_etcd_value_bytes=123456789012345678901",
    };
    for (const auto& bad : optional_bad) {
        const auto response = Post("/vsegment_quota?" + required + "&" + bad, "");
        EXPECT_EQ(response.status, 400) << bad;
        EXPECT_NE(response.body.find("invalid optional parameter"),
                  std::string::npos)
            << bad;
    }
}

TEST_F(CvmHttpServerApiTest, VSegmentQuotaAcceptsOnlySyntacticallyValidRatios) {
    StartServer();
    // A syntactically valid set of parameters reaches the publish path, so
    // only assert that malformed variants never do: they must be rejected
    // before any etcd interaction.
    const std::string required =
        "member_count=2&stripe_size=65536&member_extent_size=1048576";
    for (const std::string& ratio : {"", ".", "..", "1.2.3", "-0.5", "0.5a"}) {
        const auto response =
            Post("/vsegment_quota?" + required + "&reserved_ratio=" + ratio, "");
        if (ratio.empty()) continue;  // empty means "not supplied", valid
        EXPECT_EQ(response.status, 400) << ratio;
    }
}

TEST_F(CvmHttpServerApiTest, PartitionPinRejectsNonNumericIds) {
    StartServer();
    for (const std::string& path :
         {"/partition/abc/pin", "/partition/-1/pin",
          "/partition/4294967296/pin", "/partition//pin"}) {
        const auto response = Post(path, "");
        EXPECT_EQ(response.status, 400) << path;
    }
}

}  // namespace
}  // namespace mooncake::cvm
