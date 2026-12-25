#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/un.h>
#include <unistd.h>

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>

#include <json/json.h>

#include "ha/submaster_watchdog.h"

namespace mooncake::watchdog {
namespace {

constexpr int kRecvTimeoutMs = 500;

std::string EncodeJson(const Json::Value& value) {
    Json::StreamWriterBuilder writer;
    writer["indentation"] = "";
    return Json::writeString(writer, value);
}

bool SendAll(int fd, const void* data, size_t size) {
    const char* p = static_cast<const char*>(data);
    while (size != 0) {
        const ssize_t n = send(fd, p, size, MSG_NOSIGNAL);
        if (n <= 0) return false;
        p += n;
        size -= static_cast<size_t>(n);
    }
    return true;
}

bool RecvAll(int fd, void* data, size_t size) {
    char* p = static_cast<char*>(data);
    while (size != 0) {
        const ssize_t n = recv(fd, p, size, 0);
        if (n <= 0) return false;
        p += n;
        size -= static_cast<size_t>(n);
    }
    return true;
}

class ScopedFd {
   public:
    explicit ScopedFd(int fd) : fd_(fd) {}
    ~ScopedFd() {
        if (fd_ >= 0) close(fd_);
    }
    ScopedFd(const ScopedFd&) = delete;
    ScopedFd& operator=(const ScopedFd&) = delete;
    int get() const { return fd_; }

   private:
    int fd_;
};

// Drives the local health socket with the same framed protocol as the
// watchdog daemon. No etcd, subprocess or external port is required.
class WatchdogHealthTest : public ::testing::Test {
   protected:
    void SetUp() override {
        char dir[] = "/tmp/mc_watchdog_health_XXXXXX";
        ASSERT_NE(mkdtemp(dir), nullptr);
        dir_ = dir;
        socket_path_ = dir_ + "/health.sock";
        ASSERT_EQ(setenv("MOONCAKE_SUBMASTER_HEALTH_SOCKET",
                         socket_path_.c_str(), 1),
                  0);
        socket_ = std::make_unique<HealthSocket>();
        ASSERT_TRUE(socket_->Start());
    }

    void TearDown() override {
        socket_.reset();
        unsetenv("MOONCAKE_SUBMASTER_HEALTH_SOCKET");
        unlink((socket_path_ + ".lock").c_str());
        unlink(socket_path_.c_str());
        rmdir(dir_.c_str());
    }

    ScopedFd Connect() {
        int fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
        EXPECT_GE(fd, 0);
        timeval timeout{kRecvTimeoutMs / 1000,
                        (kRecvTimeoutMs % 1000) * 1000};
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
        sockaddr_un address{};
        address.sun_family = AF_UNIX;
        std::strncpy(address.sun_path, socket_path_.c_str(),
                     sizeof(address.sun_path) - 1);
        EXPECT_EQ(connect(fd, reinterpret_cast<sockaddr*>(&address),
                          sizeof(address)),
                  0);
        return ScopedFd(fd);
    }

    // Returns false when the server deliberately drops a malformed request.
    bool RoundTrip(const std::string& payload, Json::Value& reply) {
        ScopedFd fd = Connect();
        if (fd.get() < 0) return false;
        uint32_t size = htonl(static_cast<uint32_t>(payload.size()));
        if (!SendAll(fd.get(), &size, sizeof(size)) ||
            !SendAll(fd.get(), payload.data(), payload.size()))
            return false;
        uint32_t reply_size = 0;
        if (!RecvAll(fd.get(), &reply_size, sizeof(reply_size))) return false;
        reply_size = ntohl(reply_size);
        if (reply_size == 0 || reply_size > 4096) return false;
        std::string body(reply_size, '\0');
        if (!RecvAll(fd.get(), body.data(), body.size())) return false;
        Json::CharReaderBuilder builder;
        std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
        return reader->parse(body.data(), body.data() + body.size(), &reply,
                             nullptr) &&
               reply.isObject();
    }

    Json::Value Probe(const std::string& nonce = "cov-nonce") {
        Json::Value request;
        request["version"] = 1;
        request["nonce"] = nonce;
        Json::Value reply;
        EXPECT_TRUE(RoundTrip(EncodeJson(request), reply));
        return reply;
    }

    std::string dir_;
    std::string socket_path_;
    std::unique_ptr<HealthSocket> socket_;
};

TEST(AdmissionKeyTest, UsesTheCvmNamespaceRoot) {
    EXPECT_EQ(AdmissionKey("ns", "master-a"),
              "/cvm/ns/watchdog/admissions/master-a");
    EXPECT_EQ(AdmissionKey("", ""), "/cvm//watchdog/admissions/");
    EXPECT_NE(AdmissionKey("ns-a", "id"), AdmissionKey("ns-b", "id"));
}

TEST_F(WatchdogHealthTest, SecondSocketCannotTakeTheLockedPath) {
    // A second socket cannot take the same path while the fixture owns it.
    HealthSocket other;
    EXPECT_FALSE(other.Start());
}

TEST_F(WatchdogHealthTest, ProbeReportsTheControllerCounters) {
    HealthSocket::ReportCvm(true, 42);
    HealthSocket::ReportCvmProgress();
    HealthSocket::ReportEtcd(true);
    HealthSocket::ReportReplay();

    const Json::Value reply = Probe();
    ASSERT_FALSE(reply.empty());
    EXPECT_EQ(reply["version"].asInt(), 1);
    EXPECT_EQ(reply["nonce"].asString(), "cov-nonce");
    EXPECT_EQ(reply["pid"].asInt(), static_cast<int>(getpid()));
    EXPECT_EQ(reply["registration"].asInt64(), 42);
    EXPECT_TRUE(reply["leader"].asBool());
    EXPECT_TRUE(reply["etcd_reachable"].asBool());
    EXPECT_EQ(reply["cvm"].asUInt64(), 2u);
    EXPECT_EQ(reply["replay"].asUInt64(), 1u);
    EXPECT_FALSE(reply["business_expected"].asBool());
}

TEST_F(WatchdogHealthTest, ProbeSubmitsAndReportsBusinessProgress) {
    auto progress = std::make_shared<WorkProgress>();
    progress->probe.store(11);
    progress->completed.store(9);
    progress->running.store(2);
    std::atomic<int> submissions{0};
    HealthSocket::SetBusinessProbe([&] { ++submissions; }, progress);
    HealthSocket::ReportEtcd(false);

    const Json::Value reply = Probe("business");
    ASSERT_FALSE(reply.empty());
    EXPECT_TRUE(reply["business_expected"].asBool());
    EXPECT_EQ(reply["business"].asUInt64(), 11u);
    EXPECT_EQ(reply["completed"].asUInt64(), 9u);
    EXPECT_EQ(reply["running"].asUInt64(), 2u);
    EXPECT_FALSE(reply["etcd_reachable"].asBool());
    EXPECT_EQ(submissions.load(), 1);

    // probe_pending is set on the first probe; the callback is not repeated.
    const Json::Value again = Probe("business-2");
    EXPECT_EQ(submissions.load(), 1);
    EXPECT_TRUE(again["business_expected"].asBool());
}

TEST_F(WatchdogHealthTest, ProbeRejectsMalformedFrames) {
    Json::Value reply;
    EXPECT_FALSE(RoundTrip("", reply));                        // zero length
    EXPECT_FALSE(RoundTrip("not-json", reply));                // invalid JSON
    EXPECT_FALSE(RoundTrip("[]", reply));                     // not an object

    Json::Value wrong_version;
    wrong_version["version"] = 2;
    wrong_version["nonce"] = "n";
    EXPECT_FALSE(RoundTrip(EncodeJson(wrong_version), reply));

    Json::Value no_nonce;
    no_nonce["version"] = 1;
    EXPECT_FALSE(RoundTrip(EncodeJson(no_nonce), reply));

    Json::Value long_nonce;
    long_nonce["version"] = 1;
    long_nonce["nonce"] = std::string(65, 'x');
    EXPECT_FALSE(RoundTrip(EncodeJson(long_nonce), reply));

    // An oversized frame is rejected before the payload is read.
    ScopedFd fd = Connect();
    uint32_t size = htonl(4097);
    ASSERT_TRUE(SendAll(fd.get(), &size, sizeof(size)));
    uint32_t reply_size = 0;
    EXPECT_FALSE(RecvAll(fd.get(), &reply_size, sizeof(reply_size)));
}

TEST_F(WatchdogHealthTest, ReportCountersAccumulateAcrossProbes) {
    // ProbeState is process-wide and earlier cases may already have reported
    // counters, so assert the delta produced by this case instead of the
    // absolute value.
    const Json::Value before = Probe("before");
    for (int i = 0; i < 5; ++i) {
        HealthSocket::ReportCvmProgress();
        HealthSocket::ReportReplay();
    }
    const Json::Value reply = Probe("after");
    EXPECT_EQ(reply["cvm"].asUInt64() - before["cvm"].asUInt64(), 5u);
    EXPECT_EQ(reply["replay"].asUInt64() - before["replay"].asUInt64(), 5u);
}

}  // namespace
}  // namespace mooncake::watchdog
