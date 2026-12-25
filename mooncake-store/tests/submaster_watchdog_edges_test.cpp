// Edge cases for the watchdog health socket: startup guards, frame decoding,
// the process-wide counters and the admission-token registration path that
// fails before any etcd write when no client is initialized.

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <fcntl.h>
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

class WatchdogEdgesTest : public ::testing::Test {
   protected:
    void SetUp() override {
        char dir[] = "/tmp/mc_watchdog_edges_XXXXXX";
        ASSERT_NE(mkdtemp(dir), nullptr);
        dir_ = dir;
        socket_path_ = dir_ + "/health.sock";
        ASSERT_EQ(setenv("MOONCAKE_SUBMASTER_HEALTH_SOCKET",
                         socket_path_.c_str(), 1),
                  0);
        unsetenv("MOONCAKE_SUBMASTER_MASTER_LOCK_FD");
        socket_ = std::make_unique<HealthSocket>();
        ASSERT_TRUE(socket_->Start());
    }

    void TearDown() override {
        socket_.reset();
        unsetenv("MOONCAKE_SUBMASTER_HEALTH_SOCKET");
        unsetenv("MOONCAKE_SUBMASTER_MASTER_LOCK_FD");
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

    Json::Value Probe(const std::string& nonce = "edge-nonce") {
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

TEST(WatchdogStartGuardTest, StartWithoutSocketPathIsANoOp) {
    unsetenv("MOONCAKE_SUBMASTER_HEALTH_SOCKET");
    HealthSocket socket;
    EXPECT_TRUE(socket.Start());
}

TEST(WatchdogStartGuardTest, StartRejectsAnOverlongSocketPath) {
    const std::string long_path = "/tmp/" + std::string(200, 'x');
    ASSERT_EQ(setenv("MOONCAKE_SUBMASTER_HEALTH_SOCKET", long_path.c_str(), 1),
              0);
    HealthSocket socket;
    EXPECT_FALSE(socket.Start());
    unsetenv("MOONCAKE_SUBMASTER_HEALTH_SOCKET");
}

TEST(WatchdogStartGuardTest, StartRejectsBadInheritedLockFds) {
    char dir[] = "/tmp/mc_watchdog_fd_XXXXXX";
    ASSERT_NE(mkdtemp(dir), nullptr);
    const std::string path = std::string(dir) + "/health.sock";
    ASSERT_EQ(setenv("MOONCAKE_SUBMASTER_HEALTH_SOCKET", path.c_str(), 1), 0);
    for (const char* value : {"abc", "2", "-1", "999999"}) {
        ASSERT_EQ(setenv("MOONCAKE_SUBMASTER_MASTER_LOCK_FD", value, 1), 0);
        HealthSocket socket;
        EXPECT_FALSE(socket.Start()) << value;
    }
    unsetenv("MOONCAKE_SUBMASTER_MASTER_LOCK_FD");
    unsetenv("MOONCAKE_SUBMASTER_HEALTH_SOCKET");
    unlink((path + ".lock").c_str());
    rmdir(dir);
}

TEST(WatchdogStartGuardTest, StartRejectsAnExistingRegularFile) {
    char dir[] = "/tmp/mc_watchdog_file_XXXXXX";
    ASSERT_NE(mkdtemp(dir), nullptr);
    const std::string path = std::string(dir) + "/health.sock";
    const int fd = open(path.c_str(), O_CREAT | O_WRONLY, 0600);
    ASSERT_GE(fd, 0);
    close(fd);
    ASSERT_EQ(setenv("MOONCAKE_SUBMASTER_HEALTH_SOCKET", path.c_str(), 1), 0);
    HealthSocket socket;
    EXPECT_FALSE(socket.Start());
    unsetenv("MOONCAKE_SUBMASTER_HEALTH_SOCKET");
    unlink((path + ".lock").c_str());
    unlink(path.c_str());
    rmdir(dir);
}

TEST_F(WatchdogEdgesTest, ProbeEchoesTheNonceAndReportsEveryCounter) {
    HealthSocket::ReportCvm(true, 1234);
    HealthSocket::ReportEtcd(true);
    const Json::Value reply = Probe("echo-me");
    ASSERT_FALSE(reply.empty());
    EXPECT_EQ(reply["version"].asInt(), 1);
    EXPECT_EQ(reply["nonce"].asString(), "echo-me");
    EXPECT_EQ(reply["pid"].asInt(), static_cast<int>(getpid()));
    EXPECT_EQ(reply["registration"].asInt64(), 1234);
    EXPECT_TRUE(reply["leader"].asBool());
    EXPECT_TRUE(reply["etcd_reachable"].asBool());
    EXPECT_FALSE(reply["business_expected"].asBool());
    EXPECT_TRUE(reply.isMember("generation"));
    EXPECT_TRUE(reply.isMember("cvm"));
    EXPECT_TRUE(reply.isMember("replay"));
}

TEST_F(WatchdogEdgesTest, ProbeAcceptsTheLongestAllowedNonce) {
    const std::string nonce(64, 'n');
    const Json::Value reply = Probe(nonce);
    ASSERT_FALSE(reply.empty());
    EXPECT_EQ(reply["nonce"].asString(), nonce);
}

TEST_F(WatchdogEdgesTest, ProbeRejectsWrongFieldTypesAndMissingFields) {
    Json::Value reply;
    Json::Value wrong_version;
    wrong_version["version"] = "1";
    wrong_version["nonce"] = "n";
    EXPECT_FALSE(RoundTrip(EncodeJson(wrong_version), reply));

    Json::Value numeric_nonce;
    numeric_nonce["version"] = 1;
    numeric_nonce["nonce"] = 7;
    EXPECT_FALSE(RoundTrip(EncodeJson(numeric_nonce), reply));

    Json::Value no_version;
    no_version["nonce"] = "n";
    EXPECT_FALSE(RoundTrip(EncodeJson(no_version), reply));

    Json::Value array_root(Json::arrayValue);
    array_root.append(1);
    EXPECT_FALSE(RoundTrip(EncodeJson(array_root), reply));

    Json::Value trailing;
    trailing["version"] = 1;
    trailing["nonce"] = "n";
    EXPECT_FALSE(RoundTrip(EncodeJson(trailing) + "{}", reply));
}

TEST_F(WatchdogEdgesTest, ProbeRejectsFramesOutsideTheSizeBounds) {
    for (uint32_t size : {0u, 4097u, 100000u}) {
        ScopedFd fd = Connect();
        const uint32_t wire = htonl(size);
        ASSERT_TRUE(SendAll(fd.get(), &wire, sizeof(wire)));
        uint32_t reply_size = 0;
        EXPECT_FALSE(RecvAll(fd.get(), &reply_size, sizeof(reply_size)))
            << size;
    }
}

TEST_F(WatchdogEdgesTest, BusinessProbeIsSubmittedOnlyOnceAcrossNonces) {
    auto progress = std::make_shared<WorkProgress>();
    progress->probe.store(21);
    progress->completed.store(20);
    progress->running.store(1);
    std::atomic<int> submissions{0};
    HealthSocket::SetBusinessProbe([&] { ++submissions; }, progress);

    for (const std::string nonce : {"a", "b", "c"}) {
        const Json::Value reply = Probe(nonce);
        ASSERT_FALSE(reply.empty());
        EXPECT_TRUE(reply["business_expected"].asBool());
        EXPECT_EQ(reply["business"].asUInt64(), 21u);
        EXPECT_EQ(reply["completed"].asUInt64(), 20u);
        EXPECT_EQ(reply["running"].asUInt64(), 1u);
    }
    EXPECT_EQ(submissions.load(), 1);
}

TEST_F(WatchdogEdgesTest, BusinessProbeCanBeReplacedAndThenCleared) {
    auto first = std::make_shared<WorkProgress>();
    first->probe.store(1);
    int first_submissions = 0;
    HealthSocket::SetBusinessProbe([&] { ++first_submissions; }, first);
    EXPECT_TRUE(Probe("first")["business_expected"].asBool());

    auto second = std::make_shared<WorkProgress>();
    second->probe.store(99);
    int second_submissions = 0;
    HealthSocket::SetBusinessProbe([&] { ++second_submissions; }, second);
    const Json::Value reply = Probe("second");
    EXPECT_TRUE(reply["business_expected"].asBool());
    EXPECT_EQ(reply["business"].asUInt64(), 99u);
    EXPECT_EQ(first_submissions, 1);
    EXPECT_EQ(second_submissions, 1);

    HealthSocket::SetBusinessProbe([] {});
    EXPECT_FALSE(Probe("cleared")["business_expected"].asBool());
}

TEST_F(WatchdogEdgesTest, ReportsAreReflectedInTheNextProbe) {
    const Json::Value before = Probe("before-reports");
    HealthSocket::ReportCvm(false, -7);
    HealthSocket::ReportCvmProgress();
    HealthSocket::ReportEtcd(false);
    HealthSocket::ReportReplay();
    const Json::Value after = Probe("after-reports");
    EXPECT_EQ(after["cvm"].asUInt64() - before["cvm"].asUInt64(), 2u);
    EXPECT_EQ(after["replay"].asUInt64() - before["replay"].asUInt64(), 1u);
    EXPECT_EQ(after["registration"].asInt64(), -7);
    EXPECT_FALSE(after["leader"].asBool());
    EXPECT_FALSE(after["etcd_reachable"].asBool());
}

TEST(WatchdogAdmissionTest, AdmissionKeyVariants) {
    EXPECT_EQ(AdmissionKey("ns", "m"), "/cvm/ns/watchdog/admissions/m");
    EXPECT_EQ(AdmissionKey("ns", "m/with/slash"),
              "/cvm/ns/watchdog/admissions/m/with/slash");
    EXPECT_NE(AdmissionKey("a", "m"), AdmissionKey("b", "m"));
}

TEST(WatchdogAdmissionTest, RegisterMemberWithoutEtcdReturnsAnError) {
    int64_t revision = 0;
    const ErrorCode err = RegisterMember("cov-watchdog", "master-a",
                                         "/cvm/cov-watchdog/masters/master-a",
                                         "value", 7, revision);
    EXPECT_NE(err, ErrorCode::OK);
}

}  // namespace
}  // namespace mooncake::watchdog
