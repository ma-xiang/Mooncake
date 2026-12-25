// Additional in-process coverage for InterMasterRpcClient: the manual member
// table, the derived snapshot endpoints, the background loops' start/stop
// paths and the bounded broadcast-free queue. No etcd or peer RPC server is
// required (unreachable peers fail immediately).

#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <thread>
#include <vector>

#include "cvm/inter_master_rpc.h"

namespace mooncake::cvm {
namespace {

MasterRegistration MakeMember(std::string id, std::string address,
                              uint32_t snapshot_rpc_port = 0,
                              int64_t create_revision = 1) {
    MasterRegistration reg;
    reg.master_id = std::move(id);
    reg.address = std::move(address);
    reg.snapshot_rpc_port = snapshot_rpc_port;
    reg.create_revision = create_revision;
    return reg;
}

TEST(InterMasterRpcEdgesTest, StartWithNamespaceStartsLoopsAndStopJoins) {
    InterMasterRpcClient client(false);
    EXPECT_EQ(client.Start("cov-rpc-ns", "self"), ErrorCode::OK);
    EXPECT_EQ(client.Start("cov-rpc-ns", "self"), ErrorCode::OK);
    // The refresh loop touches etcd once and then waits on the condition
    // variable; Stop wakes it up so this never waits for the 5s interval.
    client.Stop();
    client.Stop();
}

TEST(InterMasterRpcEdgesTest, StopWithoutStartIsSafe) {
    InterMasterRpcClient client(true);
    client.Stop();
}

TEST(InterMasterRpcEdgesTest, UpdateMembersReusesAndRebuildsSnapshotPeers) {
    InterMasterRpcClient client(false);
    const std::vector<MasterRegistration> kMembers = {
        MakeMember("master-a", "127.0.0.1:5001", 6001),
        MakeMember("master-b", "127.0.0.1:5002"),
    };
    // Same endpoints: reuse the existing SnapshotPeerConnection objects.
    for (int i = 0; i < 4; ++i) {
        client.UpdateMembers(kMembers);
        ASSERT_EQ(client.GetMembers().size(), 2u);
    }
    // A changed dedicated port rebuilds one endpoint; dropping the port
    // switches that member back to the business endpoint.
    client.UpdateMembers({MakeMember("master-a", "127.0.0.1:5001", 6002),
                          MakeMember("master-b", "127.0.0.1:5002")});
    client.UpdateMembers({MakeMember("master-a", "127.0.0.1:5001"),
                          MakeMember("master-b", "127.0.0.1:5002")});
    ASSERT_EQ(client.GetMembers().size(), 2u);
    EXPECT_EQ(client.ResolveAddress("master-a"),
              std::optional<std::string>("127.0.0.1:5001"));
}

TEST(InterMasterRpcEdgesTest, SnapshotPortBoundariesDoNotChangeTheMemberTable) {
    InterMasterRpcClient client(false);
    client.UpdateMembers({
        MakeMember("m0", "127.0.0.1:5000", 0),
        MakeMember("m1", "127.0.0.1:5001", 1),
        MakeMember("m65535", "127.0.0.1:5002", 65535),
        MakeMember("m65536", "127.0.0.1:5003", 65536),
        MakeMember("no-colon", "host-only", 1234),
        MakeMember("leading-colon", ":1234", 1234),
    });
    EXPECT_EQ(client.GetMembers().size(), 6u);
    EXPECT_EQ(client.ResolveAddress("no-colon"),
              std::optional<std::string>("host-only"));
    EXPECT_EQ(client.ResolveAddress("leading-colon"),
              std::optional<std::string>(":1234"));
}

TEST(InterMasterRpcEdgesTest, UpdateMembersWithDuplicateIdsKeepsTheLastAddress) {
    InterMasterRpcClient client(false);
    client.UpdateMembers({MakeMember("dup", "127.0.0.1:5001"),
                          MakeMember("dup", "127.0.0.1:5002")});
    const auto members = client.GetMembers();
    ASSERT_EQ(members.size(), 1u);
    EXPECT_EQ(members[0].address, "127.0.0.1:5002");
    EXPECT_EQ(client.ResolveAddress("dup"),
              std::optional<std::string>("127.0.0.1:5002"));
}

TEST(InterMasterRpcEdgesTest, ResolveAddressIsExactAndCaseSensitive) {
    InterMasterRpcClient client(false);
    client.UpdateMembers({MakeMember("Master-A", "127.0.0.1:5001")});
    EXPECT_TRUE(client.ResolveAddress("Master-A").has_value());
    EXPECT_FALSE(client.ResolveAddress("master-a").has_value());
    EXPECT_FALSE(client.ResolveAddress("Master-A ").has_value());
    EXPECT_FALSE(client.ResolveAddress("").has_value());
}

TEST(InterMasterRpcEdgesTest, EmptyUpdateClearsEveryMember) {
    InterMasterRpcClient client(false);
    client.UpdateMembers({MakeMember("a", "127.0.0.1:5001"),
                          MakeMember("b", "127.0.0.1:5002")});
    ASSERT_EQ(client.GetMembers().size(), 2u);
    client.UpdateMembers({});
    EXPECT_TRUE(client.GetMembers().empty());
    EXPECT_FALSE(client.ResolveAddress("a").has_value());
    client.UpdateMembers({MakeMember("a", "127.0.0.1:5011")});
    EXPECT_EQ(client.ResolveAddress("a"),
              std::optional<std::string>("127.0.0.1:5011"));
}

TEST(InterMasterRpcEdgesTest, HandshakeAllSkipsSelfButAttemptsOtherPeers) {
    InterMasterRpcClient client(false);
    client.UpdateMembers({MakeMember("self", "127.0.0.1:1"),
                          MakeMember("peer", "127.0.0.1:1")});
    // Port 1 has no listener, so the single outbound handshake fails fast.
    EXPECT_EQ(client.HandshakeAll("self"), 0u);
    EXPECT_FALSE(client.Handshake("peer").has_value());
    EXPECT_FALSE(client.Handshake("unknown").has_value());
}

TEST(InterMasterRpcEdgesTest, ProbeEtcdOutageOnUnreachablePeerFailsFast) {
    InterMasterRpcClient client(true);
    const auto result = client.ProbeEtcdOutage("127.0.0.1:1", "cov", "self");
    EXPECT_FALSE(result.has_value());
}

TEST(InterMasterRpcEdgesTest, BroadcastFreeQueueIsSafeBeforeStart) {
    InterMasterRpcClient client(false);
    for (int i = 0; i < 200; ++i) {
        client.EnqueueBroadcastFree("tenant", "key-" + std::to_string(i),
                                    static_cast<uint64_t>(i));
    }
    client.Stop();
}

TEST(InterMasterRpcEdgesTest, ConcurrentUpdatesKeepTheTableConsistent) {
    InterMasterRpcClient client(false);
    std::vector<std::thread> workers;
    for (int t = 0; t < 4; ++t) {
        workers.emplace_back([&client, t] {
            for (int i = 0; i < 50; ++i) {
                client.UpdateMembers(
                    {MakeMember("m" + std::to_string(t), "127.0.0.1:500" +
                                                            std::to_string(t))});
                (void)client.GetMembers();
                (void)client.ResolveAddress("m0");
            }
        });
    }
    for (auto& worker : workers) worker.join();
    EXPECT_LE(client.GetMembers().size(), 4u);
}

}  // namespace
}  // namespace mooncake::cvm
