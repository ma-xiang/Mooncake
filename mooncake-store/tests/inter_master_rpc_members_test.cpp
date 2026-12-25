#include <gtest/gtest.h>

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "cvm/inter_master_rpc.h"

namespace mooncake::cvm {
namespace {

MasterRegistration MakeMember(std::string id, std::string address,
                              uint32_t snapshot_rpc_port = 0) {
    MasterRegistration reg;
    reg.master_id = std::move(id);
    reg.address = std::move(address);
    reg.snapshot_rpc_port = snapshot_rpc_port;
    return reg;
}

// All cases below stay in the in-memory member table / address resolution
// paths. Starting the refresh thread would require a live etcd, so Start("")
// exercises the manual-update mode only.
TEST(InterMasterRpcMembersTest, StartWithoutNamespaceIsRejected) {
    InterMasterRpcClient client(false);
    EXPECT_EQ(client.Start("", "self"), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(client.GetMembers().empty());
    client.Stop();
}

TEST(InterMasterRpcMembersTest, UpdateMembersFiltersInvalidRegistrations) {
    InterMasterRpcClient client(false);
    client.UpdateMembers({
        MakeMember("master-a", "127.0.0.1:5001"),
        MakeMember("", "127.0.0.1:5002"),
        MakeMember("master-empty-address", ""),
        MakeMember("master-b", "127.0.0.1:5003", 5013),
        MakeMember("master-c", "host-without-colon", 9999),
        MakeMember("master-d", "127.0.0.1:5004", 70000),
    });

    const auto members = client.GetMembers();
    // Only empty master_id / empty address are dropped. Address syntax and
    // out-of-range snapshot ports are not validated by UpdateMembers (they
    // only decide whether a dedicated snapshot endpoint is derived).
    ASSERT_EQ(members.size(), 4u);
    for (const auto& m : members) {
        EXPECT_FALSE(m.master_id.empty());
        EXPECT_FALSE(m.address.empty());
    }
    EXPECT_EQ(client.ResolveAddress("master-a"),
              std::optional<std::string>("127.0.0.1:5001"));
    EXPECT_EQ(client.ResolveAddress("master-b"),
              std::optional<std::string>("127.0.0.1:5003"));
    EXPECT_EQ(client.ResolveAddress("master-c"),
              std::optional<std::string>("host-without-colon"));
    EXPECT_EQ(client.ResolveAddress("master-d"),
              std::optional<std::string>("127.0.0.1:5004"));
    EXPECT_FALSE(client.ResolveAddress("").has_value());
    EXPECT_FALSE(client.ResolveAddress("master-empty-address").has_value());
    EXPECT_FALSE(client.ResolveAddress("unknown").has_value());
}

TEST(InterMasterRpcMembersTest, UpdateMembersDropsDisappearedMembers) {
    InterMasterRpcClient client(false);
    client.UpdateMembers({MakeMember("master-a", "127.0.0.1:5001"),
                          MakeMember("master-b", "127.0.0.1:5002")});
    ASSERT_EQ(client.GetMembers().size(), 2u);

    client.UpdateMembers({MakeMember("master-b", "127.0.0.1:5012")});
    const auto members = client.GetMembers();
    ASSERT_EQ(members.size(), 1u);
    EXPECT_EQ(members[0].master_id, "master-b");
    EXPECT_EQ(client.ResolveAddress("master-b"),
              std::optional<std::string>("127.0.0.1:5012"));
    EXPECT_FALSE(client.ResolveAddress("master-a").has_value());

    client.UpdateMembers({});
    EXPECT_TRUE(client.GetMembers().empty());
    EXPECT_FALSE(client.ResolveAddress("master-b").has_value());
}

TEST(InterMasterRpcMembersTest, RepeatedUpdatesAreStableAndIdempotent) {
    InterMasterRpcClient client(false);
    const std::vector<MasterRegistration> kMembers = {
        MakeMember("master-a", "127.0.0.1:5001", 6001),
        MakeMember("master-b", "127.0.0.1:5002"),
    };
    for (int i = 0; i < 5; ++i) {
        client.UpdateMembers(kMembers);
        ASSERT_EQ(client.GetMembers().size(), 2u);
        EXPECT_EQ(client.ResolveAddress("master-a"),
                  std::optional<std::string>("127.0.0.1:5001"));
    }
    client.UpdateMembers({MakeMember("master-a", "127.0.0.1:5001")});
    EXPECT_EQ(client.GetMembers().size(), 1u);
}

TEST(InterMasterRpcMembersTest, HandshakeOfUnknownMemberFailsWithoutRpc) {
    InterMasterRpcClient client(false);
    client.UpdateMembers({MakeMember("master-a", "127.0.0.1:5001")});
    EXPECT_FALSE(client.Handshake("unknown").has_value());
    EXPECT_FALSE(client.Handshake("").has_value());
}

TEST(InterMasterRpcMembersTest, HandshakeAllSkipsSelfAndCountsNothing) {
    InterMasterRpcClient client(false);
    EXPECT_EQ(client.HandshakeAll("self"), 0u);
    client.UpdateMembers({MakeMember("self", "127.0.0.1:5001")});
    EXPECT_EQ(client.HandshakeAll("self"), 0u);
}

TEST(InterMasterRpcMembersTest, BroadcastFreeIsDroppedWhenNotRunning) {
    InterMasterRpcClient client(false);
    for (int i = 0; i < 10; ++i) {
        client.EnqueueBroadcastFree("tenant", "key-" + std::to_string(i), i);
    }
    client.Stop();
    client.Stop();
}

}  // namespace
}  // namespace mooncake::cvm
