#pragma once

#include <algorithm>
#include <cstdint>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "cvm/cvm_types.h"

namespace mooncake {
namespace cvm {

inline uint32_t ResolvePartitionCountPolicy(uint32_t configured,
                                            uint32_t expected_submasters,
                                            uint32_t live_members,
                                            uint32_t slot_count) {
    const uint32_t base = std::max<uint32_t>(1, configured);
    const uint32_t deployed =
        expected_submasters > 0 ? expected_submasters : live_members;
    return std::min<uint32_t>(std::max(base, deployed),
                              std::max<uint32_t>(1, slot_count));
}

inline RouteTable BuildRouteTable(const std::vector<RingSlotAssign>& assigns,
                                  const std::vector<MasterRegistration>& members,
                                  uint32_t partition_count,
                                  uint32_t slot_count) {
    std::map<std::string, std::string> address_of;
    for (const auto& m : members) {
        address_of[m.master_id] = m.address.empty() ? m.master_id : m.address;
    }
    const auto resolve = [&](const std::string& id) -> std::string {
        if (id.empty()) return {};
        const auto it = address_of.find(id);
        return it != address_of.end() ? it->second : id;
    };
    RouteTable table;
    table.partition_count = partition_count;
    table.slot_count = slot_count;
    for (const auto& a : assigns) {
        if (a.rank >= partition_count) continue;
        RouteEntry e;
        e.rank = a.rank;
        e.owner_id = a.primary_id;
        e.owner_address = resolve(a.primary_id);
        e.epoch = a.epoch;
        e.state = a.state;
        if (a.migrating_to_id != a.primary_id) {
            e.migrating_to_address = resolve(a.migrating_to_id);
        }
        table.entries.push_back(std::move(e));
    }
    std::sort(table.entries.begin(), table.entries.end(),
              [](const RouteEntry& l, const RouteEntry& r) {
                  return l.rank < r.rank;
              });
    return table;
}

inline bool ShouldAcceptRouteRevision(EtcdRevisionId current,
                                      EtcdRevisionId incoming) {
    return incoming > current;
}

inline bool IsColdAllocation(uint64_t allocation_epoch, uint64_t cold_epoch) {
    return allocation_epoch != 0 && allocation_epoch < cold_epoch;
}

// A live standby gets the remainder of the takeover window to catch up.
inline bool CanStartColdTakeover(bool has_live_standby,
                                 bool takeover_window_expired) {
    return !has_live_standby || takeover_window_expired;
}

struct RebalanceMove {
    uint32_t rank{0};
    std::string donor_id;
    std::string receiver_id;
    uint64_t expected_epoch{0};
};

struct RebalanceInput {
    std::vector<RingSlotAssign> assigns;
    std::vector<MasterRegistration> members;
    std::set<uint32_t> pinned_ranks;
    std::set<std::string> eligible_receivers;
    std::map<std::string, std::string> host_of;
};

inline std::optional<RebalanceMove> PlanRebalanceStep(
    const RebalanceInput& in) {
    if (in.members.empty()) return std::nullopt;
    std::vector<MasterRegistration> ordered = in.members;
    std::sort(ordered.begin(), ordered.end(), MasterRegistrationRankLess);
    std::map<std::string, size_t> order;
    for (size_t i = 0; i < ordered.size(); ++i) {
        order[ordered[i].master_id] = i;
    }
    std::map<std::string, std::vector<const RingSlotAssign*>> owned;
    for (const auto& m : ordered) owned[m.master_id];
    for (const auto& a : in.assigns) {
        if (order.count(a.primary_id)) owned[a.primary_id].push_back(&a);
    }

    std::string donor, receiver;
    size_t donor_n = 0, receiver_n = SIZE_MAX;
    for (const auto& m : ordered) {
        const size_t n = owned[m.master_id].size();
        if (n > donor_n) {
            donor_n = n;
            donor = m.master_id;
        }
        const bool eligible = in.eligible_receivers.empty() ||
                              in.eligible_receivers.count(m.master_id);
        if (eligible && n < receiver_n) {
            receiver_n = n;
            receiver = m.master_id;
        }
    }
    if (donor.empty() || receiver.empty() || donor == receiver) {
        return std::nullopt;
    }
    if (donor_n <= 1) return std::nullopt;
    if (donor_n - receiver_n <= 1) return std::nullopt;

    const auto host = [&](const std::string& id) -> std::string {
        const auto it = in.host_of.find(id);
        return it != in.host_of.end() ? it->second : id;
    };
    const RingSlotAssign* best = nullptr;
    int best_score = -1;
    for (const RingSlotAssign* a : owned[donor]) {
        // An in-flight rank still counts toward its current owner's load.
        if (in.pinned_ranks.count(a->rank) ||
            a->state == static_cast<int32_t>(SlotState::kMigrating)) {
            continue;
        }
        int score = 0;
        if (std::find(a->standby_ids.begin(), a->standby_ids.end(),
                      receiver) != a->standby_ids.end()) {
            score += 2;
        }
        bool standby_same_host = false;
        for (const auto& sid : a->standby_ids) {
            if (sid != receiver && host(sid) == host(receiver)) {
                standby_same_host = true;
            }
        }
        if (!standby_same_host) score += 1;
        if (score > best_score ||
            (score == best_score && best && a->rank < best->rank)) {
            best = a;
            best_score = score;
        }
    }
    if (best == nullptr) return std::nullopt;
    return RebalanceMove{best->rank, donor, receiver, best->epoch};
}

}  // namespace cvm
}  // namespace mooncake
