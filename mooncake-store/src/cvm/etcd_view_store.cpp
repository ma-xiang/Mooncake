#include "cvm/etcd_view_store.h"
#include "cvm/ha_policy.h"
#include "ha/oplog/oplog_batch_types.h"

#include <sstream>
#include <utility>
#include <vector>

#include <glog/logging.h>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

#include "cvm/cvm_keys.h"
#include "etcd_helper.h"
#include "ylt/struct_json/json_reader.h"
#include "ylt/struct_json/json_writer.h"

namespace mooncake {
namespace cvm {

namespace {

// Parses the JSON array returned by EtcdHelper::GetRangeAsJson, which has the
// form [{"key":"...","value":"..."}, ...]. Also parses the optional etcd key
// create_revision field (defaults to 0), used by「先到先得」ordering
// (MasterRegistrationRankLess).
struct RangeKvWithRevision {
    std::string key;
    std::string value;
    int64_t create_revision{0};
    EtcdRevisionId mod_revision{0};
};

ErrorCode ParseRangeJson(const std::string& json,
                         std::vector<RangeKvWithRevision>& kvs) {
    Json::Value root;
    Json::CharReaderBuilder reader;
    std::string errors;
    std::istringstream stream(json);
    if (!Json::parseFromStream(reader, stream, &root, &errors) ||
        !root.isArray()) {
        LOG(ERROR) << "Failed to parse etcd range JSON: " << errors;
        return ErrorCode::INTERNAL_ERROR;
    }

    kvs.clear();
    kvs.reserve(root.size());
    for (const auto& item : root) {
        if (!item.isObject() || !item["key"].isString() ||
            !item["value"].isString()) {
            return ErrorCode::INTERNAL_ERROR;
        }
        RangeKvWithRevision kv;
        kv.key = item["key"].asString();
        kv.value = item["value"].asString();
        if (item["create_revision"].isIntegral()) {
            kv.create_revision = item["create_revision"].asInt64();
        }
        if (item["mod_revision"].isIntegral()) {
            kv.mod_revision = item["mod_revision"].asInt64();
        }
        kvs.push_back(std::move(kv));
    }
    return ErrorCode::OK;
}

}  // namespace

// ---- JSON serialization ----

ErrorCode EtcdViewStore::SerializeMasterRegistration(const MasterRegistration& reg,
                                                     std::string& out) {
    try {
        struct_json::to_json(reg, out);
    } catch (const std::exception& e) {
        LOG(ERROR) << "SerializeMasterRegistration failed: " << e.what();
        return ErrorCode::SERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::DeserializeMasterRegistration(const std::string& in,
                                                       MasterRegistration& out) {
    try {
        struct_json::from_json(out, in);
    } catch (const std::exception& e) {
        LOG(ERROR) << "DeserializeMasterRegistration failed: " << e.what();
        return ErrorCode::DESERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::SerializeRingMeta(const RingMeta& meta,
                                           std::string& out) {
    try {
        struct_json::to_json(meta, out);
    } catch (const std::exception& e) {
        LOG(ERROR) << "SerializeRingMeta failed: " << e.what();
        return ErrorCode::SERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::DeserializeRingMeta(const std::string& in,
                                             RingMeta& out) {
    try {
        struct_json::from_json(out, in);
    } catch (const std::exception& e) {
        LOG(ERROR) << "DeserializeRingMeta failed: " << e.what();
        return ErrorCode::DESERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::SerializePartitionRoute(
    const partition::PartitionRoute& route, std::string& out) {
    try {
        struct_json::to_json(route, out);
        return ErrorCode::OK;
    } catch (...) {
        return ErrorCode::SERIALIZE_FAIL;
    }
}

ErrorCode EtcdViewStore::DeserializePartitionRoute(
    const std::string& in, partition::PartitionRoute& out) {
    try {
        struct_json::from_json(out, in);
        return ErrorCode::OK;
    } catch (...) {
        return ErrorCode::DESERIALIZE_FAIL;
    }
}

ErrorCode EtcdViewStore::SavePartitionRoute(
    const std::string& ns, const partition::PartitionRoute& route) {
    if (route.partition_id.partition_id.empty() ||
        route.owner_submaster_id.empty() ||
        route.route_epoch == 0)
        return ErrorCode::INVALID_PARAMS;
    std::string value;
    auto error = SerializePartitionRoute(route, value);
    if (error != ErrorCode::OK) return error;
    const auto key =
        PartitionRouteKey(ns, route.partition_id.partition_id);
    return EtcdHelper::Put(key.data(), key.size(), value.data(), value.size());
}

ErrorCode EtcdViewStore::LoadPartitionRoute(
    const std::string& ns, const std::string& partition_id,
    partition::PartitionRoute& out, ViewVersionId& version) {
    const auto key = PartitionRouteKey(ns, partition_id);
    std::string value;
    auto error = EtcdHelper::Get(key.data(), key.size(), value, version);
    return error == ErrorCode::OK ? DeserializePartitionRoute(value, out)
                                  : error;
}

ErrorCode EtcdViewStore::CASSwitchPartitionOwner(
    const std::string& ns, const std::string& partition_id,
    uint64_t expected_epoch, const std::string& new_owner,
    partition::PartitionState state, const std::string& target,
    partition::PartitionRoute& out) {
    partition::PartitionRoute current;
    ViewVersionId version = 0;
    auto error = LoadPartitionRoute(ns, partition_id, current, version);
    if (error != ErrorCode::OK) return error;
    if (current.route_epoch != expected_epoch) return ErrorCode::STALE_ROUTE;
    std::string old_value;
    SerializePartitionRoute(current, old_value);
    out = {{partition_id}, new_owner, expected_epoch + 1,
           static_cast<int32_t>(state), target};
    std::string new_value;
    SerializePartitionRoute(out, new_value);
    const auto key = PartitionRouteKey(ns, partition_id);
    error = EtcdHelper::TxnCompareAndPut(
        {{key, EtcdHelper::TxnCompareKind::kValueEquals, old_value}},
        {{key, new_value}});
    return error == ErrorCode::ETCD_TRANSACTION_FAIL ? ErrorCode::STALE_ROUTE
                                                      : error;
}


// ---- Segment neutral entity (segments/{segment_id}) ----

ErrorCode EtcdViewStore::SerializeSegmentDescriptor(
    const SegmentDescriptor& desc, std::string& out) {
    try {
        struct_json::to_json(desc, out);
        return ErrorCode::OK;
    } catch (const std::exception& e) {
        LOG(ERROR) << "SerializeSegmentDescriptor failed: " << e.what();
        return ErrorCode::INTERNAL_ERROR;
    }
}

ErrorCode EtcdViewStore::DeserializeSegmentDescriptor(
    const std::string& in, SegmentDescriptor& out) {
    try {
        struct_json::from_json(out, in);
        return ErrorCode::OK;
    } catch (const std::exception& e) {
        LOG(ERROR) << "DeserializeSegmentDescriptor failed: " << e.what();
        return ErrorCode::INTERNAL_ERROR;
    }
}

ErrorCode EtcdViewStore::SaveSegmentDescriptor(
    const std::string& cluster_namespace, const SegmentDescriptor& desc) {
    const std::string key =
        SegmentNeutralEntityKey(cluster_namespace, desc.segment_id);
    std::string value;
    ErrorCode err = SerializeSegmentDescriptor(desc, value);
    if (err != ErrorCode::OK) {
        return err;
    }
    return EtcdHelper::Put(key.data(), key.size(), value.data(), value.size());
}

ErrorCode EtcdViewStore::DeleteSegmentDescriptor(
    const std::string& cluster_namespace, const std::string& segment_id) {
    const std::string key =
        SegmentNeutralEntityKey(cluster_namespace, segment_id);
    const std::string end = PrefixEnd(key);
    return EtcdHelper::DeleteRange(key.data(), key.size(), end.data(),
                                   end.size());
}

ErrorCode EtcdViewStore::LoadAllSegmentDescriptors(
    const std::string& cluster_namespace,
    std::vector<SegmentDescriptor>& out, ViewVersionId& version) {
    out.clear();
    const std::string prefix = SegmentNeutralEntityPrefix(cluster_namespace);
    const std::string end = PrefixEnd(prefix);
    std::string json;
    ErrorCode err = EtcdHelper::GetRangeAsJson(prefix.data(), prefix.size(),
                                               end.data(), end.size(),
                                               /*limit=*/0, json, version);
    if (err != ErrorCode::OK) {
        return err;
    }

    std::vector<RangeKvWithRevision> kvs;
    err = ParseRangeJson(json, kvs);
    if (err != ErrorCode::OK) {
        return err;
    }

    out.reserve(kvs.size());
    for (const auto& kv : kvs) {
        SegmentDescriptor desc;
        err = DeserializeSegmentDescriptor(kv.value, desc);
        if (err != ErrorCode::OK) {
            return err;
        }
        out.push_back(std::move(desc));
    }
    return ErrorCode::OK;
}

// ---- Per-master segment mount (snapshot/{id}/segments/{seg}) ----

ErrorCode EtcdViewStore::SerializeMountEntry(const MountEntry& entry,
                                             std::string& out) {
    try {
        struct_json::to_json(entry, out);
        return ErrorCode::OK;
    } catch (const std::exception& e) {
        LOG(ERROR) << "SerializeMountEntry failed: " << e.what();
        return ErrorCode::INTERNAL_ERROR;
    }
}

ErrorCode EtcdViewStore::DeserializeMountEntry(const std::string& in,
                                               MountEntry& out) {
    try {
        struct_json::from_json(out, in);
        return ErrorCode::OK;
    } catch (const std::exception& e) {
        LOG(ERROR) << "DeserializeMountEntry failed: " << e.what();
        return ErrorCode::INTERNAL_ERROR;
    }
}

ErrorCode EtcdViewStore::SaveMountEntryWithLease(
    const std::string& cluster_namespace, const std::string& master_id,
    const MountEntry& entry, EtcdLeaseId lease_id) {
    const std::string key =
        SnapshotSegmentMountKey(cluster_namespace, master_id, entry.segment_id);
    std::string value;
    ErrorCode err = SerializeMountEntry(entry, value);
    if (err != ErrorCode::OK) {
        return err;
    }
    return EtcdHelper::PutWithLease(key.data(), key.size(), value.data(),
                                    value.size(), lease_id);
}

ErrorCode EtcdViewStore::DeleteMountEntry(
    const std::string& cluster_namespace, const std::string& master_id,
    const std::string& segment_id) {
    const std::string key =
        SnapshotSegmentMountKey(cluster_namespace, master_id, segment_id);
    const std::string end = PrefixEnd(key);
    return EtcdHelper::DeleteRange(key.data(), key.size(), end.data(),
                                   end.size());
}

ErrorCode EtcdViewStore::LoadAllMountEntries(
    const std::string& cluster_namespace,
    std::vector<std::pair<std::string, MountEntry>>& out,
    ViewVersionId& version) {
    out.clear();
    const std::string prefix = SnapshotPrefix(cluster_namespace);
    const std::string end = PrefixEnd(prefix);
    std::string json;
    ErrorCode err = EtcdHelper::GetRangeAsJson(prefix.data(), prefix.size(),
                                               end.data(), end.size(),
                                               /*limit=*/0, json, version);
    if (err != ErrorCode::OK) {
        return err;
    }

    std::vector<RangeKvWithRevision> kvs;
    err = ParseRangeJson(json, kvs);
    if (err != ErrorCode::OK) {
        return err;
    }

    // key = snapshot/{master_id}/segments/{segment_id}. Skip any other
    // snapshot subkey (e.g. future reg/oplog) that may appear in the scan.
    constexpr char kSegmentsMarker[] = "/segments/";
    out.reserve(kvs.size());
    for (const auto& kv : kvs) {
        const std::size_t pos = kv.key.rfind(kSegmentsMarker);
        if (pos == std::string::npos || pos <= prefix.size()) {
            continue;
        }
        MountEntry entry;
        err = DeserializeMountEntry(kv.value, entry);
        if (err != ErrorCode::OK) {
            return err;
        }
        const std::string master_id =
            kv.key.substr(prefix.size(), pos - prefix.size());
        out.emplace_back(master_id, std::move(entry));
    }
    return ErrorCode::OK;
}

// ---- Master registration ----

ErrorCode EtcdViewStore::RegisterMaster(const std::string& cluster_namespace,
                                        const MasterRegistration& reg,
                                        EtcdLeaseId lease_id,
                                        EtcdRevisionId* registration_revision) {
    const std::string key =
        MasterRegistrationKey(cluster_namespace, reg.master_id);
    std::string value;
    ErrorCode err = SerializeMasterRegistration(reg, value);
    if (err != ErrorCode::OK) {
        return err;
    }
    EtcdRevisionId revision = 0;
    err = EtcdHelper::CreateWithLease(key.data(), key.size(), value.data(),
                                      value.size(), lease_id, revision);
    if (err == ErrorCode::OK && registration_revision) {
        *registration_revision = revision;
    }
    return err;
}

ErrorCode EtcdViewStore::UpdateMasterRole(
    const std::string& cluster_namespace, const std::string& master_id,
    MasterRole role, EtcdRevisionId registration_revision) {
    const auto key = MasterRegistrationKey(cluster_namespace, master_id);
    MasterRegistration reg;
    ViewVersionId version = 0;
    std::string existing;
    auto err = EtcdHelper::Get(key.data(), key.size(), existing, version);
    if (err != ErrorCode::OK) {
        return err;
    }
    if (version != registration_revision) {
        return ErrorCode::STALE_ROUTE;
    }
    err = DeserializeMasterRegistration(existing, reg);
    if (err != ErrorCode::OK) {
        return err;
    }
    reg.role = static_cast<int32_t>(role);
    std::string value;
    err = SerializeMasterRegistration(reg, value);
    if (err != ErrorCode::OK) {
        return err;
    }
    return EtcdHelper::TxnCompareAndPut(
        {{key,
          EtcdHelper::TxnCompareKind::kCreateRevisionEquals,
          {},
          registration_revision}},
        {{key, value, true}});
}

ErrorCode EtcdViewStore::LoadAllMasters(
    const std::string& cluster_namespace, std::vector<MasterRegistration>& out,
    ViewVersionId& version) {
    out.clear();
    const std::string prefix = MasterRegistrationPrefix(cluster_namespace);
    const std::string end = PrefixEnd(prefix);
    std::string json;
    ErrorCode err = EtcdHelper::GetRangeAsJson(prefix.data(), prefix.size(),
                                               end.data(), end.size(),
                                               /*limit=*/0, json, version);
    if (err != ErrorCode::OK) {
        return err;
    }

    std::vector<RangeKvWithRevision> kvs;
    err = ParseRangeJson(json, kvs);
    if (err != ErrorCode::OK) {
        return err;
    }

    out.reserve(kvs.size());
    for (const auto& kv : kvs) {
        MasterRegistration reg;
        err = DeserializeMasterRegistration(kv.value, reg);
        if (err != ErrorCode::OK) {
            return err;
        }
        reg.create_revision = kv.create_revision;
        out.push_back(std::move(reg));
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::SaveClusterMeta(const std::string& cluster_namespace,
                                         const RingMeta& meta,
                                         const CvmWriteFence& fence) {
    const std::string key = ClusterMetaKey(cluster_namespace);
    std::string value;
    ErrorCode err = SerializeRingMeta(meta, value);
    if (err != ErrorCode::OK) {
        return err;
    }
    std::string old;
    EtcdRevisionId mod = 0, read = 0;
    err = EtcdHelper::GetRevisioned(key, false, old, mod, read);
    if (err == ErrorCode::OK) {
        RingMeta existing;
        err = DeserializeRingMeta(old, existing);
        if (err != ErrorCode::OK || existing.slot_group_count != 0) {
            return err;
        }
    } else if (err != ErrorCode::ETCD_KEY_NOT_EXIST) {
        return err;
    }
    return EtcdHelper::TxnCompareAndPut(
        {{MasterRegistrationKey(cluster_namespace, fence.master_id),
          EtcdHelper::TxnCompareKind::kCreateRevisionEquals,
          {},
          fence.term},
         {key, EtcdHelper::TxnCompareKind::kModRevisionEquals, {}, mod}},
        {{key, value}});
}

ErrorCode EtcdViewStore::LoadClusterMeta(const std::string& cluster_namespace,
                                         RingMeta& out,
                                         ViewVersionId& version) {
    const std::string key = ClusterMetaKey(cluster_namespace);
    std::string value;
    ErrorCode err = EtcdHelper::Get(key.data(), key.size(), value, version);
    if (err != ErrorCode::OK) {
        return err;
    }
    return DeserializeRingMeta(value, out);
}

// ---- RingSlot 槽位组归属（ring_slots/{rank}）----

ErrorCode EtcdViewStore::SerializeRingSlotAssign(const RingSlotAssign& assign,
                                                  std::string& out) {
    try {
        struct_json::to_json(assign, out);
    } catch (const std::exception& e) {
        LOG(ERROR) << "SerializeRingSlotAssign failed: " << e.what();
        return ErrorCode::SERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::DeserializeRingSlotAssign(const std::string& in,
                                                   RingSlotAssign& out) {
    try {
        struct_json::from_json(out, in);
    } catch (const std::exception& e) {
        LOG(ERROR) << "DeserializeRingSlotAssign failed: " << e.what();
        return ErrorCode::DESERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

namespace {

ErrorCode StoreRingSlotAndRoute(
    const std::string& ns, const RingSlotAssign& assignment,
    std::vector<EtcdHelper::TxnCompare> compares,
    const RingSlotAssign* previous, const CvmWriteFence& fence,
    const std::vector<std::string>& delete_keys = std::vector<std::string>{},
    const std::string* cold_start_cursor = nullptr) {
    if (fence.master_id.empty() || fence.term <= 0) {
        return ErrorCode::INVALID_PARAMS;
    }
    compares.push_back({MasterRegistrationKey(ns, fence.master_id),
                        EtcdHelper::TxnCompareKind::kCreateRevisionEquals,
                        {},
                        fence.term});
    std::string assignment_value;
    auto err =
        EtcdViewStore::SerializeRingSlotAssign(assignment, assignment_value);
    if (err != ErrorCode::OK) {
        return err;
    }
    std::vector<EtcdHelper::TxnPut> puts{
        {RingSlotAssignKey(ns, assignment.rank), std::move(assignment_value)},
        {RankOpLogFenceKey(ns, assignment.rank),
         RankOpLogFenceValue(assignment.primary_id, assignment.epoch)}};
    if (cold_start_cursor) {
        compares.push_back(
            {BuildDurablePrefixKey(ns, PartitionOpLogSourceId(assignment.rank)),
             EtcdHelper::TxnCompareKind::kValueEquals, *cold_start_cursor});
        puts.push_back({BuildPartitionColdStartKey(ns, assignment.rank),
                        *cold_start_cursor});
    }
    if (previous && previous->primary_id == assignment.primary_id &&
        previous->state == assignment.state &&
        previous->migrating_to_id == assignment.migrating_to_id &&
        previous->epoch == assignment.epoch) {
        return EtcdHelper::TxnCompareAndPut(compares, puts, delete_keys);
    }

    const auto key = RouteTableKey(ns);
    std::string raw;
    EtcdRevisionId mod_revision = 0, read_revision = 0;
    err =
        EtcdHelper::GetRevisioned(key, false, raw, mod_revision, read_revision);
    RouteTable table;
    std::vector<MasterRegistration> members;
    if (err == ErrorCode::ETCD_KEY_NOT_EXIST) {
        RingMeta meta;
        ViewVersionId revision = 0;
        err = EtcdViewStore::LoadClusterMeta(ns, meta, revision);
        if (err != ErrorCode::OK) {
            return err;
        }
        std::vector<RingSlotAssign> assignments;
        err = EtcdViewStore::LoadAllRingSlotAssigns(ns, assignments, revision);
        if (err != ErrorCode::OK) {
            return err;
        }
        err = EtcdViewStore::LoadAllMasters(ns, members, revision);
        if (err != ErrorCode::OK) {
            return err;
        }
        table = BuildRouteTable(assignments, members,
                                std::max(1u, meta.slot_group_count),
                                meta.slot_count);
    } else if (err == ErrorCode::OK) {
        err = EtcdViewStore::DeserializeRouteTable(raw, table);
        if (err != ErrorCode::OK) {
            return err;
        }
    } else {
        return err;
    }
    if (assignment.rank >= table.partition_count) {
        return ErrorCode::INVALID_PARAMS;
    }

    auto entry = std::lower_bound(table.entries.begin(), table.entries.end(),
                                  assignment.rank,
                                  [](const RouteEntry& route, uint32_t rank) {
                                      return route.rank < rank;
                                  });
    const bool exists =
        entry != table.entries.end() && entry->rank == assignment.rank;
    const auto address = [&](const std::string& id,
                             bool migration) -> std::string {
        if (id.empty()) {
            return {};
        }
        if (exists && id == entry->owner_id && !entry->owner_address.empty()) {
            return entry->owner_address;
        }
        if (exists && migration && previous &&
            id == previous->migrating_to_id &&
            !entry->migrating_to_address.empty()) {
            return entry->migrating_to_address;
        }
        const auto member = std::find_if(
            members.begin(), members.end(),
            [&](const MasterRegistration& m) { return m.master_id == id; });
        if (member != members.end()) {
            return member->address.empty() ? id : member->address;
        }
        MasterRegistration registration;
        ViewVersionId revision = 0;
        std::string value;
        const auto member_key = MasterRegistrationKey(ns, id);
        if (EtcdHelper::Get(member_key.data(), member_key.size(), value,
                            revision) == ErrorCode::OK &&
            EtcdViewStore::DeserializeMasterRegistration(value, registration) ==
                ErrorCode::OK &&
            !registration.address.empty()) {
            return registration.address;
        }
        return id;
    };
    RouteEntry route{assignment.rank,
                     assignment.primary_id,
                     address(assignment.primary_id, false),
                     assignment.epoch,
                     assignment.state,
                     assignment.migrating_to_id == assignment.primary_id
                         ? std::string{}
                         : address(assignment.migrating_to_id, true)};
    if (exists) {
        *entry = std::move(route);
    } else {
        table.entries.insert(entry, std::move(route));
    }
    ++table.version;
    err = EtcdViewStore::SerializeRouteTable(table, raw);
    if (err != ErrorCode::OK) {
        return err;
    }
    compares.push_back({key,
                        EtcdHelper::TxnCompareKind::kModRevisionEquals,
                        {},
                        mod_revision});
    puts.push_back({key, std::move(raw)});
    return EtcdHelper::TxnCompareAndPut(compares, puts, delete_keys);
}

}  // namespace

ErrorCode EtcdViewStore::CreateRingSlotAssign(
    const std::string& cluster_namespace, const RingSlotAssign& assign,
    const CvmWriteFence& fence) {
    if (assign.primary_id.empty() || assign.epoch == 0) {
        return ErrorCode::INVALID_PARAMS;
    }
    const auto key = RingSlotAssignKey(cluster_namespace, assign.rank);
    return StoreRingSlotAndRoute(
        cluster_namespace, assign,
        {{key, EtcdHelper::TxnCompareKind::kKeyNotExists}}, nullptr, fence);
}

ErrorCode EtcdViewStore::LoadRingSlotAssign(
    const std::string& cluster_namespace, uint32_t rank, RingSlotAssign& out,
    ViewVersionId& version) {
    const std::string key = RingSlotAssignKey(cluster_namespace, rank);
    std::string value;
    ErrorCode err = EtcdHelper::Get(key.data(), key.size(), value, version);
    if (err != ErrorCode::OK) {
        return err;
    }
    err = DeserializeRingSlotAssign(value, out);
    if (err != ErrorCode::OK) {
        return err;
    }
    if (out.rank != rank) {
        LOG(ERROR) << "ring_slots value rank=" << out.rank
                   << " mismatches key rank=" << rank << ", etcd corrupted";
        return ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::LoadAllRingSlotAssigns(
    const std::string& cluster_namespace,
    std::vector<RingSlotAssign>& out, ViewVersionId& version) {
    out.clear();
    const std::string prefix = RingSlotAssignPrefix(cluster_namespace);
    const std::string end = PrefixEnd(prefix);
    std::string json;
    ErrorCode err = EtcdHelper::GetRangeAsJson(prefix.data(), prefix.size(),
                                               end.data(), end.size(),
                                               /*limit=*/0, json, version);
    if (err != ErrorCode::OK) {
        return err;
    }

    std::vector<RangeKvWithRevision> kvs;
    err = ParseRangeJson(json, kvs);
    if (err != ErrorCode::OK) {
        return err;
    }

    out.reserve(kvs.size());
    for (const auto& kv : kvs) {
        RingSlotAssign assign;
        err = DeserializeRingSlotAssign(kv.value, assign);
        if (err != ErrorCode::OK) {
            return err;
        }
        uint32_t key_rank = 0;
        if (!ParseRankFromRingSlotKey(kv.key, prefix, key_rank) ||
            key_rank != assign.rank) {
            LOG(ERROR) << "ring_slots key '" << kv.key << "' rank mismatch, "
                       << "etcd corrupted";
            return ErrorCode::INTERNAL_ERROR;
        }
        assign.mod_revision = kv.mod_revision;
        out.push_back(std::move(assign));
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::CASSwitchRingSlotOwner(
    const std::string& cluster_namespace, const RingSlotAssign& current,
    const std::string& new_primary_id, SlotState new_state,
    const std::string& migrating_to_id, RingSlotAssign& out,
    const std::vector<std::string>* new_standby_ids, const CvmWriteFence& fence,
    const std::string& recovery_source_id, bool clear_intent,
    const std::string* cold_start_cursor) {
    if (new_primary_id.empty() || current.mod_revision <= 0) {
        return ErrorCode::INVALID_PARAMS;
    }

    const auto rank = current.rank;
    const auto key = RingSlotAssignKey(cluster_namespace, rank);
    out = current;
    out.primary_id = new_primary_id;
    out.state = static_cast<int32_t>(new_state);
    out.migrating_to_id = migrating_to_id;
    out.recovery_source_id = recovery_source_id;
    out.epoch =
        current.epoch +
        (current.primary_id != out.primary_id || cold_start_cursor ? 1 : 0);
    if (cold_start_cursor) {
        out.cold_epoch = out.epoch;
    }
    if (new_standby_ids != nullptr) {
        out.standby_ids = *new_standby_ids;
    }

    std::vector<std::string> remove_keys;
    if (clear_intent) {
        remove_keys = {ReshardIntentKey(cluster_namespace, rank),
                       RankReadyKey(cluster_namespace, rank)};
    }
    const auto err =
        StoreRingSlotAndRoute(cluster_namespace, out,
                              {{key,
                                EtcdHelper::TxnCompareKind::kModRevisionEquals,
                                {},
                                current.mod_revision}},
                              &current, fence, remove_keys, cold_start_cursor);
    return err == ErrorCode::ETCD_TRANSACTION_FAIL ? ErrorCode::STALE_ROUTE
                                                    : err;
}

ErrorCode EtcdViewStore::WatchMasters(const std::string& cluster_namespace,
                                      ViewVersionId start_revision, void* ctx,
                                      WatchCallback cb) {
    const std::string prefix = MasterRegistrationPrefix(cluster_namespace);
    return EtcdHelper::WatchWithPrefixFromRevision(prefix.data(), prefix.size(),
                                                   start_revision, ctx, cb);
}

ErrorCode EtcdViewStore::StopWatchMasters(
    const std::string& cluster_namespace, int timeout_ms) {
    const auto prefix = MasterRegistrationPrefix(cluster_namespace);
    return EtcdHelper::StopWatchWithPrefix(prefix, timeout_ms);
}

// ---- RingSlot ownership watch ----

ErrorCode EtcdViewStore::WatchRingSlots(const std::string& cluster_namespace,
                                       ViewVersionId start_revision,
                                       void* ctx, WatchCallback cb) {
    const std::string prefix = RingSlotAssignPrefix(cluster_namespace);
    return EtcdHelper::WatchWithPrefixFromRevision(prefix.data(), prefix.size(),
                                                   start_revision, ctx, cb,
                                                   /*event_revision=*/true);
}

ErrorCode EtcdViewStore::StopWatchRingSlots(
    const std::string& cluster_namespace, int timeout_ms) {
    const auto prefix = RingSlotAssignPrefix(cluster_namespace);
    return EtcdHelper::StopWatchWithPrefix(prefix, timeout_ms);
}

ErrorCode EtcdViewStore::SerializeRouteTable(const RouteTable& table,
                                             std::string& out) {
    try {
        struct_json::to_json(table, out);
    } catch (const std::exception& e) {
        LOG(ERROR) << "SerializeRouteTable failed: " << e.what();
        return ErrorCode::SERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::DeserializeRouteTable(const std::string& in,
                                               RouteTable& out) {
    try {
        struct_json::from_json(out, in);
    } catch (const std::exception& e) {
        LOG(ERROR) << "DeserializeRouteTable failed: " << e.what();
        return ErrorCode::DESERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::LoadRouteTable(const std::string& cluster_namespace,
                                        RouteTable& out, std::string& raw) {
    const std::string key = RouteTableKey(cluster_namespace);
    EtcdRevisionId create_revision = 0;
    ErrorCode err = EtcdHelper::Get(key.data(), key.size(), raw,
                                    create_revision);
    if (err != ErrorCode::OK) {
        raw.clear();
        return err;
    }
    return DeserializeRouteTable(raw, out);
}

ErrorCode EtcdViewStore::PublishRouteTable(
    const std::string& cluster_namespace, const RouteTable& table,
    const std::string& expected_raw, bool expect_absent,
    const std::string& leader_key, EtcdRevisionId leader_create_revision) {
    std::string value;
    ErrorCode err = SerializeRouteTable(table, value);
    if (err != ErrorCode::OK) {
        return err;
    }
    const std::string key = RouteTableKey(cluster_namespace);
    std::vector<EtcdHelper::TxnCompare> compares;
    if (!leader_key.empty()) {
        compares.push_back({leader_key,
                            EtcdHelper::TxnCompareKind::kCreateRevisionEquals,
                            "", leader_create_revision});
    }
    if (expect_absent) {
        compares.push_back(
            {key, EtcdHelper::TxnCompareKind::kKeyNotExists, "", 0});
    } else {
        compares.push_back(
            {key, EtcdHelper::TxnCompareKind::kValueEquals, expected_raw, 0});
    }
    return EtcdHelper::TxnCompareAndPut(compares, {{key, value}});
}

ErrorCode EtcdViewStore::WatchRouteTable(const std::string& cluster_namespace,
                                         ViewVersionId start_revision,
                                         void* ctx, WatchCallback cb) {
    const std::string key = RouteTableKey(cluster_namespace);
    return EtcdHelper::WatchWithPrefixFromRevision(key.data(), key.size(),
                                                   start_revision, ctx, cb);
}

ErrorCode EtcdViewStore::CancelWatchRouteTable(
    const std::string& cluster_namespace) {
    const std::string key = RouteTableKey(cluster_namespace);
    return EtcdHelper::CancelWatchWithPrefix(key.data(), key.size());
}

ErrorCode EtcdViewStore::WaitWatchRouteTableStopped(
    const std::string& cluster_namespace, int timeout_ms) {
    const std::string key = RouteTableKey(cluster_namespace);
    return EtcdHelper::WaitWatchWithPrefixStopped(key.data(), key.size(),
                                                  timeout_ms);
}

ErrorCode EtcdViewStore::LoadRankSnapshotJobs(
    const std::string& cluster_namespace,
    std::vector<std::pair<RankSnapshotJob, std::string>>& jobs) {
    jobs.clear();
    const auto prefix = RankSnapshotJobPrefix(cluster_namespace);
    const auto end = PrefixEnd(prefix);
    std::string json;
    EtcdRevisionId revision = 0;
    auto err =
        EtcdHelper::GetRangeAsJson(prefix.data(), prefix.size(), end.data(),
                                   end.size(), 0, json, revision);
    if (err != ErrorCode::OK) {
        return err;
    }
    std::vector<RangeKvWithRevision> kvs;
    err = ParseRangeJson(json, kvs);
    if (err != ErrorCode::OK) {
        return err;
    }
    try {
        for (auto& kv : kvs) {
            RankSnapshotJob job;
            struct_json::from_json(job, kv.value);
            if (kv.key != RankSnapshotJobKey(cluster_namespace, job.rank)) {
                return ErrorCode::DESERIALIZE_FAIL;
            }
            jobs.emplace_back(std::move(job), std::move(kv.value));
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "Cannot decode partition snapshot job: " << e.what();
        return ErrorCode::DESERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::UpdateRankSnapshotJob(
    const std::string& cluster_namespace, const RankSnapshotJob& job,
    const CvmWriteFence& fence, const std::string* remove_value) {
    const auto key = RankSnapshotJobKey(cluster_namespace, job.rank);
    std::vector<EtcdHelper::TxnCompare> compare{
        {MasterRegistrationKey(cluster_namespace, fence.master_id),
         EtcdHelper::TxnCompareKind::kCreateRevisionEquals,
         {},
         fence.term}};
    if (remove_value) {
        compare.push_back(
            {key, EtcdHelper::TxnCompareKind::kValueEquals, *remove_value});
        return EtcdHelper::TxnCompareAndPut(compare, {}, {key});
    }
    compare.push_back({key, EtcdHelper::TxnCompareKind::kKeyNotExists});
    std::string raw;
    try {
        struct_json::to_json(job, raw);
    } catch (const std::exception& e) {
        LOG(ERROR) << "Cannot encode partition snapshot job: " << e.what();
        return ErrorCode::SERIALIZE_FAIL;
    }
    return EtcdHelper::TxnCompareAndPut(compare, {{key, raw}});
}

ErrorCode EtcdViewStore::LoadRebalanceControl(
    const std::string& cluster_namespace, RebalanceControl& out,
    std::string& raw) {
    const std::string key = RebalanceControlKey(cluster_namespace);
    EtcdRevisionId create_revision = 0;
    ErrorCode err = EtcdHelper::Get(key.data(), key.size(), raw,
                                    create_revision);
    if (err != ErrorCode::OK) {
        raw.clear();
        return err;
    }
    try {
        struct_json::from_json(out, raw);
    } catch (const std::exception& e) {
        LOG(ERROR) << "Deserialize RebalanceControl failed: " << e.what();
        return ErrorCode::DESERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::CASRebalanceControl(
    const std::string& cluster_namespace, const RebalanceControl& next,
    const std::string& expected_raw, bool expect_absent,
    const CvmWriteFence* fence) {
    std::string value;
    try {
        struct_json::to_json(next, value);
    } catch (const std::exception& e) {
        LOG(ERROR) << "Serialize RebalanceControl failed: " << e.what();
        return ErrorCode::SERIALIZE_FAIL;
    }
    const std::string key = RebalanceControlKey(cluster_namespace);
    EtcdHelper::TxnCompare cmp{
        key,
        expect_absent ? EtcdHelper::TxnCompareKind::kKeyNotExists
                      : EtcdHelper::TxnCompareKind::kValueEquals,
        expect_absent ? std::string() : expected_raw, 0};
    std::vector<EtcdHelper::TxnCompare> compares{cmp};
    if (fence) {
        compares.push_back(
            {MasterRegistrationKey(cluster_namespace, fence->master_id),
             EtcdHelper::TxnCompareKind::kCreateRevisionEquals,
             {},
             fence->term});
    }
    return EtcdHelper::TxnCompareAndPut(compares, {{key, value}});
}

// ---- reshard 意图（reshard_intent/{rank}，§16.19.1）----

namespace {

ErrorCode SerializeReshardIntent(const ReshardIntent& intent,
                                 std::string& out) {
    try {
        struct_json::to_json(intent, out);
    } catch (const std::exception& e) {
        LOG(ERROR) << "SerializeReshardIntent failed: " << e.what();
        return ErrorCode::SERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode DeserializeReshardIntent(const std::string& in,
                                    ReshardIntent& out) {
    try {
        struct_json::from_json(out, in);
    } catch (const std::exception& e) {
        LOG(ERROR) << "DeserializeReshardIntent failed: " << e.what();
        return ErrorCode::DESERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

}  // namespace

ErrorCode EtcdViewStore::CreateReshardIntent(
    const std::string& cluster_namespace, const ReshardIntent& intent,
    const CvmWriteFence& fence, EtcdRevisionId assignment_revision) {
    if (intent.source_primary_id.empty() ||
        intent.target_primary_id.empty()) {
        return ErrorCode::INVALID_PARAMS;
    }
    std::string value;
    ErrorCode err = SerializeReshardIntent(intent, value);
    if (err != ErrorCode::OK) {
        return err;
    }
    const std::string key = ReshardIntentKey(cluster_namespace, intent.rank);
    return EtcdHelper::TxnCompareAndPut(
        {{MasterRegistrationKey(cluster_namespace, fence.master_id),
          EtcdHelper::TxnCompareKind::kCreateRevisionEquals,
          {},
          fence.term},
         {RingSlotAssignKey(cluster_namespace, intent.rank),
          EtcdHelper::TxnCompareKind::kModRevisionEquals,
          {},
          assignment_revision},
         {key, EtcdHelper::TxnCompareKind::kKeyNotExists}},
        {{key, value}});
}

ErrorCode EtcdViewStore::DeleteReshardIntent(
    const std::string& cluster_namespace, uint32_t rank) {
    const std::string key = ReshardIntentKey(cluster_namespace, rank);
    const std::string end = PrefixEnd(key);
    // 幂等：key 不存在（已删除 / 从未写入）同样视为成功。
    const ErrorCode err = EtcdHelper::DeleteRange(
        key.data(), key.size(), end.data(), end.size());
    if (err == ErrorCode::ETCD_KEY_NOT_EXIST) {
        return ErrorCode::OK;
    }
    return err;
}

namespace {

ErrorCode LoadRankValues(const std::string& prefix,
                         std::map<uint32_t, std::string>& out) {
    const auto end = PrefixEnd(prefix);
    std::string json;
    EtcdRevisionId revision = 0;
    const auto read =
        EtcdHelper::GetRangeAsJson(prefix.data(), prefix.size(), end.data(),
                                   end.size(), 0, json, revision);
    if (read != ErrorCode::OK) {
        return read;
    }
    std::vector<RangeKvWithRevision> kvs;
    const auto parse = ParseRangeJson(json, kvs);
    if (parse != ErrorCode::OK) {
        return parse;
    }
    std::map<uint32_t, std::string> next;
    for (auto& kv : kvs) {
        uint32_t rank = 0;
        if (!ParseRankFromRingSlotKey(kv.key, prefix, rank)) {
            return ErrorCode::DESERIALIZE_FAIL;
        }
        next.emplace(rank, std::move(kv.value));
    }
    out = std::move(next);
    return ErrorCode::OK;
}

}  // namespace

ErrorCode EtcdViewStore::LoadRankOpLogFences(
    const std::string& cluster_namespace,
    std::map<uint32_t, std::string>& out) {
    return LoadRankValues(RankOpLogFencePrefix(cluster_namespace), out);
}

ErrorCode EtcdViewStore::LoadRankReadiness(
    const std::string& cluster_namespace,
    std::map<uint32_t, std::string>& out) {
    return LoadRankValues(RankReadyPrefix(cluster_namespace), out);
}

ErrorCode EtcdViewStore::LoadAllReshardIntents(
    const std::string& cluster_namespace,
    std::vector<ReshardIntent>& out, ViewVersionId& version) {
    out.clear();
    const std::string prefix = ReshardIntentPrefix(cluster_namespace);
    const std::string end = PrefixEnd(prefix);
    std::string json;
    ErrorCode err = EtcdHelper::GetRangeAsJson(prefix.data(), prefix.size(),
                                               end.data(), end.size(),
                                               /*limit=*/0, json, version);
    if (err != ErrorCode::OK) {
        return err;
    }

    std::vector<RangeKvWithRevision> kvs;
    err = ParseRangeJson(json, kvs);
    if (err != ErrorCode::OK) {
        return err;
    }

    out.reserve(kvs.size());
    for (const auto& kv : kvs) {
        ReshardIntent intent;
        err = DeserializeReshardIntent(kv.value, intent);
        if (err != ErrorCode::OK) {
            return err;
        }
        uint32_t key_rank = 0;
        if (!ParseRankFromRingSlotKey(kv.key, prefix, key_rank) ||
            key_rank != intent.rank) {
            LOG(ERROR) << "reshard_intent key '" << kv.key
                       << "' rank mismatch, etcd corrupted";
            return ErrorCode::INTERNAL_ERROR;
        }
        out.push_back(std::move(intent));
    }
    return ErrorCode::OK;
}

}  // namespace cvm
}  // namespace mooncake
