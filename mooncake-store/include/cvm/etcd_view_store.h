#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <utility>
#include <vector>

#include "cvm/cvm_types.h"
#include "partition/vsegment_types.h"
#include "types.h"

namespace mooncake {
namespace cvm {

// Serialization + etcd persistence for CVM metadata, built on EtcdHelper.
//
// Master registration, ring metadata, segment neutral descriptors and
// per-master segment mounts are stored in etcd under the CVM key space (see
// cvm_keys.h). ViewVersionId is the etcd revision returned by reads, so
// consumers can watch from it without gaps.
class EtcdViewStore {
   public:
    // ---- JSON serialization ----
    static ErrorCode SerializeMasterRegistration(const MasterRegistration& reg,
                                                 std::string& out);
    static ErrorCode DeserializeMasterRegistration(const std::string& in,
                                                   MasterRegistration& out);

    static ErrorCode SerializeRingMeta(const RingMeta& meta, std::string& out);
    static ErrorCode DeserializeRingMeta(const std::string& in, RingMeta& out);

    // ---- Segment neutral entity (segments/{segment_id}) ----
    static ErrorCode SerializeSegmentDescriptor(const SegmentDescriptor& desc,
                                                std::string& out);
    static ErrorCode DeserializeSegmentDescriptor(const std::string& in,
                                                  SegmentDescriptor& out);
    static ErrorCode SaveSegmentDescriptor(const std::string& cluster_namespace,
                                           const SegmentDescriptor& desc);
    static ErrorCode DeleteSegmentDescriptor(
        const std::string& cluster_namespace, const std::string& segment_id);
    static ErrorCode LoadAllSegmentDescriptors(
        const std::string& cluster_namespace,
        std::vector<SegmentDescriptor>& out, ViewVersionId& version);

    // ---- Per-master segment mount (snapshot/{id}/segments/{seg}) ----
    static ErrorCode SerializeMountEntry(const MountEntry& entry,
                                         std::string& out);
    static ErrorCode DeserializeMountEntry(const std::string& in,
                                           MountEntry& out);
    static ErrorCode SaveMountEntryWithLease(const std::string& cluster_namespace,
                                             const std::string& master_id,
                                             const MountEntry& entry,
                                             EtcdLeaseId lease_id);
    static ErrorCode DeleteMountEntry(const std::string& cluster_namespace,
                                      const std::string& master_id,
                                      const std::string& segment_id);
    // Aggregates every mount record under snapshot/*/segments/, returning
    // (master_id, MountEntry) pairs so consumers can map each mount back to
    // its owning master.
    static ErrorCode LoadAllMountEntries(
        const std::string& cluster_namespace,
        std::vector<std::pair<std::string, MountEntry>>& out,
        ViewVersionId& version);

    // ---- Master registration ----
    static ErrorCode RegisterMaster(
        const std::string& cluster_namespace, const MasterRegistration& reg,
        EtcdLeaseId lease_id, EtcdRevisionId* registration_revision = nullptr);
    static ErrorCode UpdateMasterRole(const std::string& cluster_namespace,
                                      const std::string& master_id,
                                      MasterRole role,
                                      EtcdRevisionId registration_revision);
    static ErrorCode LoadAllMasters(const std::string& cluster_namespace,
                                    std::vector<MasterRegistration>& out,
                                    ViewVersionId& version);

    // ---- Cluster ring metadata (cluster_meta) ----
    // Persists/reads RingMeta { submaster_count, G, slot_count } (§15.3 /
    // §16.14.2). Masters write it once at startup (idempotent); clients read it
    // to derive the same primary ring locally.
    static ErrorCode SaveClusterMeta(const std::string& cluster_namespace,
                                     const RingMeta& meta,
                                     const CvmWriteFence& fence);
    static ErrorCode LoadClusterMeta(const std::string& cluster_namespace,
                                     RingMeta& out, ViewVersionId& version);

    // ---- RingSlot 槽位组归属（ring_slots/{rank}，§16.14.4-5，P2）----
    // 无 lease 的持久归属状态；liveness 唯一权威在 masters/{id} 的 lease。
    static ErrorCode SerializeRingSlotAssign(const RingSlotAssign& assign,
                                             std::string& out);
    static ErrorCode DeserializeRingSlotAssign(const std::string& in,
                                               RingSlotAssign& out);

    // 初始声明（kKeyNotExists 事务，§16.14.5①）：并发声明同一 rank 仅一个
    // 成功；key 已存在返回 ETCD_TRANSACTION_FAIL，调用方读回校验即可。
    static ErrorCode CreateRingSlotAssign(const std::string& cluster_namespace,
                                          const RingSlotAssign& assign,
                                          const CvmWriteFence& fence);

    // 读取单 rank 归属。value 内 rank 与 key 不一致视为 etcd 数据损坏，
    // 返回 INTERNAL_ERROR（防写错槽）。
    static ErrorCode LoadRingSlotAssign(const std::string& cluster_namespace,
                                       uint32_t rank, RingSlotAssign& out,
                                       ViewVersionId& version);

    // 扫描全部 ring_slots，按 key 排序返回（零填充 key 保证 == rank 升序）。
    // 新集群无任何记录时返回 OK + 空 vector（与 LoadAllMasters 语义一致）。
    static ErrorCode LoadAllRingSlotAssigns(
        const std::string& cluster_namespace,
        std::vector<RingSlotAssign>& out, ViewVersionId& version);

    // Compare the cached assignment's mod_revision inside the term-fenced
    // transaction. The owner epoch advances on owner changes and cold resets.
    static ErrorCode CASSwitchRingSlotOwner(
        const std::string& cluster_namespace, const RingSlotAssign& current,
        const std::string& new_primary_id, SlotState new_state,
        const std::string& migrating_to_id, RingSlotAssign& out,
        const std::vector<std::string>* new_standby_ids,
        const CvmWriteFence& fence, const std::string& recovery_source_id = {},
        bool clear_intent = false,
        const std::string* cold_start_cursor = nullptr);

    // ---- Partition 路由（§5.2 vsegment 预留接口，仅存 owner + epoch）----
    // 注意：ETCD 只保存路由（owner + epoch），不保存 free extents / 完整 view。
    // 方法体由 vsegment 实现方落地，此处仅冻结方法签名。
    static ErrorCode SerializePartitionRoute(
        const partition::PartitionRoute& route, std::string& out);
    static ErrorCode DeserializePartitionRoute(const std::string& in,
                                               partition::PartitionRoute& out);

    static ErrorCode SavePartitionRoute(const std::string& cluster_namespace,
                                        const partition::PartitionRoute& route);
    static ErrorCode LoadPartitionRoute(const std::string& cluster_namespace,
                                        const std::string& partition_id,
                                        partition::PartitionRoute& out,
                                        ViewVersionId& version);

    // 原子切换 owner：仅当 etcd 中当前 epoch 与 expected 一致时成功，成功后
    // epoch = expected + 1，并把新路由写入 out。失配返回 STALE_ROUTE /
    // STALE_ALLOCATOR_EPOCH（对应 §5.2.9 的 fencing 语义）。
    static ErrorCode CASSwitchPartitionOwner(
        const std::string& cluster_namespace, const std::string& partition_id,
        uint64_t expected_route_epoch, const std::string& new_owner_submaster_id,
        partition::PartitionState new_state,
        const std::string& target_submaster_id, partition::PartitionRoute& out);

    // ---- Watch ----
    using WatchCallback = void (*)(void*, const char*, size_t, const char*,
                                   size_t, int, int64_t);

    // ---- Master membership watch ----
    // Watches the master registration prefix so member add/remove (e.g. lease
    // expiry) can drive immediate role re-evaluation.
    static ErrorCode WatchMasters(const std::string& cluster_namespace,
                                  ViewVersionId start_revision, void* ctx,
                                  WatchCallback cb);
    static ErrorCode StopWatchMasters(const std::string& cluster_namespace,
                                     int timeout_ms);

    // ---- RingSlot ownership watch（§16.19.4，P3）----
    // Watches the ring_slots prefix so owner switches (promotion CAS / reshard
    // state flips) drive immediate local bitmap invalidation (ghost-write
    // fencing, §16.14.6) and router hot refresh (§16.17). Callback keys are
    // "ring_slots/<rank>"; use cvm::ParseRankFromRingSlotKey to map back.
    // 与 WatchMasters 同范式：持久 watch，普通事件不注销，仅 broken 时重 arm
    //（由 controller 的两层循环承担）。
    static ErrorCode WatchRingSlots(const std::string& cluster_namespace,
                                   ViewVersionId start_revision, void* ctx,
                                   WatchCallback cb);
    static ErrorCode StopWatchRingSlots(const std::string& cluster_namespace,
                                     int timeout_ms);

    static ErrorCode SerializeRouteTable(const RouteTable& table,
                                         std::string& out);
    static ErrorCode DeserializeRouteTable(const std::string& in,
                                           RouteTable& out);
    static ErrorCode LoadRouteTable(const std::string& cluster_namespace,
                                    RouteTable& out, std::string& raw);
    static ErrorCode PublishRouteTable(const std::string& cluster_namespace,
                                       const RouteTable& table,
                                       const std::string& expected_raw,
                                       bool expect_absent,
                                       const std::string& leader_key,
                                       EtcdRevisionId leader_create_revision);
    static ErrorCode WatchRouteTable(const std::string& cluster_namespace,
                                     ViewVersionId start_revision, void* ctx,
                                     WatchCallback cb);
    static ErrorCode CancelWatchRouteTable(
        const std::string& cluster_namespace);
    static ErrorCode WaitWatchRouteTableStopped(
        const std::string& cluster_namespace, int timeout_ms);

    static ErrorCode LoadRankSnapshotJobs(
        const std::string& cluster_namespace,
        std::vector<std::pair<RankSnapshotJob, std::string>>& jobs);
    static ErrorCode UpdateRankSnapshotJob(
        const std::string& cluster_namespace, const RankSnapshotJob& job,
        const CvmWriteFence& fence, const std::string* remove_value = nullptr);

    static ErrorCode LoadRebalanceControl(const std::string& cluster_namespace,
                                          RebalanceControl& out,
                                          std::string& raw);
    static ErrorCode CASRebalanceControl(const std::string& cluster_namespace,
                                         const RebalanceControl& next,
                                         const std::string& expected_raw,
                                         bool expect_absent,
                                         const CvmWriteFence* fence = nullptr);

    // ---- reshard 意图（reshard_intent/{rank}，§16.19.1，P4）----
    // 显式迁移意图：kKeyNotExists 事务写入（已存在返回
    // ETCD_TRANSACTION_FAIL——同 rank 并发发起仅一个成立，幂等重试读回即可）。
    static ErrorCode CreateReshardIntent(const std::string& cluster_namespace,
                                         const ReshardIntent& intent,
                                         const CvmWriteFence& fence,
                                         EtcdRevisionId assignment_revision);

    // 幂等删除（key 不存在视为 OK）：迁移完成 / 晋升覆盖 kMigrating 时清理
    // 残留意图（§16.15.4 / §16.16.7），防止把新 owner 误拉入多余迁移。
    static ErrorCode DeleteReshardIntent(const std::string& cluster_namespace,
                                          uint32_t rank);

    // 扫描全部 reshard 意图，按 key 排序返回（零填充 == rank 升序）。
    static ErrorCode LoadRankOpLogFences(const std::string& cluster_namespace,
                                         std::map<uint32_t, std::string>& out);
    static ErrorCode LoadRankReadiness(const std::string& cluster_namespace,
                                       std::map<uint32_t, std::string>& out);
    static ErrorCode LoadAllReshardIntents(
        const std::string& cluster_namespace,
        std::vector<ReshardIntent>& out, ViewVersionId& version);
};

}  // namespace cvm
}  // namespace mooncake
