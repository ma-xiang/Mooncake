#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <set>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "cvm/cvm_types.h"
#include "types.h"

namespace mooncake {
namespace cvm {

class CvmServiceDelegate;
class CvmHttpServer;

// ring_slots 快照的只读关系视图（快照模式，Snapshot Pattern）。
//
// 一次构造即在锁内完成拷贝（assigns + group_count），之后全部关系查询
// 在锁外进行——把「加锁→拷贝→锁外判断」的锁粒度约定从各消费点的注释
// 收拢为类的不变量（快照后与缓存解耦，长期持有安全）。G 折入快照，
// 消除「读 assigns 与读 G 两次加锁」的错配窗口。控制面所有归属判定
//（角色/配对/晋升/补位/自愈/告警门控）统一经由本类查询，避免
// 谓词逻辑散落各处产生行为漂移。
//
// 不提供任何写接口：写路径（CAS 状态推进）仍归 CvmController/
// reshard driver，读写分离保持明确。
class RingSlotsView {
   public:
    // 空快照（模型未启用 / controller 缺失时的占位值）。
    RingSlotsView() = default;
    // 由 CvmController 在 ring_slots_mutex_ 锁内构建（BuildRingSlotsView）。
    explicit RingSlotsView(std::vector<RingSlotAssign> assigns,
                           uint32_t group_count, uint64_t revision = 0)
        : assigns_(std::move(assigns)),
          group_count_(group_count),
          revision_(revision) {}

    // 模型是否启用（存在任一归属记录）。等价于
    // CvmController::HasCachedRingSlotAssigns 的快照时刻取值。
    bool active() const { return !assigns_.empty(); }

    // 快照的槽位组数 G（模型未启用时为 0；启用判定用 active()，见
    // HasCachedRingSlotAssigns 注释——旧集群 G 也落默认 1）。
    uint32_t group_count() const { return group_count_; }

    // id 是否是某 rank 的 primary（含兼管持有的多个 rank）。
    bool is_primary(const std::string& id) const;

    // id 是否是某 rank 的迁移目标（仅 kMigrating 状态认 migrating_to，
    // 与原散落谓词的状态门控一致）。原生认领 / 扩容热迁移的目标在
    // owner CAS 完成前不持有 primary_id，仍需判 kPrimary 拉起 driver
    //（§16.15.3）。
    bool is_migration_target(const std::string& id) const;

    // id 是否是某 rank 的配对 standby。out_rank 非空时回填首个配对
    //（1:1 配对下唯一）。
    bool is_standby(const std::string& id,
                    uint32_t* out_rank = nullptr) const;

    // id 是否已被任何归属记录覆盖（primary / standby / 迁移目标）。
    // 补位门控与兼管自愈门控共用。
    bool is_assigned(const std::string& id) const;

    // id 作为配对 standby 时，其 primary 的 master_id；非配对 standby
    // 返回空（GetBindingSources 的回放源解析）。
    std::string paired_primary_of(const std::string& id) const;

    // 原始快照（rank 升序）。需要逐 rank 遍历的消费者（晋升扫描/
    // 补位扫描/自愈扫描）直接使用，避免类接口为每个遍历场景膨胀。
    const std::vector<RingSlotAssign>& assigns() const { return assigns_; }

    // 快照对应的 etcd 版本（LoadAllRingSlotAssigns 返回的 revision）。
    // 消费方（vsegment 路由加载）用它判定视图有效，要求非零。
    uint64_t revision() const { return revision_; }

   private:
    std::vector<RingSlotAssign> assigns_;
    uint32_t group_count_{0};
    uint64_t revision_{0};
};

// CVM membership, fenced control-plane writes, and the local ownership view.
class CvmController {
   public:
    struct Config {
        std::string cluster_namespace;
        std::string master_id;
        std::string address;  // RPC endpoint of this master.
        MasterRole role = MasterRole::kPrimary;
        int64_t registration_lease_ttl_sec = 3;

        // CvmHttpServer（外部 HTTP 接口）配置；http_port == 0 表示不启动。
        std::string http_host = "0.0.0.0";
        uint16_t http_port = 0;

        // 集群中允许同时 serving 的 submaster 上限（名额协调，先到先得）。
        // 排名前 submaster_count 个 master 为 kPrimary，其余降级为 kStandby。
        uint32_t submaster_count = 1;
        uint32_t expected_submaster_count = 0;
        std::chrono::milliseconds bootstrap_quiet_period{10000};
        std::chrono::milliseconds self_fence_margin{1000};
        std::chrono::milliseconds rebalance_join_stable{60000};
        uint32_t rebalance_max_inflight = 2;  // Automatic and manual moves.
        uint32_t standby_copies = 1;
        uint32_t standby_max_lag_batches = 8;
        bool enable_snapshots = false;
        uint64_t snapshot_interval_seconds = 600;
        uint32_t snapshot_max_inflight = 2;
        bool allow_static_writes = false;
        bool enable_partition_oplog = false;

        // 成员协调（ReconcileRole）的调度周期。slot 归属为本地确定性推导，
        // 不再周期性回写视图快照。
        std::chrono::milliseconds sync_interval{5000};
    };

    explicit CvmController(Config config);
    ~CvmController();

    CvmController(const CvmController&) = delete;
    CvmController& operator=(const CvmController&) = delete;

    void SetDelegate(CvmServiceDelegate* delegate);
    // Called outside cache locks; clearing waits for an in-flight callback.
    void SetSlotsChangedCallback(std::function<void()> callback);

    // 当前角色（随名额协调动态变化）。
    MasterRole GetCurrentRole() const { return current_role_.load(); }

    // 排名第一（先到先得）的 primary 的 RPC 地址，作为 standby 的单源回放
    // 目标。当成员列表为空或本机即为排名第一的 primary 时返回空字符串。
    std::string GetPrimaryAddress();

    // standby 动态绑定：按「本 standby 负责的 slot 区间」，用本地一致性哈希
    // 环（与客户端/服务端一致）推导出拥有这些 slot 的 primary，作为回放源
    //（而非回放全部 primary）。本机为 primary 或无法确定负责区间时返回空列表。
    std::vector<MasterRegistration> GetBindingSources();

    // MC_STANDBY_MUTUAL_PAIRING defaults on in submaster mode.
    static bool StandbyMutualPairingEnabled();

    // Admin Metrics 专用低频只读视图（§16.18.2 满配缺口的可观测化）：
    // 统计各 rank 的存活 standby 覆盖情况。live etcd 读，仅由 admin
    // metrics 线程周期调用（10s 量级），不走心跳路径。uncovered 即
    // 「primary 存活但零存活 standby」的稳态缺口（N 满配部署的已知
    // 架构缺口，见 JoinAsStandby 注释）；kMigrating 与 primary 死亡的
    // rank 单列，不计入 uncovered。
    std::string GetStandbyCoverageSummary();

    // ---- RingSlots 缓存读取（步骤 2-4 消费接口，§16.14.6）----
    // 拷贝语义：锁内复制后返回，调用方长期持有安全。未命中（缓存空 /
    // rank 越界）返回 false；G=0 表示尚未加载。
    bool GetCachedRingSlotAssign(uint32_t rank, RingSlotAssign& out);
    uint32_t GetCachedSlotGroupCount();
    // 缓存对应的 etcd revision（0 = 尚未成功刷新）。route_epoch 语义与
    // §15 masters revision 一致：归属 CAS 推进 → 递增 → 客户端 STALE_ROUTE
    // 比对可感知归属变化。
    int64_t GetCachedRingSlotsRevision();
    // Also advances when reconciliation repairs the cache at the same revision.
    uint64_t GetCachedRingSlotsGeneration();
    // ring_slots 模型是否启用（存在任一归属记录）。注意 group_count 不能
    // 作启用判定：旧集群（§15）的 cluster_meta 反序列化后 G 也落默认 1。
    bool HasCachedRingSlotAssigns();
    // 锁内快照构建 RingSlotsView（控制面关系查询的统一入口，见类注释；
    // 快照含 group_count——G 与 assigns 单锁一致，消费方无需再单独调
    // GetCachedSlotGroupCount，消除两锁错配窗口）。
    RingSlotsView BuildRingSlotsView();
    // 本进程是否曾观测到 ring_slots 记录（一旦启用永不回落，§16.8 G 恒定
    // 前提）。数据面幽灵写告警的门控：seen + 当前缓存空 = 写判定正在走
    // 旧环回退（危险瞬态），MasterService 据此打节流 WARNING；旧集群
    // （从未 seen）回退是正常稳态，不告警。
    bool HasSeenRingSlotsModel() const {
        return ring_slots_model_seen_.load(std::memory_order_relaxed);
    }

    ErrorCode Start();
    void Stop();

    bool IsLeader() const { return is_leader_.load(); }
    EtcdRevisionId RegistrationRevision() const {
        return registration_revision_.load();
    }
    std::string GetLeaderId() const;
    bool IsSelfFenced() const;
    bool AllowsCachedWrites() const;
    bool IsEtcdUnavailable() const { return etcd_unavailable_.load(); }
    int64_t GetMillisSinceLastKeepalive() const;
    ErrorCode PublishRouteTableIfMissing(
        const std::vector<MasterRegistration>& members);
    ErrorCode ReportRankReady(uint32_t rank, uint64_t epoch,
                              bool history_lost = false);
    void NotifyRebalanceControlChanged();

    // etcd lease id backing this master's registration. Callers may reuse it
    // for their own records (segment mounts) so they share the same lifecycle
    // and are auto-removed on master death. 0 until Start() succeeds.
    EtcdLeaseId GetLeaseId() const { return lease_id_.load(); }

   private:
    struct WatchState {
        std::mutex mutex;
        std::condition_variable cv;
        bool dirty = false;
        bool broken = false;
    };

    Config config_;
    void NotifySlotsChanged();
    std::mutex slots_changed_mutex_;
    std::function<void()> slots_changed_callback_;
    CvmServiceDelegate* delegate_ = nullptr;

    std::atomic<EtcdLeaseId> lease_id_{0};
    std::atomic<bool> running_{false};

    // 当前角色（随名额协调动态变化）；初始为启动配置的 role。
    std::atomic<MasterRole> current_role_{MasterRole::kPrimary};

    // 上次观测到的成员集（master_id 排序去重后），MastersWatchLoop 据此探测
    // 成员增删并打 membership change 日志（joined/left + 当前 primaries）。
    // 仅 MastersWatchLoop 线程访问，无需加锁。
    std::vector<std::string> last_member_ids_;

    std::unique_ptr<WatchState> masters_watch_state_;
    std::thread masters_watch_thread_;
    std::thread keepalive_thread_;
    std::thread membership_thread_;

    // ---- RingSlot 归属缓存与 watch（§16.14.6 / §16.19.4）----
    // ring_slots_mutex_ 保护整个视图（group_count + assigns）：
    // RingSlotsWatchLoop / MembershipLoop 写，GetCached* 读。assigns 按
    // rank 索引，G 上限 SlotCount()，size 与 group_count 允许暂不一致
    //（成员死亡晋升的修正流未完成时）。
    std::mutex ring_slots_mutex_;
    uint32_t ring_slot_group_count_{0};
    std::map<uint32_t, RingSlotAssign> ring_slots_cache_;
    // 最近一次缓存刷新读取 ring_slots 前缀时的 etcd revision（range read
    // header ModRevision，随任何 etcd 写——含归属 CAS——单调递增）。供
    // MasterService 在 ring 模式下维护 route_epoch 门控（cvm_ring_revision_，
    // §15 回退分支用 masters revision 的 ring 对应物）：修复 ring 分支只更
    // 新 owned 集合不更新 revision，导致 numeric partition 路由加载恒被
    // 「revision<=0」门控拒绝的死锁。与缓存同临界区更新，保证 revision 与
    // assigns 一致。
    int64_t ring_slots_revision_{0};
    EtcdRevisionId ring_snapshot_revision_{0};
    uint64_t ring_slots_generation_{0};
    // 本进程曾观测到 ring_slots 记录（模型启用标记，只置位不回落）。
    // 幽灵写告警门控（见 HasSeenRingSlotsModel）。
    std::atomic<bool> ring_slots_model_seen_{false};
    // 「模型已启用但 refresh 失败」节流告警的上次时刻（steady_clock ms）。
    // etcd 持续抖动时 watch 重连反复刷新，不节流会刷屏。
    std::atomic<int64_t> last_stale_cache_warn_ms_{0};
    std::vector<std::pair<std::string, EtcdRevisionId>> bootstrap_members_;
    std::chrono::steady_clock::time_point bootstrap_members_since_{};
    std::map<std::pair<std::string, uint32_t>,
             std::chrono::steady_clock::time_point>
        dead_primary_since_;
    std::map<uint32_t, std::string> reported_rank_ready_;
    std::mutex rank_ready_mutex_;
    std::unique_ptr<WatchState> ring_slots_watch_state_;
    std::thread ring_slots_watch_thread_;

    std::mutex membership_mutex_;
    std::condition_variable membership_cv_;

    std::unique_ptr<CvmHttpServer> http_server_;

    std::atomic<bool> is_leader_{false};
    mutable std::mutex leader_mutex_;
    std::string leader_id_;
    EtcdRevisionId leader_create_revision_{0};
    std::thread leader_thread_;
    std::mutex leader_cv_mutex_;
    std::condition_variable leader_cv_;
    bool leader_wake_{false};
    std::atomic<EtcdRevisionId> registration_revision_{0};
    std::atomic<int64_t> last_keepalive_ok_ms_{0};
    std::atomic<bool> keepalive_lost_{false};
    std::atomic<bool> registration_reconciled_{true};
    std::atomic<bool> etcd_unavailable_{false};
    std::atomic<int64_t> static_proof_until_ms_{0};
    std::thread health_thread_;
    std::mutex health_mutex_;
    std::vector<MasterRegistration> health_topology_;
    std::chrono::steady_clock::time_point minority_since_{};
    std::map<std::pair<std::string, EtcdRevisionId>,
             std::chrono::steady_clock::time_point>
        member_first_seen_;
    bool rebalance_requested_{false};
    bool oplog_fences_initialized_{false};
    std::atomic<uint64_t> leader_inputs_generation_{1};
    uint64_t applied_leader_inputs_generation_{0};
    std::chrono::steady_clock::time_point next_leader_inputs_refresh_{};
    std::vector<ReshardIntent> leader_intents_;
    std::map<uint32_t, std::string> leader_readiness_;
    RebalanceControl leader_control_;
    std::string leader_control_raw_;
    bool leader_control_absent_{true};
    bool route_table_checked_{false};
    bool leader_ring_refresh_pending_{false};
    std::chrono::steady_clock::time_point next_snapshot_scan_{};
    std::map<uint32_t, std::chrono::steady_clock::time_point>
        next_snapshot_check_;
    std::map<uint32_t, std::chrono::steady_clock::time_point> no_backup_since_;
    std::set<uint32_t> no_backup_alerted_;
    size_t last_over_capacity_members_{0};
    uint64_t last_rebalance_request_seq_{0};
    std::map<uint32_t, std::chrono::steady_clock::time_point>
        rebalance_inflight_;
    std::map<uint32_t, std::vector<std::chrono::steady_clock::time_point>>
        rebalance_failures_;

    void MastersWatchLoop();
    void KeepaliveLoop();
    void LeaderLoop();
    void HealthLoop();
    size_t ControlQuorum(const std::vector<MasterRegistration>& members);
    bool RefreshLeadership(const std::vector<MasterRegistration>& members);
    void LeaderTick(const std::vector<MasterRegistration>& members);
    void TryRebalance(const std::vector<MasterRegistration>& members);
    void ScheduleSnapshots(const std::vector<MasterRegistration>& members);
    bool ReRegister();
    void MembershipLoop();
    bool RefreshLeaderInputs();
    ErrorCode StartRankMigration(const RingSlotAssign& assignment,
                                 const std::vector<MasterRegistration>& members,
                                 const std::string& target_id, bool force,
                                 std::string& detail);
    static void RingSlotWatchCallback(void* ctx, const char* key,
                                      size_t key_size, const char* value,
                                      size_t value_size, int event_type,
                                      int64_t mod_revision);
    // Full snapshot at startup, after a watch break, and periodically.
    // Incremental events are applied between snapshots.
    void RingSlotsWatchLoop();
    // 全量重拉 ring_slots + cluster_meta(G) 并在锁内整体替换缓存。
    // watch 事件与周期兜底共用；失败保留旧缓存（宁可旧，不可无）。
    bool RefreshRingSlotsCache();
    // 重算并回写角色（先到先得排名）；membership 轮询与 masters watch 回调
    // 共用，用 CAS 去重，保证并发下仅一次迁移与通知。
    void ReconcileRole();
    CvmWriteFence WriteFence() const;
    bool ReconcileAssignments(const std::vector<MasterRegistration>& members);
    MasterRole ComputeDesiredRole();
    // 加载所有存活 master 并按 master_id 稳定排序（tie 一致）。失败返回 false。
    bool LoadRankedMembers(std::vector<MasterRegistration>& out,
                           ViewVersionId* read_revision = nullptr);
    // 对比成员集相对上次是否变化，变化时记录一条 membership change 日志
    // （joined/left/当前 primaries）。仅 MastersWatchLoop 调用。
    void LogMembershipChange(const std::vector<MasterRegistration>& members);

    static void WatchCallback(void* ctx, const char* key, size_t key_size,
                              const char* value, size_t value_size,
                              int event_type, int64_t mod_revision);
};

}  // namespace cvm
}  // namespace mooncake
