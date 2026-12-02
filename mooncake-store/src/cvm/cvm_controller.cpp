#include "cvm/cvm_controller.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <iterator>
#include <limits>
#include <map>
#include <mutex>
#include <set>
#include <thread>
#include <utility>

#include <glog/logging.h>

#include "config/client_host_identity_config.h"
#include "cvm/cvm_http_server.h"
#include "cvm/cvm_keys.h"
#include "cvm/cvm_service_delegate.h"
#include "cvm/etcd_view_store.h"
#include "cvm/ha_policy.h"
#include "cvm/inter_master_rpc.h"
#include "cvm/slot_hash.h"
#include "etcd_helper.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/snapshot/batch_oplog/metadata.h"

namespace mooncake {
namespace cvm {

namespace {

constexpr int kWatchEventBroken = 2;
constexpr int kWatchStopTimeoutMs = 1000;
constexpr auto kRingSlotsReconcileInterval = std::chrono::minutes(10);

// 晋升超时兜底（§16.15.8 liveness backstop）：primary 死亡持续超过该
// 时长后，本机可越过 standby 优先级直接 CAS 接管。取值须显著大于正常
// 晋升窗口（lease TTL 3s + sync 5s），30s ≈ 6 倍冗余，避免与正常晋升
// 竞争；安全性由 epoch CAS 单赢家承担。
constexpr auto kDeadPrimaryTakeoverTimeout = std::chrono::seconds(30);
constexpr auto kLeaderProbeInterval = std::chrono::milliseconds(500);
constexpr auto kStaticWriteBudget = std::chrono::seconds(60);
constexpr auto kRebalanceInflightTimeout = std::chrono::minutes(10);
constexpr auto kRebalanceFailureWindow = std::chrono::hours(1);
constexpr size_t kRebalanceMaxFailures = 3;

bool StandbyNearDurable(const std::string& ns, uint32_t rank,
                        const std::string& standby, uint64_t max_lag) {
    std::string raw;
    EtcdRevisionId revision = 0;
    const auto durable =
        BuildDurablePrefixKey(ns, PartitionOpLogSourceId(rank));
    const auto err =
        EtcdHelper::Get(durable.data(), durable.size(), raw, revision);
    if (err == ErrorCode::ETCD_KEY_NOT_EXIST) {
        return true;
    }
    DurablePrefix prefix;
    if (err != ErrorCode::OK || !DecodeDurablePrefix(raw, &prefix)) {
        return false;
    }
    const auto progress = RankStandbyProgressKey(ns, rank, standby);
    if (EtcdHelper::Get(progress.data(), progress.size(), raw, revision) !=
        ErrorCode::OK) {
        return prefix.batch_id == 0;
    }
    uint64_t applied = 0;
    const auto parsed =
        std::from_chars(raw.data(), raw.data() + raw.size(), applied);
    return parsed.ec == std::errc() && parsed.ptr == raw.data() + raw.size() &&
           (applied >= prefix.batch_id || prefix.batch_id - applied <= max_lag);
}

bool ReceiverMountReady(const std::string& ns, const std::string& donor,
                        const std::string& receiver) {
    std::vector<std::pair<std::string, MountEntry>> mounts;
    ViewVersionId revision = 0;
    if (EtcdViewStore::LoadAllMountEntries(ns, mounts, revision) !=
        ErrorCode::OK) {
        return false;
    }
    std::set<std::string> have;
    for (const auto& [id, entry] : mounts) {
        if (id == receiver) {
            have.insert(entry.segment_id);
        }
    }
    if (std::any_of(mounts.begin(), mounts.end(), [&](const auto& item) {
            return item.first == donor && !have.count(item.second.segment_id);
        })) {
        return false;
    }
    std::string activity;
    const auto key = VSegmentMountActivityKey(ns);
    const auto err =
        EtcdHelper::Get(key.data(), key.size(), activity, revision);
    if (err == ErrorCode::ETCD_KEY_NOT_EXIST) {
        return true;
    }
    int64_t last = 0;
    const auto parsed = std::from_chars(
        activity.data(), activity.data() + activity.size(), last);
    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
                         std::chrono::system_clock::now().time_since_epoch())
                         .count();
    return err == ErrorCode::OK && parsed.ec == std::errc() &&
           parsed.ptr == activity.data() + activity.size() &&
           now - last >= 1000;
}

int64_t SteadyNowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

// 逗号拼接 id 列表，空时返回 "[]"，用于 membership change 日志字段。
std::string JoinIds(const std::vector<std::string>& ids) {
    std::string out;
    for (size_t i = 0; i < ids.size(); ++i) {
        if (i != 0) {
            out += ",";
        }
        out += ids[i];
    }
    return out.empty() ? "[]" : out;
}

// 环互备配对总开关实现（MC_STANDBY_MUTUAL_PAIRING，互备分步交付的灰度
// 闸门）：OFF 时已归属成员保持现状（不配对、不回放），与未启用本特性
// 行为等价。必须在互备回放运行时（1.3）部署后才可开启——否则空
// standby_ids 记录会被晋升路径优先采纳而导出空元数据（TryPromote 让位
// 规则）。首次读取后进程内缓存（周期判定热路径零 getenv 开销）。
// 公有门面：CvmController::StandbyMutualPairingEnabled（供 1.1 门控与
// 1.3.2 supervisor 运行时共用同一缓存值）。
bool MutualPairingToggleEnabled() {
    static const bool enabled = [] {
        const char* value = std::getenv("MC_STANDBY_MUTUAL_PAIRING");
        if (value == nullptr) {
            return true;
        }
        const std::string v(value);
        return v != "0" && v != "false" && v != "off";
    }();
    return enabled;
}

// address（"host:port"）提取 host：按末个 ':' 切分（兼容 IPv6 字面量，
// port 段在最后一个 ':' 之后）。
// 提取失败返回空串，调用方按保守语义处理（无法判定跨机即不配对）。
std::string HostOfAddress(const std::string& address) {
    const size_t pos = address.rfind(':');
    if (pos == std::string::npos || pos == 0) {
        return "";
    }
    return address.substr(0, pos);
}

// 跨机判定（环互备配对用）：两个 master_id 的 address host 是否相同。
// 任一地址缺失或 host 提取失败时保守返回 true（按同机处理 → 顺延候选），
// 宁可不配对也不冒双 rank 同故障域的风险。已知局限：同节点以不同别名
//（hostname vs IP）注册会绕过判定，跨机约束按注册 address 字面一致性
// 生效。
bool SamePrimaryHost(const std::string& lhs, const std::string& rhs,
                     const std::map<std::string, std::string>& address_by_master) {
    const auto lit = address_by_master.find(lhs);
    const auto rit = address_by_master.find(rhs);
    if (lit == address_by_master.end() || rit == address_by_master.end()) {
        return true;  // 地址缺失：保守按同机
    }
    return lit->second.empty() || rit->second.empty() ||
           lit->second == rit->second;
}

}  // namespace

CvmController::CvmController(Config config) : config_(std::move(config)) {
    current_role_.store(config_.role);
}

CvmController::~CvmController() { Stop(); }

void CvmController::SetSlotsChangedCallback(std::function<void()> callback) {
    std::lock_guard<std::mutex> lock(slots_changed_mutex_);
    slots_changed_callback_ = std::move(callback);
}

void CvmController::NotifySlotsChanged() {
    std::lock_guard<std::mutex> lock(slots_changed_mutex_);
    if (slots_changed_callback_) slots_changed_callback_();
}

void CvmController::SetDelegate(CvmServiceDelegate* delegate) {
    delegate_ = delegate;
}

ErrorCode CvmController::Start() {
    if (running_.load()) {
        return ErrorCode::OK;
    }

    LOG(INFO) << "CvmController::Start begin: cluster_namespace="
              << config_.cluster_namespace << ", master_id="
              << config_.master_id << ", address=" << config_.address
              << ", role=" << static_cast<int32_t>(config_.role)
              << ", registration_lease_ttl_sec="
              << config_.registration_lease_ttl_sec << ", http_host="
              << config_.http_host << ", http_port=" << config_.http_port
              << ", submaster_count=" << config_.submaster_count
              << ", slot_count=" << SlotCount()
              << ", sync_interval_ms=" << config_.sync_interval.count();

    RingMeta existing;
    ViewVersionId meta_version = 0;
    const auto meta_err = EtcdViewStore::LoadClusterMeta(
        config_.cluster_namespace, existing, meta_version);
    if (meta_err == ErrorCode::OK) {
        if (existing.slot_count != SlotCount() ||
            existing.slot_group_count > SlotCount()) {
            LOG(ERROR) << "Invalid persisted CVM ring metadata";
            return ErrorCode::INVALID_PARAMS;
        }
        if (existing.slot_group_count != 0 &&
            existing.slot_group_count != config_.submaster_count) {
            LOG(WARNING) << "Using persisted slot_group_count="
                         << existing.slot_group_count
                         << " instead of configured submaster_count="
                         << config_.submaster_count;
        }
    }

    // NOTE: the etcd client is a process-global singleton (EtcdHelper); the
    // embedding master is responsible for connecting it before Start().
    EtcdLeaseId granted_lease = 0;
    ErrorCode err = EtcdHelper::GrantLease(config_.registration_lease_ttl_sec,
                                           granted_lease);
    lease_id_.store(granted_lease);
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "CvmController::Start GrantLease failed: err=" << err
                   << ", cluster_namespace=" << config_.cluster_namespace
                   << ", master_id=" << config_.master_id
                   << ", registration_lease_ttl_sec="
                   << config_.registration_lease_ttl_sec
                   << " (etcd client may not be connected yet)";
        return err;
    }
    LOG(INFO) << "CvmController::Start GrantLease ok: lease_id=" << lease_id_.load();

    MasterRegistration reg;
    reg.master_id = config_.master_id;
    reg.address = config_.address;
    reg.host_id =
        ClientHostIdentityConfig::FromEnvironment(config_.address).host_id;
    reg.role = static_cast<int32_t>(config_.role);
    reg.registered_at_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count();
    LOG(INFO) << "CvmController::Start registering master: master_id="
              << reg.master_id << ", address=" << reg.address << ", role="
              << reg.role << ", cluster_namespace=" << config_.cluster_namespace
              << ", lease_id=" << lease_id_.load();
    EtcdRevisionId revision = 0;
    const auto registration_sent = SteadyNowMs();
    err = EtcdViewStore::RegisterMaster(config_.cluster_namespace, reg,
                                        lease_id_.load(), &revision);
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "CvmController::Start RegisterMaster failed: err=" << err
                   << ", master_id=" << reg.master_id << ", address="
                   << reg.address << ", role=" << reg.role
                   << ", cluster_namespace=" << config_.cluster_namespace
                   << ", lease_id=" << lease_id_.load();
        (void)EtcdHelper::RevokeLease(lease_id_.load());
        return err;
    }
    LOG(INFO) << "CvmController::Start RegisterMaster ok: master_id="
              << reg.master_id;

    masters_watch_state_ = std::make_unique<WatchState>();
    ring_slots_watch_state_ = std::make_unique<WatchState>();
    // 初始缓存先于 watch 建立：watch 只关注未来变更（start_revision=0），
    // 没有初始 Load 会漏掉启动前已存在的归属状态。
    registration_revision_.store(revision);
    last_keepalive_ok_ms_.store(registration_sent);
    running_.store(true);
    keepalive_thread_ = std::thread([this]() { KeepaliveLoop(); });
    RefreshRingSlotsCache();
    masters_watch_thread_ = std::thread([this]() { MastersWatchLoop(); });
    ring_slots_watch_thread_ =
        std::thread([this]() { RingSlotsWatchLoop(); });
    membership_thread_ = std::thread([this]() { MembershipLoop(); });
    leader_thread_ = std::thread([this]() { LeaderLoop(); });
    if (config_.allow_static_writes) {
        health_thread_ = std::thread([this]() { HealthLoop(); });
    }
    LOG(INFO) << "CvmController::Start started "
                 "keepalive/masters_watch/ring_slots_watch/membership/leader "
                 "threads";

    if (config_.http_port != 0) {
        CvmHttpServer::Config http_cfg;
        http_cfg.host = config_.http_host;
        http_cfg.port = config_.http_port;
        http_cfg.cluster_namespace = config_.cluster_namespace;
        LOG(INFO) << "CvmController::Start starting CvmHttpServer: host="
                  << http_cfg.host << ", port=" << http_cfg.port;
        http_server_ = std::make_unique<CvmHttpServer>(http_cfg);
        err = http_server_->Start();
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "CvmController start http server failed: " << err
                       << ", host=" << http_cfg.host << ", port="
                       << http_cfg.port;
            http_server_.reset();
        } else {
            LOG(INFO) << "CvmController CvmHttpServer started";
        }
    }

    LOG(INFO) << "CvmController::Start ok";
    return ErrorCode::OK;
}

void CvmController::Stop() {
    if (!running_.load() && !masters_watch_thread_.joinable() &&
        !keepalive_thread_.joinable() && !membership_thread_.joinable()) {
        return;
    }

    running_.store(false);

    if (masters_watch_state_) {
        std::lock_guard<std::mutex> lock(masters_watch_state_->mutex);
        masters_watch_state_->cv.notify_all();
    }
    if (ring_slots_watch_state_) {
        std::lock_guard<std::mutex> lock(ring_slots_watch_state_->mutex);
        ring_slots_watch_state_->cv.notify_all();
    }

    {
        std::lock_guard<std::mutex> lock(membership_mutex_);
        membership_cv_.notify_all();
    }
    {
        std::lock_guard<std::mutex> lock(leader_cv_mutex_);
        leader_wake_ = true;
    }
    leader_cv_.notify_all();

    if (masters_watch_thread_.joinable()) {
        masters_watch_thread_.join();
    }
    if (ring_slots_watch_thread_.joinable()) {
        ring_slots_watch_thread_.join();
    }
    if (membership_thread_.joinable()) {
        membership_thread_.join();
    }
    if (leader_thread_.joinable()) {
        leader_thread_.join();
    }
    if (keepalive_thread_.joinable()) {
        keepalive_thread_.join();
    }
    if (health_thread_.joinable()) {
        health_thread_.join();
    }
    is_leader_.store(false);

    if (http_server_) {
        http_server_->Stop();
        http_server_.reset();
    }

    (void)EtcdHelper::RevokeLease(lease_id_.load());
    masters_watch_state_.reset();
    ring_slots_watch_state_.reset();
    LOG(INFO) << "CvmController::Stop ok: master_id=" << config_.master_id
              << ", lease_id=" << lease_id_.load();
}

void CvmController::MastersWatchLoop() {
    while (running_.load()) {
        {
            std::lock_guard<std::mutex> lock(masters_watch_state_->mutex);
            masters_watch_state_->dirty = false;
            masters_watch_state_->broken = false;
        }

        // start_revision=0 → 从当前开始 watch，只关注未来的成员增删（lease
        // 过期删除 / 新节点注册）。
        ErrorCode err = EtcdViewStore::WatchMasters(
            config_.cluster_namespace, /*start_revision=*/0,
            masters_watch_state_.get(), &CvmController::WatchCallback);
        if (err != ErrorCode::OK) {
            LOG(WARNING) << "CvmController arm masters watch failed: " << err;
            std::this_thread::sleep_for(std::chrono::seconds(1));
            continue;
        }

        // Go 侧 watch 是持久 watch（一次注册，持续派发事件），普通事件后
        // 不会自动注销；仅在真正断开（broken）时才需要重新 arm。因此用内层
        // 循环等待事件：普通事件清 dirty 后继续等，绝不重复注册同前缀——
        // 否则会命中 "already being watched" 并以 1s 间隔刷屏。
        while (running_.load()) {
            std::unique_lock<std::mutex> lock(masters_watch_state_->mutex);
            masters_watch_state_->cv.wait(lock, [this] {
                return masters_watch_state_->dirty || !running_.load();
            });
            if (!running_.load()) {
                break;
            }

            const bool broken = masters_watch_state_->broken;
            masters_watch_state_->dirty = false;
            masters_watch_state_->broken = false;
            lock.unlock();

            // The election waiter follows only its predecessor. Other
            // membership events refresh local data-plane dependencies.
            if (IsLeader()) {
                NotifyRebalanceControlChanged();
            }
            // 成员集变化：即使本机角色不变（仍是 standby），也要通知 delegate
            // 重新从最新成员列表本地推导回放源（替代已删除的 kv_view watch）。
            if (delegate_) {
                delegate_->OnMembershipChanged();
            }
            NotifySlotsChanged();

            if (broken) {
                // 清理已断开的 watch 后重新注册。
                break;
            }
        }
        (void)EtcdViewStore::StopWatchMasters(config_.cluster_namespace,
                                             kWatchStopTimeoutMs);
    }
}

void CvmController::RingSlotsWatchLoop() {
    while (running_.load()) {
        if (!RefreshRingSlotsCache()) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
            continue;
        }
        if (!running_.load()) {
            break;
        }
        ReconcileRole();
        NotifySlotsChanged();
        NotifyRebalanceControlChanged();
        {
            std::lock_guard<std::mutex> lock(ring_slots_watch_state_->mutex);
            ring_slots_watch_state_->dirty = false;
            ring_slots_watch_state_->broken = false;
        }
        const auto err = EtcdViewStore::WatchRingSlots(
            config_.cluster_namespace, GetCachedRingSlotsRevision() + 1, this,
            &CvmController::RingSlotWatchCallback);
        if (err != ErrorCode::OK) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
            continue;
        }
        // Rebuild from a fresh range snapshot even if the watch stays quiet
        // or continuously delivers events. The next watch resumes after that
        // snapshot, and a failed snapshot leaves the previous cache in place.
        const auto reconcile_at =
            std::chrono::steady_clock::now() + kRingSlotsReconcileInterval;
        while (running_.load()) {
            std::unique_lock<std::mutex> lock(ring_slots_watch_state_->mutex);
            ring_slots_watch_state_->cv.wait_until(lock, reconcile_at, [this] {
                return ring_slots_watch_state_->dirty || !running_.load();
            });
            if (!running_.load() || ring_slots_watch_state_->broken ||
                std::chrono::steady_clock::now() >= reconcile_at) {
                break;
            }
            ring_slots_watch_state_->dirty = false;
            lock.unlock();
            ReconcileRole();
            NotifySlotsChanged();
            NotifyRebalanceControlChanged();
        }
        (void)EtcdViewStore::StopWatchRingSlots(config_.cluster_namespace,
                                               kWatchStopTimeoutMs);
    }
}

void CvmController::RingSlotWatchCallback(void* ctx, const char* key,
                                          size_t key_size, const char* value,
                                          size_t value_size, int event_type,
                                          int64_t mod_revision) {
    auto& self = *static_cast<CvmController*>(ctx);
    if (event_type == 0 || event_type == 1) {
        uint32_t rank = 0;
        RingSlotAssign assignment;
        if (mod_revision > 0 &&
            ParseRankFromRingSlotKey(
                std::string_view(key, key_size),
                RingSlotAssignPrefix(self.config_.cluster_namespace), rank) &&
            (event_type == 1 || (EtcdViewStore::DeserializeRingSlotAssign(
                                     std::string(value, value_size),
                                     assignment) == ErrorCode::OK &&
                                 assignment.rank == rank))) {
            {
                std::lock_guard<std::mutex> lock(self.ring_slots_mutex_);
                if (self.ring_slot_group_count_ == 0) {
                    WatchCallback(self.ring_slots_watch_state_.get(), nullptr,
                                  0, nullptr, 0, kWatchEventBroken,
                                  mod_revision);
                    return;
                }
                if (mod_revision <= self.ring_snapshot_revision_ ||
                    mod_revision < self.ring_slots_revision_) {
                    return;
                }
                if (event_type == 1) {
                    self.ring_slots_cache_.erase(rank);
                } else {
                    assignment.mod_revision = mod_revision;
                    self.ring_slots_cache_.insert_or_assign(
                        rank, std::move(assignment));
                    self.ring_slots_model_seen_.store(
                        true, std::memory_order_relaxed);
                }
                self.ring_slots_revision_ = mod_revision;
                ++self.ring_slots_generation_;
            }
            WatchCallback(self.ring_slots_watch_state_.get(), key, key_size,
                          value, value_size, event_type, mod_revision);
            return;
        }
    }
    WatchCallback(self.ring_slots_watch_state_.get(), nullptr, 0, nullptr, 0,
                  kWatchEventBroken, mod_revision);
}

bool CvmController::RefreshRingSlotsCache() {
    // G 与归属记录分两次读，非原子；G 创建后恒不变（§16.8 前提），读到
    // 旧值 G' 也只是短暂用旧段界，下一轮兜底刷新收敛。
    // 模型已启用（曾 seen）但本轮 refresh 失败：数据面正在用旧视图服务，
    // 是幽灵写风险的直接前置信号——节流 WARNING（30s 一条，防 etcd 持续
    // 抖动时 watch 重连反复刷新导致刷屏）。
    const auto warn_stale_if_seen = [this] {
        if (!ring_slots_model_seen_.load(std::memory_order_relaxed)) {
            return;  // 旧集群（从未 seen）：Load 失败属预期，不告警
        }
        const int64_t now_ms = std::chrono::duration_cast<
            std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count();
        const int64_t last =
            last_stale_cache_warn_ms_.load(std::memory_order_relaxed);
        if (now_ms - last < 30000) {
            return;
        }
        int64_t expected = last;  // compare_exchange 需可变引用
        if (last_stale_cache_warn_ms_.compare_exchange_strong(
                expected, now_ms, std::memory_order_relaxed)) {
            LOG(WARNING) << "CvmController ring_slots cache stale "
                            "(etcd unreachable), serving with old view: "
                            "master_id="
                         << config_.master_id
                         << ", cached_ranks=" << [this] {
                                std::lock_guard<std::mutex> lock(
                                    ring_slots_mutex_);
                                return ring_slots_cache_.size();
                            }();
        }
    };
    RingMeta meta;
    ViewVersionId version = 0;
    ErrorCode err = EtcdViewStore::LoadClusterMeta(
        config_.cluster_namespace, meta, version);
    if (err != ErrorCode::OK) {
        // etcd 瞬时不可用：整体保留旧缓存（G 与归属保持一致），宁可旧
        // 不可无。否则 G 会落 0 覆盖掉已缓存的正确值。
        warn_stale_if_seen();
        return false;
    }
    if (meta.slot_count != SlotCount()) {
        LOG(ERROR) << "CvmController ring metadata slot count mismatch: cluster="
                   << meta.slot_count << ", local=" << SlotCount()
                   << ", keeping the previous routing view";
        warn_stale_if_seen();
        return false;
    }
    uint32_t group_count = meta.slot_group_count;
    if (group_count > SlotCount()) {
        LOG(ERROR) << "CvmController invalid ring metadata: groups="
                   << group_count << ", slot_count=" << SlotCount()
                   << ", keeping the previous routing view";
        warn_stale_if_seen();
        return false;
    }

    std::vector<RingSlotAssign> assigns;
    if (EtcdViewStore::LoadAllRingSlotAssigns(config_.cluster_namespace,
                                              assigns,
                                              version) != ErrorCode::OK) {
        // 新集群尚无 ring_slots 记录属预期（P2 shadow write 未启用时
        // 恒空），Load 失败也保留旧缓存——宁可旧，不可无。
        warn_stale_if_seen();
        return false;
    }
    if (!assigns.empty()) {
        // 模型启用标记（只置位不回落）：数据面幽灵写告警的门控依据。
        ring_slots_model_seen_.store(true, std::memory_order_relaxed);
    }

    std::map<uint32_t, RingSlotAssign> next;
    for (auto& a : assigns) {
        next.emplace(a.rank, std::move(a));
    }

    std::lock_guard<std::mutex> lock(ring_slots_mutex_);
    if (version < ring_slots_revision_) {
        return true;
    }
    // 归属变更可见性（仅变化时打印，锁内 diff 防并发交错误报）：
    //   模型启用 / 记录消失 → 单行事件日志；
    //   两者皆非空 → 聚合 rank 级 old→new（晋升 CAS / reshard / 人工改
    //   写的唯一观测点，G 条一行汇总，不逐 slot、不随 5s 周期刷屏）。
    if (!next.empty() && ring_slots_cache_.empty()) {
        LOG(INFO) << "CvmController ring_slots model active: master_id="
                  << config_.master_id << ", groups=" << group_count
                  << ", ranks=" << next.size();
    } else if (next.empty() && !ring_slots_cache_.empty()) {
        LOG(WARNING) << "CvmController ring_slots records vanished "
                        "(rollback or cleanup): master_id="
                     << config_.master_id
                     << ", previous_ranks=" << ring_slots_cache_.size();
    } else {
        std::vector<std::string> changes;
        for (const auto& [rank, a] : next) {
            const auto it = ring_slots_cache_.find(rank);
            if (it == ring_slots_cache_.end()) {
                changes.push_back(std::to_string(rank) + ":+" +
                                  a.primary_id);
            } else if (it->second.primary_id != a.primary_id) {
                changes.push_back(std::to_string(rank) + ":" +
                                  it->second.primary_id + "->" +
                                  a.primary_id);
            }
        }
        for (const auto& [rank, a] : ring_slots_cache_) {
            if (!next.count(rank)) {
                changes.push_back(std::to_string(rank) + ":" +
                                  a.primary_id + "->(removed)");
            }
        }
        if (!changes.empty()) {
            LOG(INFO) << "CvmController ring_slots ownership change: "
                         "master_id="
                      << config_.master_id << ", groups=" << group_count
                      << ", [" << JoinIds(changes) << "]";
        }
    }
    ring_slot_group_count_ = group_count;
    ring_slots_cache_ = std::move(next);
    // 与缓存同一临界区同步 revision（LoadAllRingSlotAssigns 的 range read
    // header ModRevision），保证 route_epoch 门控数据（cvm_ring_revision_）
    // 与 assigns 视图一致；Load 失败路径在上方提前 return，旧值随旧缓存一并
    // 保留（宁可旧，不可无——与 G/ranks 的失败语义对齐）。
    ring_slots_revision_ = version;
    ring_snapshot_revision_ = version;
    ++ring_slots_generation_;
    return true;
}

int64_t CvmController::GetCachedRingSlotsRevision() {
    std::lock_guard<std::mutex> lock(ring_slots_mutex_);
    return ring_slots_revision_;
}

uint64_t CvmController::GetCachedRingSlotsGeneration() {
    std::lock_guard<std::mutex> lock(ring_slots_mutex_);
    return ring_slots_generation_;
}

bool CvmController::GetCachedRingSlotAssign(uint32_t rank,
                                            RingSlotAssign& out) {
    std::lock_guard<std::mutex> lock(ring_slots_mutex_);
    const auto it = ring_slots_cache_.find(rank);
    if (it == ring_slots_cache_.end()) {
        return false;
    }
    out = it->second;
    return true;
}

uint32_t CvmController::GetCachedSlotGroupCount() {
    std::lock_guard<std::mutex> lock(ring_slots_mutex_);
    return ring_slot_group_count_;
}

bool CvmController::HasCachedRingSlotAssigns() {
    std::lock_guard<std::mutex> lock(ring_slots_mutex_);
    return !ring_slots_cache_.empty();
}

// ---- RingSlotsView（关系查询实现，语义与原散落谓词逐一对照）----

bool RingSlotsView::is_primary(const std::string& id) const {
    for (const auto& a : assigns_) {
        if (a.primary_id == id) return true;
    }
    return false;
}

bool RingSlotsView::is_migration_target(const std::string& id) const {
    // 仅 kMigrating 状态认 migrating_to（与原散落谓词的状态门控一致，
    // 防 kStable 残留值误判——当前 CAS 切 kStable 时强制清空该字段，
    // 门控为防御性保留）。
    for (const auto& a : assigns_) {
        if (!a.migrating_to_id.empty() && a.migrating_to_id == id) {
            return true;
        }
    }
    return false;
}

bool RingSlotsView::is_standby(const std::string& id,
                               uint32_t* out_rank) const {
    for (const auto& a : assigns_) {
        for (const auto& s : a.standby_ids) {
            if (s == id) {
                if (out_rank) *out_rank = a.rank;
                return true;
            }
        }
    }
    return false;
}

bool RingSlotsView::is_assigned(const std::string& id) const {
    for (const auto& a : assigns_) {
        if (a.primary_id == id) return true;
        for (const auto& s : a.standby_ids) {
            if (s == id) return true;
        }
    }
    return is_migration_target(id);  // 含 kMigrating 状态门控
}

std::string RingSlotsView::paired_primary_of(const std::string& id) const {
    for (const auto& a : assigns_) {
        for (const auto& s : a.standby_ids) {
            if (s == id) return a.primary_id;
        }
    }
    return {};
}

RingSlotsView CvmController::BuildRingSlotsView() {
    std::lock_guard<std::mutex> lock(ring_slots_mutex_);
    std::vector<RingSlotAssign> snapshot;
    snapshot.reserve(ring_slots_cache_.size());
    for (const auto& [rank, assign] : ring_slots_cache_) {
        snapshot.push_back(assign);  // map 按序遍历 = rank 升序
    }
    // assigns 与 G 同锁拷入快照，消费方不会观测到两者错配。
    return RingSlotsView(std::move(snapshot), ring_slot_group_count_,
                         static_cast<uint64_t>(ring_slots_revision_));
}

void CvmController::KeepaliveLoop() {
    const auto lease = lease_id_.load();
    while (running_.load() && lease == lease_id_.load()) {
        const auto sent = SteadyNowMs();
        if (EtcdHelper::KeepAliveOnce(lease, 800) == ErrorCode::OK &&
            lease == lease_id_.load()) {
            last_keepalive_ok_ms_.store(sent);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }
}

bool CvmController::LoadRankedMembers(std::vector<MasterRegistration>& out,
                                      ViewVersionId* read_revision) {
    std::vector<MasterRegistration> masters;
    ViewVersionId version = 0;
    ErrorCode err = EtcdViewStore::LoadAllMasters(config_.cluster_namespace,
                                                  masters, version);
    if (err != ErrorCode::OK) {
        LOG(WARNING) << "CvmController load masters failed: " << err
                     << ", master_id=" << config_.master_id;
        return false;
    }

    // 收集所有存活 master（含本机）作为候选，按「先到先得」排序：etcd
    // create_revision 升序（谁先注册谁排前），revision 缺失时回退 master_id。
    // create_revision 由 etcd 全局单调分配，不存在本地时钟偏差，节点/客户端
    // 可字节级一致地推导出相同 primary 序列（见 MasterRegistrationRankLess）。
    out.clear();
    out.reserve(masters.size());
    for (const auto& m : masters) {
        if (!m.master_id.empty()) {
            out.push_back(m);
        }
    }

    std::sort(out.begin(), out.end(), MasterRegistrationRankLess);
    if (read_revision) {
        *read_revision = version;
    }
    return true;
}

void CvmController::LogMembershipChange(
    const std::vector<MasterRegistration>& members) {
    std::vector<std::string> ids;
    ids.reserve(members.size());
    for (const auto& m : members) {
        if (!m.master_id.empty()) {
            ids.push_back(m.master_id);
        }
    }
    // LoadRankedMembers 已按 create_revision 排序，ids 继承该顺序。成员集未变则不打
    // 日志（watch 可能因等值事件重复唤醒）。
    if (ids == last_member_ids_) {
        return;
    }

    std::set<std::string> prev(last_member_ids_.begin(), last_member_ids_.end());
    std::set<std::string> cur(ids.begin(), ids.end());
    std::vector<std::string> joined;
    std::vector<std::string> left;
    for (const auto& id : ids) {
        if (!prev.count(id)) {
            joined.push_back(id);
        }
    }
    for (const auto& id : last_member_ids_) {
        if (!cur.count(id)) {
            left.push_back(id);
        }
    }

    const size_t primary_count =
        std::min<size_t>(ids.size(), config_.submaster_count);
    std::vector<std::string> primaries(ids.begin(),
                                       ids.begin() + primary_count);

    LOG(INFO) << "CvmController membership change: master_id="
              << config_.master_id << ", joined=" << JoinIds(joined)
              << ", left=" << JoinIds(left)
              << ", primaries=" << JoinIds(primaries);

    last_member_ids_ = std::move(ids);
}

MasterRole CvmController::ComputeDesiredRole() {
    const auto view = BuildRingSlotsView();
    return view.is_primary(config_.master_id) ||
                   view.is_migration_target(config_.master_id)
               ? MasterRole::kPrimary
               : MasterRole::kStandby;
}

// Admin Metrics 拉取式低频只读视图：计数口径与 JoinAsStandby 一致
//（standby_ids 中任一成员存活即视为已配对）。uncovered 只度量
// 「primary 存活但零存活 standby」的稳态缺口；primary 死亡与迁移中
// 的 rank 属瞬态，单列不计入。
std::string CvmController::GetStandbyCoverageSummary() {
    std::vector<MasterRegistration> members;
    if (!LoadRankedMembers(members) || members.empty()) {
        return "unavailable";
    }
    const RingSlotsView view = BuildRingSlotsView();
    if (!view.active()) {
        return "inactive";
    }
    int total = 0, covered = 0, primary_dead = 0, migrating = 0;
    for (const auto& a : view.assigns()) {
        ++total;
        if (a.primary_id.empty() || !IsMemberAlive(members, a.primary_id)) {
            ++primary_dead;
            continue;
        }
        if (static_cast<SlotState>(a.state) == SlotState::kMigrating) {
            ++migrating;
            continue;
        }
        bool has_live_standby = false;
        for (const auto& sid : a.standby_ids) {
            if (IsMemberAlive(members, sid)) {
                has_live_standby = true;
                break;
            }
        }
        if (has_live_standby) {
            ++covered;
        }
    }
    return "ranks=" + std::to_string(total) + ", covered=" +
           std::to_string(covered) + ", uncovered=" +
           std::to_string(total - covered - primary_dead - migrating) +
           ", primary_dead=" + std::to_string(primary_dead) +
           ", migrating=" + std::to_string(migrating);
}

std::string CvmController::GetPrimaryAddress() {
    std::vector<MasterRegistration> members;
    if (!LoadRankedMembers(members) || members.empty()) {
        return "";
    }
    // 排名第一的成员是集群中最早的 primary。若本机就是它，则无需（也不能）
    // 把自己当作回放源，返回空字符串让调用方保持纯 standby。
    if (members.front().master_id == config_.master_id) {
        return "";
    }
    return members.front().address;
}

std::vector<MasterRegistration> CvmController::GetBindingSources() {
    // ring_slots 配对优先（§16.15.1）：本机是某 rank 的配对 standby 时，
    // 回放源即该 rank 的 primary（1:1 配对，晋升即继承）。全量回放仅
    // 在旧模型下才需要。
    std::vector<MasterRegistration> members;
    if (!LoadRankedMembers(members) || members.empty()) {
        return {};
    }

    const RingSlotsView view = BuildRingSlotsView();
    if (view.active() && !view.is_primary(config_.master_id)) {
        const std::string paired_primary_id =
            view.paired_primary_of(config_.master_id);
        if (!paired_primary_id.empty() &&
            paired_primary_id != config_.master_id) {
            for (const auto& m : members) {
                if (m.master_id == paired_primary_id) {
                    LOG(INFO) << "CvmController standby pairing (ring_slots): "
                                 "master_id="
                              << config_.master_id << ", paired_primary="
                              << paired_primary_id;
                    return {m};
                }
            }
            // 配对 primary 已死（尚未晋升）：暂无回放源，等 ReconcileRole 晋升。
            return {};
        }
    }
    // 缓存空 / 本机不在配对中：回退现行均分区间 + 环推导。

    const size_t primary_count =
        std::min<size_t>(members.size(), config_.submaster_count);

    // 本机在「先到先得」（create_revision 稳定排序）列表中的位置。
    size_t my_index = members.size();
    for (size_t i = 0; i < members.size(); ++i) {
        if (members[i].master_id == config_.master_id) {
            my_index = i;
            break;
        }
    }
    // 未注册 / 本机已是 primary：不作为 standby 回放。
    if (my_index == members.size() || my_index < primary_count) {
        return {};
    }

    const size_t standby_count = members.size() - primary_count;
    if (standby_count == 0) {
        return {};
    }
    const size_t standby_rank = my_index - primary_count;

    // 本 standby 负责的 slot 区间 [start, end)，与其它 standby 均分。
    const uint16_t start = static_cast<uint16_t>(standby_rank * SlotCount() /
                                                 standby_count);
    const uint16_t end = static_cast<uint16_t>((standby_rank + 1) * SlotCount() /
                                               standby_count);

    // 本地一致性哈希环：primary_ids = 排序去重后的前 submaster_count 个成员，
    // 与服务端/客户端完全一致（slot_hash.h）。
    std::vector<std::string> primary_ids;
    primary_ids.reserve(primary_count);
    for (size_t i = 0; i < primary_count; ++i) {
        primary_ids.push_back(members[i].master_id);
    }

    // 求出负责区间内每个 slot 的 primary owner（确定性推导）。
    std::set<std::string> owner_ids;
    for (uint16_t slot = start; slot < end; ++slot) {
        const std::string owner = ResolveSlotOwnerOnRing(primary_ids, slot);
        if (!owner.empty() && owner != config_.master_id) {
            owner_ids.insert(owner);
        }
    }

    // 映射 owner master_id -> MasterRegistration（含 address）。
    std::vector<MasterRegistration> sources;
    sources.reserve(owner_ids.size());
    for (const auto& m : members) {
        if (owner_ids.count(m.master_id)) {
            sources.push_back(m);
        }
    }
    if (!sources.empty()) {
        LOG(INFO) << "CvmController standby binding done: master_id="
                  << config_.master_id << ", slot_range=[" << start << ","
                  << end << "), source_count=" << sources.size();
    }
    return sources;
}

ErrorCode CvmController::ReportRankReady(uint32_t rank, uint64_t epoch,
                                         bool history_lost) {
    if (IsSelfFenced()) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    RingSlotAssign assign;
    if (!GetCachedRingSlotAssign(rank, assign) || assign.mod_revision <= 0 ||
        assign.epoch != epoch ||
        assign.state != static_cast<int32_t>(SlotState::kMigrating) ||
        (assign.migrating_to_id.empty()
             ? assign.primary_id
             : assign.migrating_to_id) != config_.master_id) {
        return ErrorCode::STALE_ROUTE;
    }
    const auto key = RankReadyKey(config_.cluster_namespace, rank);
    const auto value = config_.master_id + "|" +
                       std::to_string(assign.mod_revision) + "|" +
                       std::to_string(registration_revision_.load()) +
                       (history_lost ? "|cold" : "");
    const auto lease = lease_id_.load();
    std::lock_guard<std::mutex> lock(rank_ready_mutex_);
    const auto prior = reported_rank_ready_.find(rank);
    if (prior != reported_rank_ready_.end() && prior->second == value) {
        return ErrorCode::OK;
    }
    const auto err = EtcdHelper::PutWithLease(
        key.data(), key.size(), value.data(), value.size(), lease);
    if (err == ErrorCode::OK) {
        reported_rank_ready_.insert_or_assign(rank, value);
        leader_inputs_generation_.fetch_add(1);
        NotifyRebalanceControlChanged();
    }
    return err;
}

bool CvmController::StandbyMutualPairingEnabled() {
    return MutualPairingToggleEnabled();
}

CvmWriteFence CvmController::WriteFence() const {
    std::lock_guard<std::mutex> lock(leader_mutex_);
    if (!is_leader_.load() || leader_id_ != config_.master_id ||
        leader_create_revision_ != registration_revision_.load()) {
        return {};
    }
    return {leader_id_, leader_create_revision_};
}

bool CvmController::ReconcileAssignments(
    const std::vector<MasterRegistration>& members) {
    const auto fence = WriteFence();
    if (fence.term <= 0 || members.empty()) {
        return false;
    }
    const auto& ns = config_.cluster_namespace;
    const auto now = std::chrono::steady_clock::now();
    auto view = BuildRingSlotsView();
    auto group_count = view.group_count();
    if (group_count == 0) {
        std::vector<std::pair<std::string, EtcdRevisionId>> identities;
        for (const auto& m : members) {
            identities.emplace_back(m.master_id, m.create_revision);
        }
        if (identities != bootstrap_members_) {
            bootstrap_members_ = std::move(identities);
            bootstrap_members_since_ = now;
        }
        if (now - bootstrap_members_since_ < config_.bootstrap_quiet_period) {
            return false;
        }
        const auto groups = ResolvePartitionCountPolicy(
            config_.submaster_count, config_.expected_submaster_count,
            members.size(), SlotCount());
        if (groups != config_.submaster_count) {
            LOG(WARNING) << "Bootstrapping slot_group_count=" << groups
                         << " from submaster_count=" << config_.submaster_count
                         << " and " << members.size() << " live submasters";
        }
        const RingMeta meta{groups, groups, SlotCount()};
        if (EtcdViewStore::SaveClusterMeta(ns, meta, fence) != ErrorCode::OK ||
            !RefreshRingSlotsCache()) {
            return false;
        }
        view = BuildRingSlotsView();
        group_count = view.group_count();
    }
    if (members.size() > group_count &&
        members.size() != last_over_capacity_members_) {
        LOG(WARNING)
            << members.size() << " submasters for " << group_count
            << " groups. Increasing the group count requires a new namespace";
    }
    last_over_capacity_members_ = members.size();

    const auto& assignments = view.assigns();
    std::map<std::string, EtcdRevisionId> live;
    std::map<std::string, std::string> addresses;
    std::map<std::string, size_t> owner_load;
    for (const auto& m : members) {
        live[m.master_id] = m.create_revision;
        addresses[m.master_id] =
            m.host_id.empty() ? HostOfAddress(m.address) : m.host_id;
        owner_load[m.master_id] = 0;
    }
    std::set<uint32_t> existing;
    for (const auto& a : assignments) {
        existing.insert(a.rank);
        if (live.count(a.primary_id)) {
            ++owner_load[a.primary_id];
        }
    }
    const auto standby_for = [&](uint32_t rank, const std::string& owner) {
        std::vector<std::string> candidates;
        if (!StandbyMutualPairingEnabled() || members.size() <= 1) {
            return candidates;
        }
        const auto current = std::find_if(
            members.begin(), members.end(),
            [&](const MasterRegistration& m) { return m.master_id == owner; });
        if (current == members.end()) {
            return candidates;
        }
        const size_t n = members.size() - 1;
        const auto index = static_cast<size_t>(current - members.begin());
        for (size_t i = 0; i < n && candidates.size() < config_.standby_copies;
             ++i) {
            const auto& id =
                members[(index + 1 + ((rank + i) % n)) % members.size()]
                    .master_id;
            if (!SamePrimaryHost(owner, id, addresses) &&
                std::none_of(candidates.begin(), candidates.end(),
                             [&](const auto& other) {
                                 return SamePrimaryHost(other, id, addresses);
                             })) {
                candidates.push_back(id);
            }
        }
        return candidates;
    };
    bool changed = false;
    for (uint32_t rank = 0; rank < group_count && running_.load(); ++rank) {
        if (existing.count(rank)) {
            continue;
        }
        RingSlotAssign initial;
        initial.rank = rank;
        initial.primary_id = members[rank % members.size()].master_id;
        initial.standby_ids = standby_for(rank, initial.primary_id);
        initial.epoch = 1;
        if (EtcdViewStore::CreateRingSlotAssign(ns, initial, fence) !=
            ErrorCode::OK) {
            return changed;
        }
        changed = true;
    }
    if (changed) {
        return true;
    }

    if (!oplog_fences_initialized_) {
        std::map<uint32_t, std::string> fences;
        if (EtcdViewStore::LoadRankOpLogFences(ns, fences) != ErrorCode::OK) {
            return false;
        }
        for (const auto& a : assignments) {
            const auto current = fences.find(a.rank);
            if (current != fences.end() &&
                current->second == RankOpLogFenceValue(a.primary_id, a.epoch)) {
                continue;
            }
            RingSlotAssign persisted;
            if (EtcdViewStore::CASSwitchRingSlotOwner(
                    ns, a, a.primary_id, static_cast<SlotState>(a.state),
                    a.migrating_to_id, persisted, nullptr, fence,
                    a.recovery_source_id) != ErrorCode::OK) {
                return changed;
            }
            changed = true;
        }
        oplog_fences_initialized_ = true;
    }
    std::set<uint32_t> reshard_ranks;
    for (const auto& intent : leader_intents_) {
        reshard_ranks.insert(intent.rank);
    }
    enum class Readiness { kPending, kReady, kHistoryLost };
    const auto ready = [&](const RingSlotAssign& a, const std::string& id) {
        const auto term = live.find(id);
        if (term == live.end()) {
            return Readiness::kPending;
        }
        const auto report = leader_readiness_.find(a.rank);
        if (report == leader_readiness_.end() || a.mod_revision <= 0) {
            return Readiness::kPending;
        }
        const auto& value = report->second;
        const auto expected = id + "|" + std::to_string(a.mod_revision) + "|" +
                              std::to_string(term->second);
        if (value == expected) {
            return Readiness::kReady;
        }
        return value == expected + "|cold" ? Readiness::kHistoryLost
                                           : Readiness::kPending;
    };
    for (const auto& a : assignments) {
        RingSlotAssign result;
        const auto record = std::make_pair(a.primary_id, a.rank);
        const bool migrating =
            a.state == static_cast<int32_t>(SlotState::kMigrating);
        if (!live.count(a.primary_id)) {
            const auto since =
                dead_primary_since_.try_emplace(record, now).first;
            const auto elapsed = now - since->second;
            if (elapsed < std::chrono::seconds(1)) {
                continue;
            }
            std::string next;
            const bool window_expired = elapsed >= kDeadPrimaryTakeoverTimeout;
            bool has_live_standby = false;
            for (const auto& id : a.standby_ids) {
                if (!live.count(id)) {
                    continue;
                }
                has_live_standby = true;
                if (!config_.enable_partition_oplog ||
                    StandbyNearDurable(ns, a.rank, id,
                                       config_.standby_max_lag_batches)) {
                    next = id;
                    break;
                }
            }
            if (next.empty()) {
                if (!CanStartColdTakeover(has_live_standby, window_expired)) {
                    continue;
                }
                const auto least =
                    std::min_element(members.begin(), members.end(),
                                     [&](const auto& l, const auto& r) {
                                         return owner_load.at(l.master_id) <
                                                owner_load.at(r.master_id);
                                     });
                next = least->master_id;
            }
            auto backups = standby_for(a.rank, next);
            if (EtcdViewStore::CASSwitchRingSlotOwner(
                    ns, a, next, SlotState::kMigrating, {}, result, &backups,
                    fence, a.primary_id, true) == ErrorCode::OK) {
                ++owner_load[next];
                leader_inputs_generation_.fetch_add(1);
                dead_primary_since_.erase(since);
                next_snapshot_check_[a.rank] = now;
                changed = true;
            }
            continue;
        }
        dead_primary_since_.erase(record);
        if (migrating) {
            if (!a.migrating_to_id.empty()) {
                const bool installed = a.primary_id == a.migrating_to_id;
                if (ready(a, a.migrating_to_id) == Readiness::kReady &&
                    (installed || !config_.enable_partition_oplog ||
                     StandbyNearDurable(ns, a.rank, a.migrating_to_id, 0))) {
                    auto backups = standby_for(a.rank, a.migrating_to_id);
                    if (EtcdViewStore::CASSwitchRingSlotOwner(
                            ns, a, a.migrating_to_id,
                            installed ? SlotState::kStable
                                      : SlotState::kMigrating,
                            installed ? std::string{} : a.migrating_to_id,
                            result, &backups, fence, {},
                            installed) == ErrorCode::OK) {
                        next_snapshot_check_[a.rank] = now;
                        changed = true;
                    }
                }
            } else {
                const auto status = ready(a, a.primary_id);
                if (status == Readiness::kReady) {
                    changed =
                        EtcdViewStore::CASSwitchRingSlotOwner(
                            ns, a, a.primary_id, SlotState::kStable, {}, result,
                            nullptr, fence, {}, true) == ErrorCode::OK ||
                        changed;
                } else if (status == Readiness::kHistoryLost) {
                    const auto key = BuildDurablePrefixKey(
                        ns, PartitionOpLogSourceId(a.rank));
                    std::string raw;
                    EtcdRevisionId revision = 0;
                    DurablePrefix cursor;
                    if (EtcdHelper::Get(key.data(), key.size(), raw,
                                        revision) == ErrorCode::OK &&
                        DecodeDurablePrefix(raw, &cursor) &&
                        EtcdViewStore::CASSwitchRingSlotOwner(
                            ns, a, a.primary_id, SlotState::kMigrating, {},
                            result, nullptr, fence, a.recovery_source_id, true,
                            &raw) == ErrorCode::OK) {
                        std::string estimate;
                        const auto estimate_key =
                            RankObjectEstimateKey(ns, a.rank);
                        if (EtcdHelper::Get(estimate_key.data(),
                                            estimate_key.size(), estimate,
                                            revision) != ErrorCode::OK) {
                            estimate = "unavailable";
                        }
                        LOG(ERROR)
                            << "Cold cache after missing partition history"
                            << " rank=" << a.rank << ", owner=" << a.primary_id
                            << ", old_epoch=" << a.epoch
                            << ", new_epoch=" << result.epoch
                            << ", durable_batch=" << cursor.batch_id
                            << ", estimated_lost_objects=" << estimate;
                        next_snapshot_check_[a.rank] = now;
                        changed = true;
                    }
                }
            }
            continue;
        }
        if (a.migrating_to_id.empty() && !reshard_ranks.count(a.rank)) {
            auto backups = standby_for(a.rank, a.primary_id);
            if (backups != a.standby_ids) {
                changed = EtcdViewStore::CASSwitchRingSlotOwner(
                              ns, a, a.primary_id, SlotState::kStable, {},
                              result, &backups, fence) == ErrorCode::OK ||
                          changed;
            }
        }
    }
    return changed;
}

void CvmController::ReconcileRole() {
    const MasterRole desired = ComputeDesiredRole();
    MasterRole current = current_role_.load();
    if (desired == current) {
        return;
    }
    // CAS：membership_thread_ 与 masters_watch_thread_ 并发调用时，仅一个
    // 线程执行角色迁移与通知，避免重复 OnRoleChanged。
    if (!current_role_.compare_exchange_strong(current, desired)) {
        return;
    }
    LOG(INFO) << "CvmController role decision: master_id="
              << config_.master_id << ", current="
              << static_cast<int32_t>(current)
              << ", desired=" << static_cast<int32_t>(desired)
              << ", submaster_count=" << config_.submaster_count;
    (void)EtcdViewStore::UpdateMasterRole(config_.cluster_namespace,
                                          config_.master_id, desired,
                                          registration_revision_.load());
    if (delegate_) {
        delegate_->OnRoleChanged(desired);
    }
}

void CvmController::MembershipLoop() {
    // Each producer still owns its existing key. Watch changes to the small
    // control inputs so a leader can reload them once per change or reconnect.
    const std::string keys[] = {RankReadyPrefix(config_.cluster_namespace),
                                ReshardIntentPrefix(config_.cluster_namespace),
                                RebalanceControlKey(config_.cluster_namespace)};
    struct Subscription {
        CvmController* controller{nullptr};
        std::atomic<bool> broken{true};
        bool armed{false};
    };
    Subscription subscriptions[3];
    const auto callback = [](void* ctx, const char*, size_t, const char*,
                             size_t, int event, int64_t) {
        auto& subscription = *static_cast<Subscription*>(ctx);
        if (event == kWatchEventBroken) {
            subscription.broken.store(true);
        }
        subscription.controller->leader_inputs_generation_.fetch_add(1);
        if (subscription.controller->IsLeader()) {
            subscription.controller->NotifyRebalanceControlChanged();
        }
    };
    for (auto& subscription : subscriptions) {
        subscription.controller = this;
    }
    while (running_.load()) {
        ReconcileRole();
        for (size_t i = 0; i < std::size(keys) && running_.load(); ++i) {
            auto& subscription = subscriptions[i];
            if (!subscription.broken.exchange(false)) {
                continue;
            }
            const auto& key = keys[i];
            if (subscription.armed) {
                (void)EtcdHelper::StopWatchWithPrefix(key, kWatchStopTimeoutMs);
                subscription.armed = false;
                subscription.broken.store(false);
            }
            if (EtcdHelper::WatchWithPrefixFromRevision(
                    key.data(), key.size(), 0, &subscription, callback) !=
                ErrorCode::OK) {
                subscription.broken.store(true);
                continue;
            }
            subscription.armed = true;
            leader_inputs_generation_.fetch_add(1);
            if (IsLeader()) {
                NotifyRebalanceControlChanged();
            }
        }
        std::unique_lock<std::mutex> lock(membership_mutex_);
        membership_cv_.wait_for(lock, config_.sync_interval,
                                [this] { return !running_.load(); });
    }
    for (size_t i = 0; i < std::size(keys); ++i) {
        if (subscriptions[i].armed) {
            (void)EtcdHelper::StopWatchWithPrefix(keys[i], kWatchStopTimeoutMs);
        }
    }
}

bool CvmController::RefreshLeaderInputs() {
    const auto generation = leader_inputs_generation_.load();
    const auto now = std::chrono::steady_clock::now();
    if (generation == applied_leader_inputs_generation_ &&
        now < next_leader_inputs_refresh_) {
        return true;
    }
    const auto& ns = config_.cluster_namespace;
    ViewVersionId revision = 0;
    RebalanceControl control;
    std::string raw;
    std::vector<ReshardIntent> intents;
    std::map<uint32_t, std::string> readiness;
    const auto control_err =
        EtcdViewStore::LoadRebalanceControl(ns, control, raw);
    if ((control_err != ErrorCode::OK &&
         control_err != ErrorCode::ETCD_KEY_NOT_EXIST) ||
        EtcdViewStore::LoadAllReshardIntents(ns, intents, revision) !=
            ErrorCode::OK ||
        EtcdViewStore::LoadRankReadiness(ns, readiness) != ErrorCode::OK) {
        return false;
    }
    leader_control_ = std::move(control);
    leader_control_raw_ = std::move(raw);
    leader_control_absent_ = control_err == ErrorCode::ETCD_KEY_NOT_EXIST;
    leader_intents_ = std::move(intents);
    leader_readiness_ = std::move(readiness);
    applied_leader_inputs_generation_ = generation;
    next_leader_inputs_refresh_ = now + config_.sync_interval;
    return true;
}

std::string CvmController::GetLeaderId() const {
    std::lock_guard<std::mutex> lock(leader_mutex_);
    return leader_id_;
}

int64_t CvmController::GetMillisSinceLastKeepalive() const {
    return SteadyNowMs() - last_keepalive_ok_ms_.load();
}

bool CvmController::IsSelfFenced() const {
    if (!running_.load()) {
        return false;
    }
    const int64_t ttl_ms = config_.registration_lease_ttl_sec * 1000;
    const int64_t limit_ms =
        std::max<int64_t>(ttl_ms - config_.self_fence_margin.count(), 500);
    return keepalive_lost_.load() || !registration_reconciled_.load() ||
           GetMillisSinceLastKeepalive() >= limit_ms;
}

bool CvmController::AllowsCachedWrites() const {
    return running_.load() &&
           (!IsSelfFenced() ||
            (config_.allow_static_writes && etcd_unavailable_.load() &&
             SteadyNowMs() < static_proof_until_ms_.load() &&
             GetMillisSinceLastKeepalive() <
                 std::chrono::duration_cast<std::chrono::milliseconds>(
                     kStaticWriteBudget)
                     .count()));
}

size_t CvmController::ControlQuorum(
    const std::vector<MasterRegistration>& members) {
    std::set<std::string> voters;
    {
        std::lock_guard<std::mutex> lock(health_mutex_);
        for (const auto& m : health_topology_) voters.insert(m.master_id);
    }
    const auto view = BuildRingSlotsView();
    for (const auto& a : view.assigns()) {
        voters.insert(a.primary_id);
        voters.insert(a.standby_ids.begin(), a.standby_ids.end());
    }
    for (const auto& m : members) voters.insert(m.master_id);
    return std::max<size_t>(config_.expected_submaster_count, voters.size()) /
               2 +
           1;
}

void CvmController::HealthLoop() {
    InterMasterRpcClient client(/*control_probe=*/true);
    const auto key =
        MasterRegistrationKey(config_.cluster_namespace, config_.master_id);
    while (running_.load()) {
        if (GetMillisSinceLastKeepalive() < 1000 ||
            EtcdHelper::ProbeQuorum(key, 500)) {
            etcd_unavailable_.store(false);
            static_proof_until_ms_.store(0);
        } else {
            etcd_unavailable_.store(true);
            std::vector<MasterRegistration> topology;
            {
                std::lock_guard<std::mutex> lock(health_mutex_);
                topology = health_topology_;
            }
            const auto required = std::max<size_t>(2, ControlQuorum(topology));
            const auto probe_started = SteadyNowMs();
            size_t unavailable = 1;
            bool reachable_etcd = false;
            for (const auto& peer : topology) {
                if (peer.master_id == config_.master_id ||
                    peer.address.empty()) {
                    continue;
                }
                const auto result = client.ProbeEtcdOutage(
                    peer.address, config_.cluster_namespace, peer.master_id);
                if (result) {
                    unavailable += *result;
                    reachable_etcd = reachable_etcd || !*result;
                }
                if (!running_.load() || SteadyNowMs() - probe_started >= 1000) {
                    break;
                }
            }
            const bool proved = !reachable_etcd && unavailable >= required &&
                                SteadyNowMs() - probe_started < 1000;
            static_proof_until_ms_.store(proved ? probe_started + 1500 : 0);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }
}

bool CvmController::ReRegister() {
    EtcdLeaseId new_lease = 0;
    ErrorCode err = EtcdHelper::GrantLease(config_.registration_lease_ttl_sec,
                                           new_lease);
    if (err != ErrorCode::OK) {
        return false;
    }
    MasterRegistration reg;
    reg.master_id = config_.master_id;
    reg.address = config_.address;
    reg.host_id =
        ClientHostIdentityConfig::FromEnvironment(config_.address).host_id;
    reg.role = static_cast<int32_t>(current_role_.load());
    reg.registered_at_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count();
    EtcdRevisionId revision = 0;
    err = EtcdViewStore::RegisterMaster(config_.cluster_namespace, reg,
                                        new_lease, &revision);
    if (err != ErrorCode::OK) {
        (void)EtcdHelper::RevokeLease(new_lease);
        return false;
    }
    const auto old_lease = lease_id_.exchange(new_lease);
    if (keepalive_thread_.joinable()) {
        keepalive_thread_.join();
    }
    if (old_lease != 0) {
        (void)EtcdHelper::RevokeLease(old_lease);
    }
    registration_reconciled_.store(false);
    static_proof_until_ms_.store(0);
    registration_revision_.store(revision);
    last_keepalive_ok_ms_.store(0);
    keepalive_thread_ = std::thread([this]() { KeepaliveLoop(); });
    if (RefreshRingSlotsCache()) {
        ReconcileRole();
        registration_reconciled_.store(true);
    }
    if (delegate_) {
        delegate_->OnMembershipChanged();
    }
    LOG(WARNING) << "CvmController re-registered after lease loss: master_id="
                 << config_.master_id << ", lease_id=" << lease_id_.load();
    return true;
}

bool CvmController::RefreshLeadership(
    const std::vector<MasterRegistration>& members) {
    std::string leader;
    EtcdRevisionId leader_rev = 0;
    if (!members.empty()) {
        leader = members.front().master_id;
        leader_rev = members.front().create_revision;
    }
    const bool now_leader = leader == config_.master_id && leader_rev > 0 &&
                            leader_rev == registration_revision_.load();
    {
        std::lock_guard<std::mutex> lock(leader_mutex_);
        if (leader != leader_id_) {
            LOG(INFO) << "CvmController leader changed: " << leader_id_
                      << " -> " << leader << " (term=" << leader_rev
                      << "), self=" << config_.master_id;
        }
        leader_id_ = leader;
        leader_create_revision_ = leader_rev;
    }
    const bool was_leader = is_leader_.exchange(now_leader);
    if (now_leader && !was_leader) {
        member_first_seen_.clear();
        rebalance_inflight_.clear();
        bootstrap_members_.clear();
        dead_primary_since_.clear();
        rebalance_requested_ = true;
        oplog_fences_initialized_ = false;
        route_table_checked_ = false;
        leader_inputs_generation_.fetch_add(1);
        // On an existing ring, wait for an authoritative image in the new term.
        leader_ring_refresh_pending_ = GetCachedSlotGroupCount() != 0;
        LOG(INFO) << "CvmController became leader: master_id="
                  << config_.master_id << ", term=" << leader_rev;
    } else if (!now_leader && was_leader) {
        LOG(WARNING) << "CvmController lost leadership: master_id="
                     << config_.master_id;
    }
    return now_leader;
}

ErrorCode CvmController::PublishRouteTableIfMissing(
    const std::vector<MasterRegistration>& members) {
    const auto fence = WriteFence();
    if (fence.term <= 0) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    const auto& ns = config_.cluster_namespace;
    RouteTable current;
    std::string raw;
    const auto err = EtcdViewStore::LoadRouteTable(ns, current, raw);
    if (err != ErrorCode::ETCD_KEY_NOT_EXIST) {
        return err;
    }
    RingMeta meta;
    ViewVersionId revision = 0;
    std::vector<RingSlotAssign> assignments;
    if (EtcdViewStore::LoadClusterMeta(ns, meta, revision) != ErrorCode::OK ||
        meta.slot_group_count == 0 ||
        EtcdViewStore::LoadAllRingSlotAssigns(ns, assignments, revision) !=
            ErrorCode::OK ||
        assignments.empty()) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    auto next = BuildRouteTable(assignments, members, meta.slot_group_count,
                                meta.slot_count);
    next.version = 1;
    return EtcdViewStore::PublishRouteTable(
        ns, next, {}, true, MasterRegistrationKey(ns, fence.master_id),
        fence.term);
}

void CvmController::NotifyRebalanceControlChanged() {
    {
        std::lock_guard<std::mutex> lock(leader_cv_mutex_);
        leader_wake_ = true;
    }
    leader_cv_.notify_all();
}

void CvmController::TryRebalance(
    const std::vector<MasterRegistration>& members) {
    const auto fence = WriteFence();
    const auto view = BuildRingSlotsView();
    if (fence.term <= 0 || !view.active() || members.empty()) {
        return;
    }
    const auto& ns = config_.cluster_namespace;
    const auto& control = leader_control_;
    const auto& intents = leader_intents_;
    const auto now = std::chrono::steady_clock::now();
    std::set<std::pair<std::string, EtcdRevisionId>> live;
    for (const auto& m : members) {
        const auto identity = std::make_pair(m.master_id, m.create_revision);
        live.insert(identity);
        if (member_first_seen_.try_emplace(identity, now).second) {
            rebalance_requested_ = true;
        }
    }
    std::erase_if(member_first_seen_,
                  [&](const auto& item) { return !live.count(item.first); });

    std::set<uint32_t> inflight;
    std::set<std::string> receiving;
    bool recovering = false;
    for (const auto& assignment : view.assigns()) {
        // Takeover stages the new owner without a migration target. Only
        // planned moves reserve the rebalance budget and a receiver slot.
        if (!assignment.migrating_to_id.empty()) {
            inflight.insert(assignment.rank);
            receiving.insert(assignment.migrating_to_id);
        } else if (assignment.state ==
                   static_cast<int32_t>(SlotState::kMigrating)) {
            recovering = true;
        }
    }
    const auto find_rank = [&](uint32_t rank) -> const RingSlotAssign* {
        const auto& assignments = view.assigns();
        const auto it =
            std::lower_bound(assignments.begin(), assignments.end(), rank,
                             [](const auto& assignment, uint32_t id) {
                                 return assignment.rank < id;
                             });
        return it != assignments.end() && it->rank == rank ? &*it : nullptr;
    };
    for (const auto& intent : intents) {
        inflight.insert(intent.rank);
        receiving.insert(intent.target_primary_id);
        const auto since =
            rebalance_inflight_.try_emplace(intent.rank, now).first;
        const auto* assignment = find_rank(intent.rank);
        if (!assignment) {
            continue;
        }
        const auto& current = *assignment;
        if (current.primary_id == intent.target_primary_id &&
            current.migrating_to_id == current.primary_id &&
            (!IsMemberAlive(members, intent.source_primary_id) ||
             now - since->second > kRebalanceInflightTimeout)) {
            RingSlotAssign adoption;
            if (EtcdViewStore::CASSwitchRingSlotOwner(
                    ns, current, current.primary_id, SlotState::kMigrating,
                    std::string{}, adoption, nullptr, fence,
                    intent.source_primary_id, true) == ErrorCode::OK) {
                LOG(WARNING) << "Recovering interrupted post-cutover migration "
                             << "from the partition OpLog, rank=" << current.rank;
            }
            continue;
        }
        if (current.primary_id != intent.source_primary_id) {
            continue;
        }
        const bool failed = !IsMemberAlive(members, intent.target_primary_id) ||
                            now - since->second > kRebalanceInflightTimeout;
        if (failed) {
            RingSlotAssign rollback;
            if (EtcdViewStore::CASSwitchRingSlotOwner(
                    ns, current, current.primary_id, SlotState::kStable, {},
                    rollback, nullptr, fence, {}, true) == ErrorCode::OK) {
                auto& failures = rebalance_failures_[intent.rank];
                failures.push_back(now);
                std::erase_if(failures, [&](const auto& failure) {
                    return now - failure >= kRebalanceFailureWindow;
                });
                LOG(WARNING)
                    << "Rank migration rolled back rank=" << intent.rank
                    << ", failures=" << failures.size();
            }
        } else if (current.state == static_cast<int32_t>(SlotState::kStable)) {
            RingSlotAssign updated;
            auto backups = current.standby_ids;
            const auto& target = intent.target_primary_id;
            if (current.migrating_to_id != target) {
                if (std::find(backups.begin(), backups.end(), target) ==
                    backups.end()) {
                    backups.push_back(target);
                }
                (void)EtcdViewStore::CASSwitchRingSlotOwner(
                    ns, current, current.primary_id, SlotState::kStable, target,
                    updated, &backups, fence);
            } else if ((!config_.enable_partition_oplog ||
                        StandbyNearDurable(ns, current.rank, target,
                                           config_.standby_max_lag_batches)) &&
                       ReceiverMountReady(ns, current.primary_id, target)) {
                (void)EtcdViewStore::CASSwitchRingSlotOwner(
                    ns, current, current.primary_id, SlotState::kMigrating,
                    target, updated, nullptr, fence);
            }
        }
    }
    std::erase_if(rebalance_inflight_, [&](const auto& item) {
        return !inflight.count(item.first);
    });
    const bool forced = control.request_seq != last_rebalance_request_seq_;
    last_rebalance_request_seq_ = control.request_seq;
    rebalance_requested_ = rebalance_requested_ || forced;

    RebalanceControl next = control;
    std::erase_if(next.manual_queue, [&](const auto& request) {
        if (inflight.size() >= config_.rebalance_max_inflight ||
            receiving.count(request.target_id)) {
            return false;
        }
        if (inflight.count(request.rank)) {
            return std::any_of(
                intents.begin(), intents.end(), [&](const auto& intent) {
                    return intent.rank == request.rank &&
                           intent.target_primary_id == request.target_id;
                });
        }
        std::string detail;
        const auto* assignment = find_rank(request.rank);
        if (assignment &&
            assignment->state == static_cast<int32_t>(SlotState::kMigrating)) {
            return false;
        }
        const auto err = assignment ? StartRankMigration(*assignment, members,
                                                         request.target_id,
                                                         request.force, detail)
                                    : ErrorCode::ETCD_KEY_NOT_EXIST;
        if (err == ErrorCode::OK && detail != "target already owns this rank") {
            inflight.insert(request.rank);
            receiving.insert(request.target_id);
        }
        if (err == ErrorCode::INVALID_PARAMS ||
            err == ErrorCode::ETCD_KEY_NOT_EXIST) {
            LOG(WARNING) << "Cannot execute queued rank migration rank="
                         << request.rank << " target=" << request.target_id
                         << " detail=" << detail;
            return true;
        }
        return err == ErrorCode::OK;
    });
    if (next.manual_queue.size() != control.manual_queue.size()) {
        (void)EtcdViewStore::CASRebalanceControl(
            ns, next, leader_control_raw_, leader_control_absent_, &fence);
        leader_inputs_generation_.fetch_add(1);
    }

    if (control.paused || !rebalance_requested_ ||
        inflight.size() >= config_.rebalance_max_inflight) {
        return;
    }
    RebalanceInput input;
    input.assigns = view.assigns();
    input.members = members;
    input.pinned_ranks = inflight;
    for (const auto& p : control.pinned) input.pinned_ranks.insert(p.rank);
    for (const auto& [rank, failures] : rebalance_failures_) {
        if (std::count_if(failures.begin(), failures.end(), [&](const auto& t) {
                return now - t < kRebalanceFailureWindow;
            }) >= kRebalanceMaxFailures) {
            input.pinned_ranks.insert(rank);
        }
    }
    bool awaiting_member = false;
    for (const auto& m : members) {
        input.host_of[m.master_id] =
            m.host_id.empty() ? HostOfAddress(m.address) : m.host_id;
        if (receiving.count(m.master_id)) {
            continue;
        }
        if (forced ||
            now - member_first_seen_.at({m.master_id, m.create_revision}) >=
                config_.rebalance_join_stable) {
            input.eligible_receivers.insert(m.master_id);
        } else {
            awaiting_member = true;
        }
    }
    if (input.eligible_receivers.empty()) {
        return;
    }
    const auto move = PlanRebalanceStep(input);
    if (!move) {
        rebalance_requested_ =
            awaiting_member || !inflight.empty() || recovering;
        return;
    }
    std::string detail;
    const auto* assignment = find_rank(move->rank);
    if (!assignment) {
        return;
    }
    const auto err = StartRankMigration(*assignment, members, move->receiver_id,
                                        false, detail);
    if (err != ErrorCode::OK) {
        rebalance_failures_[move->rank].push_back(now);
        LOG(WARNING) << "Cannot start rebalance rank=" << move->rank
                     << " detail=" << detail;
    }
}

ErrorCode CvmController::StartRankMigration(
    const RingSlotAssign& assign,
    const std::vector<MasterRegistration>& members,
    const std::string& target_id, bool force, std::string& detail) {
    detail.clear();
    if (target_id.empty() || assign.mod_revision <= 0) {
        detail = "missing target or assignment revision";
        return ErrorCode::INVALID_PARAMS;
    }
    if (assign.primary_id == target_id) {
        detail = "target already owns this rank";
        return ErrorCode::OK;
    }
    if (static_cast<SlotState>(assign.state) == SlotState::kMigrating) {
        if (assign.migrating_to_id == target_id) {
            detail = "migration in progress";
            return ErrorCode::OK;
        }
        detail = "another migration in progress on this rank";
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }
    if (!IsMemberAlive(members, target_id)) {
        detail = "target not a live master";
        return ErrorCode::INVALID_PARAMS;
    }
    if (!IsMemberAlive(members, assign.primary_id)) {
        detail = "source primary not alive (handled by recovery paths)";
        return ErrorCode::INVALID_PARAMS;
    }
    if (!force) {
        std::map<std::string, std::string> address_by_master;
        for (const auto& m : members) {
            address_by_master.emplace(
                m.master_id,
                m.host_id.empty() ? HostOfAddress(m.address) : m.host_id);
        }
        for (const auto& sid : assign.standby_ids) {
            if (sid != target_id &&
                SamePrimaryHost(sid, target_id, address_by_master)) {
                detail = "target shares host with a standby of this rank";
                return ErrorCode::INVALID_PARAMS;
            }
        }
    }

    const ReshardIntent intent{assign.rank, assign.primary_id, target_id};
    const auto err = EtcdViewStore::CreateReshardIntent(
        config_.cluster_namespace, intent, WriteFence(), assign.mod_revision);
    if (err == ErrorCode::OK) {
        leader_inputs_generation_.fetch_add(1);
        detail = "migration queued";
    } else {
        detail = "could not persist migration intent";
    }
    return err;
}

void CvmController::ScheduleSnapshots(
    const std::vector<MasterRegistration>& members) {
    using namespace std::chrono;
    const auto now = steady_clock::now();
    if (now < next_snapshot_scan_) {
        return;
    }
    next_snapshot_scan_ = now + seconds(5);
    const auto fence = WriteFence();
    if (fence.term <= 0) {
        return;
    }
    const auto& ns = config_.cluster_namespace;
    const auto wall_ms =
        duration_cast<milliseconds>(system_clock::now().time_since_epoch())
            .count();
    const auto interval =
        seconds(std::max<uint64_t>(1, config_.snapshot_interval_seconds));
    const auto view = BuildRingSlotsView();
    std::vector<std::pair<RankSnapshotJob, std::string>> jobs;
    if (config_.enable_snapshots &&
        EtcdViewStore::LoadRankSnapshotJobs(ns, jobs) != ErrorCode::OK) {
        return;
    }
    std::set<uint32_t> inflight;
    std::set<std::string> executors;
    for (const auto& [job, raw] : jobs) {
        RingSlotAssign assignment;
        const bool valid = GetCachedRingSlotAssign(job.rank, assignment) &&
                           assignment.epoch == job.owner_epoch &&
                           job.leader_term == fence.term &&
                           IsMemberAlive(members, job.executor_id);
        std::string latest_raw;
        EtcdRevisionId revision = 0;
        const auto source = PartitionOpLogSourceId(job.rank);
        const auto key = ha::BuildBatchOpLogSnapshotLatestKey(ns, source);
        if (valid) {
            (void)EtcdHelper::Get(key.data(), key.size(), latest_raw, revision);
        }
        const auto latest = ha::DecodeBatchOpLogSnapshotDescriptor(latest_raw);
        const bool complete = latest &&
                              latest->producer_view_version ==
                                  static_cast<ViewVersionId>(job.owner_epoch) &&
                              latest->created_at_ms >= job.created_at_ms;
        const bool expired = wall_ms - job.created_at_ms >
                             duration_cast<milliseconds>(minutes(10)).count();
        if ((!valid || complete || expired) &&
            EtcdViewStore::UpdateRankSnapshotJob(ns, job, fence, &raw) ==
                ErrorCode::OK) {
            next_snapshot_check_[job.rank] = now + seconds(30);
            continue;
        }
        inflight.insert(job.rank);
        executors.insert(job.executor_id);
    }

    for (const auto& assignment : view.assigns()) {
        if (assignment.state != static_cast<int32_t>(SlotState::kStable)) {
            continue;
        }
        std::vector<std::string> standbys;
        for (const auto& id : assignment.standby_ids) {
            if (IsMemberAlive(members, id)) {
                standbys.push_back(id);
            }
        }
        const auto initial =
            now +
            seconds((static_cast<uint64_t>(assignment.rank) * 2654435761u) %
                    interval.count());
        auto [due, first] =
            next_snapshot_check_.try_emplace(assignment.rank, initial);
        if (standbys.empty()) {
            no_backup_since_.try_emplace(assignment.rank, now);
        } else {
            no_backup_since_.erase(assignment.rank);
            no_backup_alerted_.erase(assignment.rank);
        }
        if (inflight.count(assignment.rank) || now < due->second) {
            continue;
        }
        due->second = now + std::min(interval, seconds(30));
        const auto source = PartitionOpLogSourceId(assignment.rank);
        const auto key = ha::BuildBatchOpLogSnapshotLatestKey(ns, source);
        std::string raw;
        EtcdRevisionId revision = 0;
        const auto load =
            config_.enable_snapshots
                ? EtcdHelper::Get(key.data(), key.size(), raw, revision)
                : ErrorCode::ETCD_KEY_NOT_EXIST;
        if (load != ErrorCode::OK && load != ErrorCode::ETCD_KEY_NOT_EXIST) {
            continue;
        }
        const auto latest = ha::DecodeBatchOpLogSnapshotDescriptor(raw);
        if (standbys.empty() && !latest &&
            now - no_backup_since_.at(assignment.rank) >= interval &&
            no_backup_alerted_.insert(assignment.rank).second) {
            LOG(ERROR) << "P1 rank has no live standby or snapshot: rank="
                       << assignment.rank
                       << ", owner=" << assignment.primary_id;
        }
        if (!config_.enable_snapshots ||
            inflight.size() >= config_.snapshot_max_inflight) {
            continue;
        }
        if (standbys.empty()) {
            standbys.push_back(assignment.primary_id);
        }
        const auto executor =
            std::find_if(standbys.begin(), standbys.end(),
                         [&](const auto& id) { return !executors.count(id); });
        if (executor == standbys.end()) {
            continue;
        }
        raw.clear();
        const auto durable_key = BuildDurablePrefixKey(ns, source);
        if (EtcdHelper::Get(durable_key.data(), durable_key.size(), raw,
                            revision) != ErrorCode::OK) {
            continue;
        }
        DurablePrefix prefix;
        if (!DecodeDurablePrefix(raw, &prefix) || prefix.batch_id == 0) {
            continue;
        }
        if (latest &&
            latest->producer_view_version ==
                static_cast<ViewVersionId>(assignment.epoch) &&
            (prefix.batch_id <= latest->last_included_batch_id ||
             (prefix.batch_id - latest->last_included_batch_id < 1024 &&
              wall_ms - latest->created_at_ms <
                  duration_cast<milliseconds>(interval).count()))) {
            continue;
        }
        const RankSnapshotJob job{assignment.rank, assignment.epoch,
                                  *executor,       wall_ms,
                                  fence.master_id, fence.term};
        if (EtcdViewStore::UpdateRankSnapshotJob(ns, job, fence) ==
            ErrorCode::OK) {
            inflight.insert(job.rank);
            executors.insert(job.executor_id);
        }
    }
}

void CvmController::LeaderTick(
    const std::vector<MasterRegistration>& members) {
    if (!RefreshLeadership(members) || IsSelfFenced() ||
        etcd_unavailable_.load()) {
        return;
    }
    // A minority can retain an etcd lease while other submasters have a
    // bounded static-write window. Wait for that window to close before
    // accepting new assignments from a minority.
    if (config_.allow_static_writes && HasCachedRingSlotAssigns() &&
        members.size() < ControlQuorum(members)) {
        const auto now = std::chrono::steady_clock::now();
        if (minority_since_ == std::chrono::steady_clock::time_point{}) {
            minority_since_ = now;
        }
        if (now - minority_since_ <
            kStaticWriteBudget + std::chrono::seconds(1)) {
            return;
        }
    } else {
        minority_since_ = {};
    }
    if (leader_ring_refresh_pending_) {
        if (!RefreshRingSlotsCache()) {
            return;
        }
        leader_ring_refresh_pending_ = false;
        ReconcileRole();
    }
    if (!RefreshLeaderInputs()) {
        return;
    }
    if (ReconcileAssignments(members)) {
        leader_inputs_generation_.fetch_add(1);
        // Resolve the new migration budget before the next scheduling tick.
        leader_ring_refresh_pending_ = true;
        return;
    }
    if (!route_table_checked_ &&
        PublishRouteTableIfMissing(members) == ErrorCode::OK) {
        route_table_checked_ = true;
    }
    TryRebalance(members);
    ScheduleSnapshots(members);
}

void CvmController::LeaderLoop() {
    const auto handle =
        "cvm-election:" + config_.cluster_namespace + ":" + config_.master_id;
    while (running_.load()) {
        std::vector<MasterRegistration> members;
        ViewVersionId revision = 0;
        if (LoadRankedMembers(members, &revision)) {
            {
                std::lock_guard<std::mutex> lock(health_mutex_);
                if (members.size() >= health_topology_.size()) {
                    health_topology_ = members;
                }
            }
            const auto self = std::find_if(
                members.begin(), members.end(), [&](const auto& m) {
                    return m.master_id == config_.master_id &&
                           m.create_revision == registration_revision_.load();
                });
            if (self != members.end() && !registration_reconciled_.load() &&
                RefreshRingSlotsCache()) {
                ReconcileRole();
                registration_reconciled_.store(true);
            }
            if (self == members.end()) {
                keepalive_lost_.store(true);
                is_leader_.store(false);
                if (!IsMemberAlive(members, config_.master_id)) {
                    (void)ReRegister();
                }
            } else if (self == members.begin()) {
                if (GetMillisSinceLastKeepalive() < 1000) {
                    keepalive_lost_.store(false);
                }
                LeaderTick(members);
            } else {
                if (GetMillisSinceLastKeepalive() < 1000) {
                    keepalive_lost_.store(false);
                }
                RefreshLeadership(members);
                WatchState state;
                const auto predecessor = MasterRegistrationKey(
                    config_.cluster_namespace, std::prev(self)->master_id);
                const auto on_event = [](void* context, const char*, size_t,
                                         const char*, size_t, int type,
                                         int64_t) {
                    if (type == 1 || type == 2 || type == 3) {
                        auto& state = *static_cast<WatchState*>(context);
                        std::lock_guard<std::mutex> lock(state.mutex);
                        state.dirty = true;
                        state.cv.notify_all();
                    }
                };
                if (EtcdHelper::WatchKeyFromRevision(
                        predecessor, handle, revision + 1, &state, on_event) ==
                    ErrorCode::OK) {
                    {
                        std::unique_lock<std::mutex> lock(state.mutex);
                        while (running_.load() && !state.dirty &&
                               !IsSelfFenced()) {
                            state.cv.wait_for(lock, kLeaderProbeInterval);
                        }
                    }
                    (void)EtcdHelper::StopWatchWithPrefix(
                        handle, kWatchStopTimeoutMs);
                }
            }
        } else if (IsSelfFenced()) {
            is_leader_.store(false);
        }
        std::unique_lock<std::mutex> lock(leader_cv_mutex_);
        leader_cv_.wait_for(lock, kLeaderProbeInterval,
                            [this] { return leader_wake_ || !running_.load(); });
        leader_wake_ = false;
    }
}

void CvmController::WatchCallback(void* ctx, const char* /*key*/,
                                  size_t /*key_size*/, const char* /*value*/,
                                  size_t /*value_size*/, int event_type,
                                  int64_t /*mod_revision*/) {
    auto* state = static_cast<WatchState*>(ctx);
    if (state == nullptr) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        state->dirty = true;
        if (event_type == kWatchEventBroken) {
            state->broken = true;
        }
    }
    state->cv.notify_all();
}

}  // namespace cvm
}  // namespace mooncake
