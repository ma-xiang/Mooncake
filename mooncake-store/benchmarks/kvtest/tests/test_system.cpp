// ---------------------------------------------------------------------------
// System tests (ST) for the Mooncake kvtest pipeline.
//
// Relationship to the unit tests in test_*.cpp:
//   The unit tests isolate one module at a time (BasicRunner, Operations,
//   Pipeline, Maintenance, Notify...). These system tests exercise the SAME
//   semantic points, but drive them through end-to-end *business flows* that
//   cross several modules at once:
//
//       Config -> Runner/Writer -> NotifySender -> Reader -> FakeStore -> Metrics
//
//   Every ST case is the integration-level counterpart of one or more UT cases
//   (see the "counterpart:" comment on each TEST). All of them run on a pure
//   CPU host: no GPU, no RDMA, no etcd, no worker processes, no network ports.
//
// ST vs UT positioning:
//   UT = one method, one module, isolated assertion.
//   ST = one scenario, multiple modules wired together, verifies the final
//        store state AND the collected metrics after the whole flow.
// ---------------------------------------------------------------------------

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <mutex>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "basic.h"
#include "buffers.h"
#include "config.h"
#include "fake_store.h"
#include "keys.h"
#include "maintenance.h"
#include "metrics.h"
#include "notify_codec.h"
#include "notify_sender.h"
#include "operations.h"
#include "pipeline.h"

namespace mooncake::kvtest {
namespace {

std::string StMetricsDir(const std::string &name) {
    return (std::filesystem::path(::testing::TempDir()) / ("kvtest_st_" + name))
        .string();
}

const MetricSnapshot *FindSnapshot(const std::vector<MetricSnapshot> &snaps,
                                   const std::string &name) {
    for (const auto &s : snaps) {
        if (s.name == name) return &s;
    }
    return nullptr;
}

Config MakeBasicConfig(const std::string &operation, int threads, uint64_t keys,
                       const std::string &name) {
    Config c;
    c.mode = "basic";
    c.role = "client";
    c.operation = operation;
    c.num_threads = threads;
    c.num_total_threads = threads;
    c.key_count = keys;
    c.key_prefix = "mc_bench";
    c.key_scenario = "basic";
    c.data_sizes = {64};
    c.target_qps = 0.0;
    c.batch_keys_count = 1;
    c.verify_level = "full";
    c.verify_sample_bytes = 64;
    c.verify_sample_step_bytes = 64;
    c.output_dir = StMetricsDir(name);
    return c;
}

// Deterministically prefill `count` keys with the pattern a BasicRunner would
// verify (seed == config.value_seed).
void Prefill(FakeStore &store, const Config &config, uint64_t count,
             uint64_t seed = 0) {
    std::vector<char> value(config.data_sizes.front());
    FillPatternBytes(value.data(), value.size(), seed);
    for (uint64_t i = 0; i < count; ++i) {
        const std::string key = MakeKey(config.key_prefix, config.key_scenario, i);
        store.Put(key, std::span<const char>(value.data(), value.size()));
    }
}

Config WriterConfig(const std::string &name) {
    Config c;
    c.mode = "pipeline";
    c.role = "writer";
    c.instance_id = 0;
    c.pipeline = {"put"};
    c.notify_pipeline = {"get_buffer"};
    c.num_threads = 1;
    c.num_total_threads = 2;
    c.data_sizes = {64};
    c.batch_keys_count = 1;
    c.target_qps = 0.0;
    c.duration = 0.05;
    c.warmup_duration = 0.0;
    c.notify_count = 1;
    c.notify_threads = 1;
    c.notify_queue_max = 64;
    c.notify_overflow = "block";
    c.notify_async = false;
    c.key_pool_size = 0;
    c.verify_level = "full";
    c.verify_sample_bytes = 64;
    c.verify_sample_step_bytes = 64;
    c.peers = {"http://in-process-peer"};
    c.output_dir = StMetricsDir(name);
    return c;
}

Config ReaderConfig(const std::string &name,
                    std::vector<std::string> notify_pipeline) {
    Config c;
    c.mode = "pipeline";
    c.role = "reader";
    c.instance_id = 1;
    c.notify_pipeline = std::move(notify_pipeline);
    c.num_threads = 1;
    c.num_total_threads = 2;
    c.data_sizes = {64};
    c.batch_keys_count = 1;
    c.verify_level = "full";
    c.verify_sample_bytes = 64;
    c.verify_sample_step_bytes = 64;
    c.output_dir = StMetricsDir(name);
    return c;
}

// Bridges the writer's NotifySender straight into a PipelineReader inside the
// same process. The mutex serialises Execute because PipelineReader keeps one
// reusable OpScratch; this mirrors the single-reader-worker deployment.
struct ReaderBridge {
    explicit ReaderBridge(PipelineReader *r) : reader(r) {}
    PipelineReader *reader{nullptr};
    std::mutex mutex;
    std::atomic<int> delivered{0};
};

NotifySender::SendFn BridgeToReader(ReaderBridge *bridge) {
    return [bridge](const std::string &, const NotifyBatch &batch,
                    double *latency_ms) {
        std::lock_guard<std::mutex> lock(bridge->mutex);
        bridge->reader->Execute(batch);
        bridge->delivered.fetch_add(1);
        if (latency_ms != nullptr) *latency_ms = 0.01;
        return true;
    };
}

// ExecuteOp harness for the operations-level flows.
struct OpHarness {
    FakeStore store;
    MetricsCollector metrics;
    OpScratch scratch;
    ValueSource value;
    VerifyOptions verify;
    std::vector<std::string> keys;
    OpContext context;
    ExecuteOptions options;

    OpHarness(uint64_t value_size, std::vector<std::string> key_names)
        : metrics(0, 3000, StMetricsDir("op_flow")),
          keys(std::move(key_names)) {
        metrics.Start();
        std::string error;
        value.Load(7, "", {value_size}, &error);
        verify.level = "full";
        context.keys = &keys;
        context.value_size = value_size;
        context.value = &value;
        context.scratch = &scratch;
        context.verify = &verify;
        options.metrics = &metrics;
        options.fail_on_verify = true;
    }
    ~OpHarness() { metrics.Stop(); }

    OpOutcome Run(const std::string &name) {
        const OpSpec *spec = FindOp(name);
        if (spec == nullptr) {
            OpOutcome out;
            out.ok = false;
            return out;
        }
        return ExecuteOp(store, *spec, context, options);
    }
};

}  // namespace

// ===========================================================================
// Group 1 — Basic-mode end-to-end lifecycle
// counterpart: BasicRunnerTest.* + OperationsTest.PutThenGetRoundTrip
// ===========================================================================

// ST: write a full key range with BasicRunner, then read it all back with a
// *second* BasicRunner and verify both the store and the two metric streams.
TEST(KvtestSystemTest, BasicPutThenGetFullCycle) {
    FakeStore store;
    Config put_cfg = MakeBasicConfig("put", 2, 10, "st_cycle_put");
    MetricsCollector put_metrics(0, 3000, put_cfg.output_dir);
    put_metrics.Start();
    BasicRunner putter(put_cfg, store, put_metrics);
    std::string error;
    ASSERT_TRUE(putter.Prepare(&error)) << error;
    ASSERT_TRUE(putter.Start(&error)) << error;
    EXPECT_EQ(store.data.size(), 10u);
    const auto put_snap = FindSnapshot(put_metrics.SnapshotCounts(), "put");
    ASSERT_NE(put_snap, nullptr);
    EXPECT_EQ(put_snap->success, 10u);

    Config get_cfg = MakeBasicConfig("get", 2, 10, "st_cycle_get");
    MetricsCollector get_metrics(0, 3000, get_cfg.output_dir);
    get_metrics.Start();
    BasicRunner getter(get_cfg, store, get_metrics);
    ASSERT_TRUE(getter.Prepare(&error)) << error;
    ASSERT_TRUE(getter.Start(&error)) << error;
    const auto get_snap = FindSnapshot(get_metrics.SnapshotCounts(), "get");
    ASSERT_NE(get_snap, nullptr);
    EXPECT_EQ(get_snap->total, 10u);
    EXPECT_EQ(get_snap->success, 10u);
    EXPECT_EQ(get_snap->mismatch, 0u);
    put_metrics.Stop();
    get_metrics.Stop();
}

// ST: mixed put/get workload end-to-end; final store size must equal the
// number of successful puts (the gets never mutate the store).
TEST(KvtestSystemTest, BasicMixedPutGetWorkload) {
    FakeStore store;
    Config cfg = MakeBasicConfig("put/get", 1, 8, "st_mixed");
    cfg.put_ratio = 0.5;
    MetricsCollector metrics(0, 3000, cfg.output_dir);
    metrics.Start();
    BasicRunner runner(cfg, store, metrics);
    std::string error;
    ASSERT_TRUE(runner.Prepare(&error)) << error;
    ASSERT_TRUE(runner.Start(&error)) << error;

    const auto snaps = metrics.SnapshotCounts();
    const auto *put = FindSnapshot(snaps, "put");
    const auto *get = FindSnapshot(snaps, "get");
    ASSERT_NE(put, nullptr);
    ASSERT_NE(get, nullptr);
    EXPECT_EQ(put->success, 4u);
    EXPECT_EQ(get->success, 4u);
    EXPECT_EQ(store.data.size(), 4u);
    metrics.Stop();
}

// ST: batch put + batch get end-to-end across a shared store.
TEST(KvtestSystemTest, BasicBatchInterfacesWorkload) {
    FakeStore store;
    Config cfg = MakeBasicConfig("put_batch/get_batch", 1, 8, "st_batch");
    cfg.put_ratio = 0.5;
    cfg.batch_keys_count = 2;
    MetricsCollector metrics(0, 3000, cfg.output_dir);
    metrics.Start();
    BasicRunner runner(cfg, store, metrics);
    std::string error;
    ASSERT_TRUE(runner.Prepare(&error)) << error;
    ASSERT_TRUE(runner.Start(&error)) << error;

    const auto snaps = metrics.SnapshotCounts();
    const auto *put = FindSnapshot(snaps, "put_batch");
    const auto *get = FindSnapshot(snaps, "get_batch");
    ASSERT_NE(put, nullptr);
    ASSERT_NE(get, nullptr);
    EXPECT_EQ(put->success, 2u);
    EXPECT_EQ(get->success, 2u);
    EXPECT_EQ(store.data.size(), 4u);
    metrics.Stop();
}

// ST: warmup keys must be isolated from the measured key set in the final
// store, and warmup ops must not appear in measured metrics.
TEST(KvtestSystemTest, BasicWarmupIsolation) {
    FakeStore store;
    Config cfg = MakeBasicConfig("put", 1, 5, "st_warmup");
    cfg.warmup_duration = 0.02;
    MetricsCollector metrics(0, 3000, cfg.output_dir);
    metrics.Start();
    BasicRunner runner(cfg, store, metrics);
    std::string error;
    ASSERT_TRUE(runner.Prepare(&error)) << error;
    ASSERT_TRUE(runner.Start(&error)) << error;

    EXPECT_GT(runner.GetStats().warmup_ops, 0u);
    EXPECT_EQ(store.data.size(), 5u);
    for (const auto &entry : store.data) {
        EXPECT_EQ(entry.first.rfind(cfg.warmup_key_prefix, 0), std::string::npos)
            << entry.first;
    }
    const auto *put = FindSnapshot(metrics.SnapshotCounts(), "put");
    ASSERT_NE(put, nullptr);
    EXPECT_EQ(put->total, 5u);
    metrics.Stop();
}

// ST: zero-copy put_from path with a registered buffer, end-to-end.
TEST(KvtestSystemTest, BasicPutFromZeroCopy) {
    FakeStore store;
    Config cfg = MakeBasicConfig("put_from", 1, 6, "st_put_from");
    cfg.batch_keys_count = 2;
    MetricsCollector metrics(0, 3000, cfg.output_dir);
    metrics.Start();
    BasicRunner runner(cfg, store, metrics);
    std::string error;
    ASSERT_TRUE(runner.Prepare(&error)) << error;
    ASSERT_TRUE(runner.Start(&error)) << error;

    EXPECT_EQ(store.data.size(), 6u);
    const auto *put = FindSnapshot(metrics.SnapshotCounts(), "put_from");
    ASSERT_NE(put, nullptr);
    EXPECT_EQ(put->success, 6u);
    metrics.Stop();
}

// ST: zero-copy get_into path after a prefill, end-to-end.
TEST(KvtestSystemTest, BasicGetIntoZeroCopy) {
    FakeStore store;
    Config cfg = MakeBasicConfig("get_into", 2, 6, "st_get_into");
    cfg.batch_keys_count = 2;
    Prefill(store, cfg, 6);
    MetricsCollector metrics(0, 3000, cfg.output_dir);
    metrics.Start();
    BasicRunner runner(cfg, store, metrics);
    std::string error;
    ASSERT_TRUE(runner.Prepare(&error)) << error;
    ASSERT_TRUE(runner.Start(&error)) << error;

    const auto *get = FindSnapshot(metrics.SnapshotCounts(), "get_into");
    ASSERT_NE(get, nullptr);
    EXPECT_EQ(get->total, 6u);
    EXPECT_EQ(get->success, 6u);
    metrics.Stop();
}

// ST: prefill a whole range then read every key back via the basic reader.
TEST(KvtestSystemTest, BasicPrefillThenFullRead) {
    FakeStore store;
    Config cfg = MakeBasicConfig("get", 4, 32, "st_prefill_read");
    Prefill(store, cfg, 32);
    MetricsCollector metrics(0, 3000, cfg.output_dir);
    metrics.Start();
    BasicRunner reader(cfg, store, metrics);
    std::string error;
    ASSERT_TRUE(reader.Prepare(&error)) << error;
    ASSERT_TRUE(reader.Start(&error)) << error;

    const auto *get = FindSnapshot(metrics.SnapshotCounts(), "get");
    ASSERT_NE(get, nullptr);
    EXPECT_EQ(get->success, 32u);
    EXPECT_EQ(get->mismatch, 0u);
    metrics.Stop();
}

// ===========================================================================
// Group 2 — Pipeline end-to-end (writer -> NotifySender -> reader -> store)
// counterpart: PipelineWriterTest.* + PipelineReaderTest.* + NotifySenderTest.*
// ===========================================================================

// ST: full production-style data path — writer puts keys and notifies; the
// sender bridges into the reader which re-reads them from the shared store.
TEST(KvtestSystemTest, PipelineWriterNotifiesReaderToStore) {
    FakeStore store;
    Config wcfg = WriterConfig("st_pipe_write");
    MetricsCollector wmetrics(0, 3000, wcfg.output_dir);
    wmetrics.Start();
    Config rcfg = ReaderConfig("st_pipe_read", {"get_buffer"});
    MetricsCollector rmetrics(1, 3000, rcfg.output_dir);
    rmetrics.Start();

    PipelineReader reader(rcfg, store, rmetrics);
    std::string error;
    ASSERT_TRUE(reader.Prepare(&error)) << error;
    ReaderBridge bridge(&reader);
    NotifySender sender(1, 64, NotifySender::Overflow::kBlock, false,
                        BridgeToReader(&bridge), nullptr);
    PipelineWriter writer(wcfg, store, wmetrics, &sender);
    ASSERT_TRUE(writer.Prepare(&error)) << error;
    ASSERT_TRUE(writer.Start(&error)) << error;
    sender.Drain();

    EXPECT_GT(bridge.delivered.load(), 0);
    EXPECT_FALSE(store.data.empty());
    const auto *put = FindSnapshot(wmetrics.SnapshotCounts(), "put");
    const auto *get = FindSnapshot(rmetrics.SnapshotCounts(), "get_buffer");
    ASSERT_NE(put, nullptr);
    ASSERT_NE(get, nullptr);
    EXPECT_GT(put->success, 0u);
    EXPECT_GT(get->success, 0u);
    EXPECT_EQ(get->mismatch, 0u);
    sender.Stop();
    wmetrics.Stop();
    rmetrics.Stop();
}

// ST: a notification batch containing one missing key — the reader must read
// the present keys and record a miss for the absent one.
TEST(KvtestSystemTest, PipelineBatchReadWithPartialMiss) {
    FakeStore store;
    Config rcfg = ReaderConfig("st_pipe_miss", {"get_buffer"});
    MetricsCollector metrics(1, 3000, rcfg.output_dir);
    metrics.Start();
    std::vector<char> value(64);
    FillPatternBytes(value.data(), 64, 7);
    for (const auto &key : {std::string("k0"), std::string("k1")}) {
        store.Put(key, std::span<const char>(value.data(), value.size()));
    }
    PipelineReader reader(rcfg, store, metrics);
    std::string error;
    ASSERT_TRUE(reader.Prepare(&error)) << error;

    NotifyBatch batch;
    batch.keys = {"k0", "k1", "missing"};
    batch.sender = 7;
    batch.size = 64;
    reader.Execute(batch);

    const auto *get = FindSnapshot(metrics.SnapshotCounts(), "get_buffer");
    ASSERT_NE(get, nullptr);
    EXPECT_EQ(get->total, 3u);
    EXPECT_EQ(get->success, 2u);
    EXPECT_EQ(get->miss, 1u);
    metrics.Stop();
}

// ST: an `exist` pre-check must skip the data read for a missing key and must
// itself stay untimed in metrics.
TEST(KvtestSystemTest, PipelineExistPrecheckSkipsMissing) {
    FakeStore store;
    Config rcfg = ReaderConfig("st_pipe_precheck", {"exist", "get_buffer"});
    MetricsCollector metrics(1, 3000, rcfg.output_dir);
    metrics.Start();
    PipelineReader reader(rcfg, store, metrics);
    std::string error;
    ASSERT_TRUE(reader.Prepare(&error)) << error;

    NotifyBatch batch;
    batch.keys = {"missing"};
    batch.sender = 9;
    batch.size = 64;
    reader.Execute(batch);

    const auto snaps = metrics.SnapshotCounts();
    const auto *get = FindSnapshot(snaps, "get_buffer");
    ASSERT_NE(get, nullptr);
    EXPECT_EQ(get->miss, 1u);
    EXPECT_EQ(FindSnapshot(snaps, "exist"), nullptr);
    EXPECT_EQ(reader.GetStats().precheck_misses, 1u);
    metrics.Stop();
}

// ST: bounded key pool forces delete-before-write on wrap; the store must end
// with exactly one key and zero put failures.
TEST(KvtestSystemTest, PipelineKeyWrapDeletesBeforeRewrite) {
    FakeStore store;
    store.fail_existing_put = true;
    Config wcfg = WriterConfig("st_pipe_wrap");
    wcfg.key_pool_size = 1;
    wcfg.duration = 0.02;
    wcfg.notify_async = true;
    MetricsCollector metrics(0, 3000, wcfg.output_dir);
    metrics.Start();
    NotifySender sender(1, 32, NotifySender::Overflow::kDrop, true,
                        [](const std::string &, const NotifyBatch &, double *) {
                            return true;
                        },
                        nullptr);
    PipelineWriter writer(wcfg, store, metrics, &sender);
    std::string error;
    ASSERT_TRUE(writer.Prepare(&error)) << error;
    ASSERT_TRUE(writer.Start(&error)) << error;
    sender.Drain();

    EXPECT_EQ(writer.GetStats().measured_failures, 0u);
    EXPECT_GT(writer.GetStats().maintenance_ops, 0u);
    EXPECT_GT(store.put_count, 1u);
    EXPECT_EQ(store.data.size(), 1u);
    sender.Stop();
    metrics.Stop();
}

// ST: warmup and measured phases must both run, be reported separately, and
// the reader's warmup batches must not pollute measured metrics.
TEST(KvtestSystemTest, PipelineWarmupSeparatedFromMeasured) {
    FakeStore store;
    Config wcfg = WriterConfig("st_pipe_warmup_w");
    wcfg.warmup_duration = 0.01;
    wcfg.duration = 0.01;
    wcfg.notify_async = true;
    MetricsCollector wm(0, 3000, wcfg.output_dir);
    wm.Start();
    NotifySender sender(1, 64, NotifySender::Overflow::kDrop, true,
                        [](const std::string &, const NotifyBatch &, double *) {
                            return true;
                        },
                        nullptr);
    PipelineWriter writer(wcfg, store, wm, &sender);
    std::string error;
    ASSERT_TRUE(writer.Prepare(&error)) << error;
    ASSERT_TRUE(writer.Start(&error)) << error;
    sender.Drain();

    const auto stats = writer.GetStats();
    EXPECT_GT(stats.warmup_ops, 0u);
    EXPECT_GT(stats.measured_ops, 0u);
    EXPECT_EQ(stats.measured_failures, 0u);
    sender.Stop();
    wm.Stop();
}

// ST: a read-back pipeline (put + get_buffer within one writer) must keep
// working across many writes with no value mismatches.
TEST(KvtestSystemTest, PipelineReadBackAfterWrite) {
    FakeStore store;
    Config wcfg = WriterConfig("st_pipe_readback");
    wcfg.pipeline = {"put", "get_buffer"};
    wcfg.notify_count = 0;
    wcfg.peers.clear();
    wcfg.duration = 0.05;
    MetricsCollector metrics(0, 60000, wcfg.output_dir);
    metrics.Start();
    PipelineWriter writer(wcfg, store, metrics, nullptr);
    std::string error;
    ASSERT_TRUE(writer.Prepare(&error)) << error;
    ASSERT_TRUE(writer.Start(&error)) << error;

    const auto snaps = metrics.SnapshotCounts();
    const auto *put = FindSnapshot(snaps, "put");
    const auto *get = FindSnapshot(snaps, "get_buffer");
    ASSERT_NE(put, nullptr);
    ASSERT_NE(get, nullptr);
    EXPECT_GT(put->success, 0u);
    EXPECT_GT(get->success, 0u);
    EXPECT_EQ(get->mismatch, 0u);
    metrics.Stop();
}

// ===========================================================================
// Group 3 — Maintenance lifecycle
// counterpart: MaintenanceTest.*
// ===========================================================================

Config MakeOneShotConfig(const std::string &mode, uint64_t keys,
                         const std::string &name) {
    Config c;
    c.mode = mode;
    c.role = "client";
    c.key_prefix = "mc_bench";
    c.key_scenario = "basic";
    c.key_count = keys;
    c.data_sizes = {64};
    c.prefill_batch = 4;
    c.output_dir = StMetricsDir(name);
    return c;
}

// ST: full data lifecycle — prefill -> read back -> range cleanup -> verify
// empty. Crosses RunPrefill, BasicRunner (read), and RunCleanup.
TEST(KvtestSystemTest, MaintenancePrefillReadCleanupLifecycle) {
    FakeStore store;
    Config cfg = MakeOneShotConfig("prefill", 10, "st_lifecycle");
    std::string error;
    ASSERT_EQ(RunPrefill(cfg, store, &error), 0) << error;
    EXPECT_EQ(store.data.size(), 10u);

    Config read_cfg = MakeBasicConfig("get", 2, 10, "st_lifecycle_read");
    read_cfg.key_prefix = cfg.key_prefix;
    read_cfg.key_scenario = cfg.key_scenario;
    MetricsCollector metrics(0, 3000, read_cfg.output_dir);
    metrics.Start();
    BasicRunner reader(read_cfg, store, metrics);
    ASSERT_TRUE(reader.Prepare(&error)) << error;
    ASSERT_TRUE(reader.Start(&error)) << error;
    const auto *get = FindSnapshot(metrics.SnapshotCounts(), "get");
    ASSERT_NE(get, nullptr);
    EXPECT_EQ(get->success, 10u);
    metrics.Stop();

    cfg.scope = "range";
    ASSERT_EQ(RunCleanup(cfg, store, &error), 0) << error;
    EXPECT_TRUE(store.data.empty());
}

// ST: a second prefill over an already-populated store must be a no-op.
TEST(KvtestSystemTest, MaintenancePrefillIsIdempotent) {
    FakeStore store;
    Config cfg = MakeOneShotConfig("prefill", 10, "st_prefill_idem");
    std::string error;
    ASSERT_EQ(RunPrefill(cfg, store, &error), 0) << error;
    const auto put_count = store.put_count;
    ASSERT_EQ(RunPrefill(cfg, store, &error), 0) << error;
    EXPECT_EQ(store.put_count, put_count);
    EXPECT_EQ(store.data.size(), 10u);
}

// ST: prefill keys must use the Python-client compatible name layout.
TEST(KvtestSystemTest, MaintenancePythonCompatibleKeys) {
    FakeStore store;
    Config cfg = MakeOneShotConfig("prefill", 2, "st_keyfmt");
    std::string error;
    ASSERT_EQ(RunPrefill(cfg, store, &error), 0) << error;
    EXPECT_NE(store.data.find("mc_bench*basic*00000000"), store.data.end());
    EXPECT_NE(store.data.find("mc_bench*basic*00000001"), store.data.end());
}

// ST: full-store cleanup must remove every key regardless of prefix.
TEST(KvtestSystemTest, MaintenanceCleanupAllClearsStore) {
    FakeStore store;
    Config cfg = MakeOneShotConfig("cleanup", 10, "st_cleanup_all");
    std::string error;
    ASSERT_EQ(RunPrefill(cfg, store, &error), 0) << error;
    ASSERT_EQ(store.data.size(), 10u);
    cfg.scope = "all";
    ASSERT_EQ(RunCleanup(cfg, store, &error), 0) << error;
    EXPECT_TRUE(store.data.empty());
}

// ===========================================================================
// Group 4 — Operations-level semantic flows
// counterpart: OperationsTest.*
// ===========================================================================

// ST: miss and value-corruption must be classified correctly after a full
// put -> (corrupt/miss) -> get sequence.
TEST(KvtestSystemTest, OpsMissingAndCorruptClassification) {
    OpHarness missing(64, {"absent"});
    const OpOutcome miss = missing.Run("get");
    EXPECT_FALSE(miss.ok);
    EXPECT_EQ(miss.status, RecordStatus::kMiss);

    OpHarness corrupt(64, {"k0"});
    ASSERT_TRUE(corrupt.Run("put").ok);
    corrupt.store.data["k0"][10] ^= 0xff;
    const OpOutcome get = corrupt.Run("get");
    EXPECT_FALSE(get.ok);
    EXPECT_EQ(get.status, RecordStatus::kMismatch);
    EXPECT_EQ(corrupt.metrics.VerifyFailures(), 1u);
}

// ST: full existence lifecycle through the real op layer.
TEST(KvtestSystemTest, OpsExistRemoveLifecycle) {
    OpHarness h(16, {"k"});
    EXPECT_EQ(h.Run("exist").status, RecordStatus::kMiss);
    ASSERT_TRUE(h.Run("put").ok);
    EXPECT_TRUE(h.Run("exist").ok);
    EXPECT_TRUE(h.Run("remove").ok);
    EXPECT_EQ(h.Run("exist").status, RecordStatus::kMiss);
}

// ST: an injected put failure must be classified as kError with the exact code.
TEST(KvtestSystemTest, OpsPutErrorClassified) {
    OpHarness h(16, {"k"});
    h.store.put_failures = 1;
    const OpOutcome put = h.Run("put");
    EXPECT_FALSE(put.ok);
    EXPECT_EQ(put.status, RecordStatus::kError);
    EXPECT_EQ(put.code, -200);
}

// ST: SDK/Python aliases must all resolve to canonical operation names, and
// the op list validator must enforce read/write side and buffer requirements.
TEST(KvtestSystemTest, OpsAliasesAndValidationFlow) {
    EXPECT_EQ(CanonicalName("setStringView"), "upsert");
    EXPECT_EQ(CanonicalName("mGet"), "get_batch");
    EXPECT_EQ(CanonicalName("isExist"), "exist");
    EXPECT_EQ(CanonicalName("batchRemove"), "batch_remove");

    std::string error;
    EXPECT_TRUE(ValidateOpList({"exist", "get_buffer"}, OpSide::kRead, false,
                               &error))
        << error;
    EXPECT_FALSE(ValidateOpList({"upsert_from"}, OpSide::kRead, true, &error));
    EXPECT_FALSE(ValidateOpList({"put_from"}, OpSide::kWrite, false, &error));
    EXPECT_TRUE(ValidateOpList({"put_from"}, OpSide::kWrite, true, &error))
        << error;
}

// ===========================================================================
// Group 5 — Notification fan-out
// counterpart: NotifySenderTest.*
// ===========================================================================

// ST: fan-out to multiple targets with sync dispatch and async drain must
// deliver every batch exactly once and report it in stats.
TEST(KvtestSystemTest, NotifyMultiTargetDispatchAndDrain) {
    std::mutex mu;
    std::vector<std::string> delivered;
    auto send = [&](const std::string &peer, const NotifyBatch &,
                    double *latency) {
        std::lock_guard<std::mutex> lock(mu);
        delivered.push_back(peer);
        if (latency) *latency = 0.01;
        return true;
    };
    NotifySender sender(2, 64, NotifySender::Overflow::kDrop, true, send,
                        nullptr);
    NotifyBatch batch;
    batch.keys = {"k0", "k1"};
    batch.sender = 3;
    batch.size = 64;
    const std::vector<std::string> targets = {"peerA", "peerB", "peerC"};
    EXPECT_TRUE(sender.Dispatch(targets, batch));
    sender.Drain();

    const auto stats = sender.GetStats();
    EXPECT_EQ(stats.submitted, 3u);
    EXPECT_EQ(stats.ok, 3u);
    {
        std::lock_guard<std::mutex> lock(mu);
        EXPECT_EQ(delivered.size(), 3u);
    }
    sender.Stop();
}

}  // namespace mooncake::kvtest
