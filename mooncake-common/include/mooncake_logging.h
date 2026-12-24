#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <sstream>

#include <glog/logging.h>

namespace mooncake::logging {

uint64_t NewTraceId();
uint64_t CurrentTraceId();
bool ShouldLog(google::LogSeverity severity);
bool ShouldVLog(int level);
void ApplyMooncakeLogEnableToGlog();

// High-frequency log sampling.  Parses MC_HIFREQ_LOG_SAMPLE_RATE once (default
// 0.1, clamped to [0,1]) and caches it process-wide.  ShouldSampleHiFreqLog()
// without an id rolls a thread-local RNG. The trace-id overload hashes the id
// so all layers handling the same request make the same sampling decision.
double HiFreqLogSampleRate();
bool ShouldSampleHiFreqLog();
// Deterministic variant used to correlate high-frequency logs across
// processes and worker threads. A zero trace id falls back to random sampling.
bool ShouldSampleHiFreqLog(uint64_t trace_id);

// Share a time window across all threads that report the same diagnostic.
class LogThrottle {
   public:
    bool TryAcquire(std::chrono::milliseconds interval) {
        const auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                std::chrono::steady_clock::now().time_since_epoch())
                                .count();
        auto next_ms = next_ms_.load(std::memory_order_relaxed);
        return now_ms >= next_ms && next_ms_.compare_exchange_strong(
                                        next_ms, now_ms + interval.count(),
                                        std::memory_order_relaxed);
    }

   private:
    std::atomic<int64_t> next_ms_{0};
};

class ScopedTraceId {
   public:
    explicit ScopedTraceId(uint64_t trace_id);
    ~ScopedTraceId();

    ScopedTraceId(const ScopedTraceId&) = delete;
    ScopedTraceId& operator=(const ScopedTraceId&) = delete;

   private:
    uint64_t previous_trace_id_;
};

class AsyncLogMessage {
   public:
    AsyncLogMessage(const char* file, int line, google::LogSeverity severity,
                    bool enabled);
    ~AsyncLogMessage();

    AsyncLogMessage(const AsyncLogMessage&) = delete;
    AsyncLogMessage& operator=(const AsyncLogMessage&) = delete;

    std::ostream& stream();

   private:
    const char* file_;
    int line_;
    google::LogSeverity severity_;
    bool enabled_;
    uint64_t trace_id_;
    std::ostringstream stream_;
};

void FlushAsyncLogs();

// Implements lazy stream evaluation, including all operator<< arguments.
struct LogMessageVoidify {
    void operator&(std::ostream&) const {}
};

}  // namespace mooncake::logging

#define MC_LOG(severity)                                \
    mooncake::logging::AsyncLogMessage(                 \
        __FILE__, __LINE__, google::severity,           \
        mooncake::logging::ShouldLog(google::severity)) \
        .stream()

#define MC_LOG_SAMPLED(severity)                      \
    !(mooncake::logging::ShouldSampleHiFreqLog(       \
          mooncake::logging::CurrentTraceId()) &&     \
      mooncake::logging::ShouldLog(google::severity)) \
        ? (void)0                                     \
        : mooncake::logging::LogMessageVoidify() & MC_LOG(severity)

#define MC_VLOG(level)                            \
    !(mooncake::logging::ShouldVLog(level) &&     \
      mooncake::logging::ShouldSampleHiFreqLog(   \
          mooncake::logging::CurrentTraceId()) && \
      mooncake::logging::ShouldLog(google::INFO)) \
        ? (void)0                                 \
        : mooncake::logging::LogMessageVoidify() & MC_LOG(INFO)
