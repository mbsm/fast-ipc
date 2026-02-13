// ============================================================================
// FastIPC Benchmark — pub/sub latency & throughput measurement
//
// Usage:
//   ./benchmark pub <topic> [duration_sec] [transport]
//   ./benchmark sub <topic> [duration_sec] [transport]
// ============================================================================

#include "../fast_ipc.hpp"
#include "BenchmarkMessage.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <csignal>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

static std::string g_transport = "shm";

static std::atomic<bool> g_running{true};

static void signalHandler(int) { g_running.store(false); }

// ── formatting helpers ──────────────────────────────────────────────────────

static std::string fmtRate(double v)
{
    std::ostringstream o;
    o << std::fixed << std::setprecision(2);
    if (v >= 1e9)
        o << v / 1e9 << " Gmsg/s";
    else if (v >= 1e6)
        o << v / 1e6 << " Mmsg/s";
    else if (v >= 1e3)
        o << v / 1e3 << " Kmsg/s";
    else
        o << v << " msg/s";
    return o.str();
}

static std::string fmtBW(double v)
{
    std::ostringstream o;
    o << std::fixed << std::setprecision(2);
    if (v >= 1024.0 * 1024 * 1024)
        o << v / (1024.0 * 1024 * 1024) << " GB/s";
    else if (v >= 1024.0 * 1024)
        o << v / (1024.0 * 1024) << " MB/s";
    else if (v >= 1024.0)
        o << v / 1024.0 << " KB/s";
    else
        o << v << " B/s";
    return o.str();
}

// ── latency stats ───────────────────────────────────────────────────────────

struct LatencyStats
{
    std::vector<uint64_t> samples;

    void add(uint64_t ns) { samples.push_back(ns); }

    void print() const
    {
        if (samples.empty())
            return;
        auto s = samples;
        std::sort(s.begin(), s.end());

        double sum = 0;
        for (auto v : s)
            sum += v;
        double avg = sum / s.size();

        double var = 0;
        for (auto v : s)
        {
            double d = v - avg;
            var += d * d;
        }
        double sd = std::sqrt(var / s.size());

        // Convert ns → µs
        auto toUs = [](double ns)
        { return ns / 1000.0; };

        auto pct = [&](double p)
        {
            size_t i = static_cast<size_t>(p * s.size());
            return s[std::min(i, s.size() - 1)];
        };

        std::cout << "\n=== Latency (us) ===\n"
                  << "Samples: " << s.size() << "\n"
                  << std::fixed << std::setprecision(2)
                  << "Min:     " << toUs(s.front()) << "\n"
                  << "P50:     " << toUs(pct(0.50)) << "\n"
                  << "P90:     " << toUs(pct(0.90)) << "\n"
                  << "P99:     " << toUs(pct(0.99)) << "\n"
                  << "P99.9:   " << toUs(pct(0.999)) << "\n"
                  << "Max:     " << toUs(s.back()) << "\n"
                  << "Avg:     " << toUs(avg) << "\n"
                  << "StdDev:  " << toUs(sd) << "\n";
    }
};

// ── publisher ───────────────────────────────────────────────────────────────

static void runPublisher(const std::string &topic, uint64_t dur_s)
{
    using namespace std::chrono;

    FastIPC::IPC ipc(g_transport);
    BenchmarkMessage msg{};

    uint64_t count = 0;
    auto t0 = steady_clock::now();
    auto end = t0 + seconds(dur_s);

    while (g_running && steady_clock::now() < end)
    {
        msg.seq = count;
        msg.timestamp_ns =
            duration_cast<nanoseconds>(
                steady_clock::now().time_since_epoch())
                .count();

        ipc.publish(topic, msg);
        ++count;
    }

    double elapsed = duration_cast<duration<double>>(
                         steady_clock::now() - t0)
                         .count();

    double rate = count / elapsed;
    double bw = (count * BenchmarkMessage::kPayloadSize) / elapsed;

    std::cout << "\n=== Publisher Stats ===\n"
              << "Sent:       " << count << "\n"
              << "Duration:   " << std::fixed << std::setprecision(2)
              << elapsed << " s\n"
              << "Rate:       " << fmtRate(rate) << "\n"
              << "Throughput: " << fmtBW(bw) << "\n"
              << "Msg size:   " << BenchmarkMessage::kPayloadSize << " B\n";
}

// ── subscriber ──────────────────────────────────────────────────────────────

struct Listener
{
    uint64_t count = 0;
    LatencyStats latency;

    // Sample latency every Nth message to reduce overhead.
    static constexpr uint64_t kSampleInterval = 1000;

    void onMessage(const BenchmarkMessage &msg)
    {
        if (count % kSampleInterval == 0)
        {
            uint64_t now_ns =
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now().time_since_epoch())
                    .count();
            latency.add(now_ns - msg.timestamp_ns);
        }
        ++count;
    }
};

static void runSubscriber(const std::string &topic, uint64_t dur_s)
{
    using namespace std::chrono;

    // Slight delay so publisher creates the shm first.
    std::this_thread::sleep_for(milliseconds(100));

    FastIPC::IPC ipc(g_transport);
    Listener listener;

    ipc.subscribe(topic, &Listener::onMessage, &listener);

    auto t0 = steady_clock::now();
    auto end = t0 + seconds(dur_s);

    while (g_running && steady_clock::now() < end)
    {
        ipc.poll(100); // 100 ms timeout
    }

    double elapsed = duration_cast<duration<double>>(
                         steady_clock::now() - t0)
                         .count();

    auto st = ipc.stats(topic);
    uint64_t lost = st ? st->messages_lost : 0;
    uint64_t dropped = st ? st->messages_dropped : 0;

    double rate = listener.count / elapsed;
    double bw = (listener.count * BenchmarkMessage::kPayloadSize) / elapsed;

    std::cout << "\n=== Subscriber Stats ===\n"
              << "Received:   " << listener.count << "\n"
              << "Lost:       " << lost << "\n"
              << "Dropped:    " << dropped << "\n";
    if (listener.count + lost > 0)
        std::cout << "Loss rate:  " << std::fixed << std::setprecision(2)
                  << (100.0 * lost / (listener.count + lost)) << " %\n";
    std::cout << "Duration:   " << std::fixed << std::setprecision(2)
              << elapsed << " s\n"
              << "Rate:       " << fmtRate(rate) << "\n"
              << "Throughput: " << fmtBW(bw) << "\n";

    listener.latency.print();
}

// ── main ────────────────────────────────────────────────────────────────────

int main(int argc, char **argv)
{
    std::signal(SIGINT, signalHandler);
    std::signal(SIGTERM, signalHandler);

    if (argc < 3)
    {
        std::cerr << "Usage: " << argv[0]
                  << " <pub|sub> <topic> [duration_sec] [transport]\n";
        return 1;
    }

    std::string mode = argv[1];
    std::string topic = argv[2];
    uint64_t dur = (argc > 3) ? std::stoull(argv[3]) : 10;
    if (argc > 4)
        g_transport = argv[4];

    std::cout << "FastIPC Benchmark\n"
              << "Mode:    " << mode << "\n"
              << "Topic:   " << topic << "\n"
              << "Dur:     " << dur << " s\n"
              << "Xport:   " << g_transport << "\n"
              << "Ring:    4096 slots\n"
              << "Msg:     " << BenchmarkMessage::kPayloadSize << " B\n\n";

    try
    {
        if (mode == "pub")
            runPublisher(topic, dur);
        else if (mode == "sub")
            runSubscriber(topic, dur);
        else
        {
            std::cerr << "Invalid mode: use 'pub' or 'sub'\n";
            return 1;
        }
    }
    catch (const std::exception &e)
    {
        std::cerr << "Error: " << e.what() << "\n";
        return 1;
    }
    return 0;
}
