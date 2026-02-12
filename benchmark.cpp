#include "fast_ipc.hpp"
#include <iostream>
#include <chrono>
#include <thread>
#include <atomic>
#include <iomanip>
#include <csignal>
#include <vector>
#include <algorithm>
#include <cmath>
#include <sstream>

// 64-byte message payload
struct BenchmarkMessage
{
    uint64_t seq;
    uint64_t timestamp_ns;
    char payload[1024 - 2 * sizeof(uint64_t)]; // Total 1024 bytes
};

static_assert(sizeof(BenchmarkMessage) == 1024, "Message must be exactly 1024 bytes");

std::atomic<bool> g_running{true};

void signalHandler(int)
{
    g_running.store(false);
}

// Format message rate with appropriate unit
std::string formatMsgRate(double msg_per_sec)
{
    std::ostringstream oss;
    oss << std::fixed << std::setprecision(2);

    if (msg_per_sec >= 1e9)
    {
        oss << (msg_per_sec / 1e9) << " Gmsg/s";
    }
    else if (msg_per_sec >= 1e6)
    {
        oss << (msg_per_sec / 1e6) << " Mmsg/s";
    }
    else if (msg_per_sec >= 1e3)
    {
        oss << (msg_per_sec / 1e3) << " Kmsg/s";
    }
    else
    {
        oss << msg_per_sec << " msg/s";
    }

    return oss.str();
}

// Format throughput with appropriate unit
std::string formatThroughput(double bytes_per_sec)
{
    std::ostringstream oss;
    oss << std::fixed << std::setprecision(2);

    if (bytes_per_sec >= 1024.0 * 1024.0 * 1024.0)
    {
        oss << (bytes_per_sec / (1024.0 * 1024.0 * 1024.0)) << " GB/s";
    }
    else if (bytes_per_sec >= 1024.0 * 1024.0)
    {
        oss << (bytes_per_sec / (1024.0 * 1024.0)) << " MB/s";
    }
    else if (bytes_per_sec >= 1024.0)
    {
        oss << (bytes_per_sec / 1024.0) << " KB/s";
    }
    else
    {
        oss << bytes_per_sec << " B/s";
    }

    return oss.str();
}

struct LatencyStats
{
    std::vector<uint64_t> latencies;

    void add(uint64_t latency_ns)
    {
        latencies.push_back(latency_ns);
    }

    void print() const
    {
        if (latencies.empty())
            return;

        auto sorted = latencies;
        std::sort(sorted.begin(), sorted.end());

        uint64_t sum = 0;
        for (auto l : sorted)
            sum += l;
        double avg = static_cast<double>(sum) / sorted.size();

        // Calculate stddev
        double variance = 0;
        for (auto l : sorted)
        {
            double diff = l - avg;
            variance += diff * diff;
        }
        double stddev = std::sqrt(variance / sorted.size());

        auto percentile = [&](double p)
        {
            size_t idx = static_cast<size_t>(p * sorted.size());
            if (idx >= sorted.size())
                idx = sorted.size() - 1;
            return sorted[idx];
        };

        std::cout << "\n=== Latency Stats (ns) ===\n";
        std::cout << "Samples:   " << sorted.size() << "\n";
        std::cout << "Min:       " << sorted.front() << "\n";
        std::cout << "P50:       " << percentile(0.50) << "\n";
        std::cout << "P90:       " << percentile(0.90) << "\n";
        std::cout << "P99:       " << percentile(0.99) << "\n";
        std::cout << "P99.9:     " << percentile(0.999) << "\n";
        std::cout << "Max:       " << sorted.back() << "\n";
        std::cout << "Avg:       " << std::fixed << std::setprecision(0) << avg << "\n";
        std::cout << "StdDev:    " << std::fixed << std::setprecision(0) << stddev << "\n";
    }
};

void publisherThread(const std::string &topic, uint64_t duration_sec)
{
    using namespace std::chrono;

    FastIPC::Publisher<BenchmarkMessage, 4096> pub(topic);

    uint64_t count = 0;
    auto start = steady_clock::now();
    auto end = start + seconds(duration_sec);

    BenchmarkMessage msg{};

    while (g_running && steady_clock::now() < end)
    {
        msg.seq = count;
        msg.timestamp_ns = duration_cast<nanoseconds>(
                               steady_clock::now().time_since_epoch())
                               .count();

        pub.publish(msg);
        ++count;
    }

    auto elapsed = steady_clock::now() - start;
    double elapsed_sec = duration_cast<duration<double>>(elapsed).count();

    double msg_per_sec = count / elapsed_sec;
    double bytes_per_sec = (count * sizeof(BenchmarkMessage)) / elapsed_sec;

    std::cout << "\n=== Publisher Stats ===\n";
    std::cout << "Messages sent:  " << count << "\n";
    std::cout << "Duration:       " << std::fixed << std::setprecision(2) << elapsed_sec << " s\n";
    std::cout << "Rate:           " << formatMsgRate(msg_per_sec) << "\n";
    std::cout << "Throughput:     " << formatThroughput(bytes_per_sec) << "\n";
    std::cout << "Message size:   " << sizeof(BenchmarkMessage) << " bytes\n";
}

void subscriberThread(const std::string &topic, uint64_t duration_sec)
{
    using namespace std::chrono;

    // Give publisher time to start
    std::this_thread::sleep_for(milliseconds(100));

    FastIPC::Subscriber<BenchmarkMessage, 4096> sub(topic);

    uint64_t count = 0;
    uint64_t lost_at_start = 0;
    bool first_read = true;

    LatencyStats latency;
    // Sample every Nth message to avoid overhead
    constexpr uint64_t SAMPLE_INTERVAL = 1000;

    auto start = steady_clock::now();
    auto end = start + seconds(duration_sec);

    BenchmarkMessage msg;

    while (g_running && steady_clock::now() < end)
    {
        if (sub.readNext(msg))
        {
            if (first_read)
            {
                lost_at_start = sub.lostCount;
                first_read = false;
            }

            // Measure latency for sampled messages
            if (count % SAMPLE_INTERVAL == 0)
            {
                uint64_t now_ns = duration_cast<nanoseconds>(
                                      steady_clock::now().time_since_epoch())
                                      .count();
                uint64_t lat_ns = now_ns - msg.timestamp_ns;
                latency.add(lat_ns);
            }

            ++count;
        }
        else
        {
            // No data available, brief yield
            std::this_thread::yield();
        }
    }

    // Drain any remaining messages
    while (sub.readNext(msg))
    {
        ++count;
    }

    auto elapsed = steady_clock::now() - start;
    double elapsed_sec = duration_cast<duration<double>>(elapsed).count();

    uint64_t total_lost = sub.lostCount;
    uint64_t lost_during = total_lost - lost_at_start;

    double msg_per_sec = count / elapsed_sec;
    double bytes_per_sec = (count * sizeof(BenchmarkMessage)) / elapsed_sec;

    std::cout << "\n=== Subscriber Stats ===\n";
    std::cout << "Messages recv:  " << count << "\n";
    std::cout << "Messages lost:  " << lost_during << "\n";

    if (count + lost_during > 0)
    {
        std::cout << "Loss rate:      " << std::fixed << std::setprecision(2)
                  << (100.0 * lost_during / (count + lost_during)) << " %\n";
    }

    std::cout << "Duration:       " << std::fixed << std::setprecision(2) << elapsed_sec << " s\n";
    std::cout << "Rate:           " << formatMsgRate(msg_per_sec) << "\n";
    std::cout << "Throughput:     " << formatThroughput(bytes_per_sec) << "\n";

    latency.print();
}

int main(int argc, char **argv)
{
    std::signal(SIGINT, signalHandler);
    std::signal(SIGTERM, signalHandler);

    if (argc < 3)
    {
        std::cerr << "Usage: " << argv[0] << " <pub|sub> <topic> [duration_sec]\n";
        std::cerr << "Example:\n";
        std::cerr << "  Terminal 1: " << argv[0] << " pub bench_topic 10\n";
        std::cerr << "  Terminal 2: " << argv[0] << " sub bench_topic 10\n";
        return 1;
    }

    std::string mode = argv[1];
    std::string topic = argv[2];
    uint64_t duration = (argc > 3) ? std::stoull(argv[3]) : 10;

    std::cout << "FastIPC Benchmark\n";
    std::cout << "Mode:     " << mode << "\n";
    std::cout << "Topic:    " << topic << "\n";
    std::cout << "Duration: " << duration << " seconds\n";
    std::cout << "Ring:     4096 slots\n";
    std::cout << "Message:  " << sizeof(BenchmarkMessage) << " bytes\n\n";

    try
    {
        if (mode == "pub")
        {
            publisherThread(topic, duration);
        }
        else if (mode == "sub")
        {
            subscriberThread(topic, duration);
        }
        else
        {
            std::cerr << "Invalid mode. Use 'pub' or 'sub'\n";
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