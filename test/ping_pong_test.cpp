// =============================================================================
// ping_pong_test.cpp — End-to-end publisher↔subscriber test
//
// Spawns N publisher/subscriber pairs.  Each publisher creates a topic,
// sends M messages; the paired subscriber subscribes and pulls all M messages.
// Measures round-trip throughput for both sides.
// =============================================================================

#include "client/broker_client.h"
#include "common/protocol.h"

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>
#include <vector>
#include <mutex>
#include <condition_variable>

static const int DEFAULT_NUM_PAIRS = 3;
static const int DEFAULT_NUM_MESSAGES = 50;

// Barrier to synchronize topic creation before subscribers start
static std::mutex barrier_mutex;
static std::condition_variable barrier_cv;
static std::atomic<int> topics_created{0};

struct PerfResult {
    int id;
    std::string role;
    int num_ops;
    double throughput;
};

void publisher_worker(int pair_id, int num_messages,
                      const std::string& host, int port, PerfResult& result) {
    BrokerClient client(host, port);
    if (!client.connect()) {
        std::cerr << "Publisher " << pair_id << ": Failed to connect.\n";
        result = {pair_id, "publisher", 0, 0.0};
        return;
    }

    std::string topic = "ping_topic_" + std::to_string(pair_id);

    // Create topic
    std::string resp = client.sendCommand(
        protocol::make_command("createTopic", topic));
    if (resp.find("SUCCESS") == std::string::npos) {
        std::cerr << "Publisher " << pair_id << ": Failed to create topic: "
                  << resp << "\n";
        result = {pair_id, "publisher", 0, 0.0};
        return;
    }

    // Signal that topic is ready
    {
        std::lock_guard<std::mutex> lock(barrier_mutex);
        topics_created++;
    }
    barrier_cv.notify_all();

    // Send messages
    int sent = 0;
    auto start = std::chrono::steady_clock::now();

    for (int i = 0; i < num_messages; ++i) {
        std::string msg = "ping_message_" + std::to_string(i);
        resp = client.sendCommand(protocol::make_command("send", topic, msg));
        if (resp.find("SUCCESS") != std::string::npos) {
            ++sent;
        }
        // Small delay to allow subscriber to keep up
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    auto end = std::chrono::steady_clock::now();
    double elapsed = std::chrono::duration<double>(end - start).count();
    double tp = sent / elapsed;

    result = {pair_id, "publisher", sent, tp};
    std::cout << "Publisher " << pair_id << ": sent " << sent << " / "
              << num_messages << " messages  →  "
              << std::fixed << std::setprecision(2) << tp << " msg/sec\n";
}

void subscriber_worker(int pair_id, int num_pairs, int num_messages,
                        const std::string& host, int port, PerfResult& result) {
    BrokerClient client(host, port);
    if (!client.connect()) {
        std::cerr << "Subscriber " << pair_id << ": Failed to connect.\n";
        result = {pair_id, "subscriber", 0, 0.0};
        return;
    }

    // Wait until all topics are created
    {
        std::unique_lock<std::mutex> lock(barrier_mutex);
        barrier_cv.wait(lock, [&]() {
            return topics_created.load() >= num_pairs;
        });
    }

    std::string topic = "ping_topic_" + std::to_string(pair_id);

    // Subscribe
    std::string resp = client.sendCommand(
        protocol::make_command("subscribe", topic));
    if (resp.find("SUCCESS") == std::string::npos) {
        std::cerr << "Subscriber " << pair_id << ": Failed to subscribe: "
                  << resp << "\n";
        result = {pair_id, "subscriber", 0, 0.0};
        return;
    }

    // Pull messages
    int received = 0;
    auto start = std::chrono::steady_clock::now();
    int empty_count = 0;

    while (received < num_messages && empty_count < 100) {
        resp = client.sendCommand(protocol::make_command("pull", topic));
        if (resp == "NO_MESSAGES") {
            ++empty_count;
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        } else if (!resp.empty()) {
            // Count how many messages were in this batch
            int lines = 1;
            for (char c : resp) if (c == '\n') ++lines;
            received += lines;
            empty_count = 0;
        }
    }

    auto end = std::chrono::steady_clock::now();
    double elapsed = std::chrono::duration<double>(end - start).count();
    double tp = received / elapsed;

    result = {pair_id, "subscriber", received, tp};
    std::cout << "Subscriber " << pair_id << ": received " << received
              << " messages  →  "
              << std::fixed << std::setprecision(2) << tp << " msg/sec\n";
}

int main(int argc, char* argv[]) {
    std::string host = "localhost";
    int port = 5555;
    int num_pairs = DEFAULT_NUM_PAIRS;
    int num_messages = DEFAULT_NUM_MESSAGES;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--pairs" && i + 1 < argc) num_pairs = std::atoi(argv[++i]);
        else if (arg == "--messages" && i + 1 < argc) num_messages = std::atoi(argv[++i]);
        else if (arg == "--host" && i + 1 < argc) host = argv[++i];
        else if (arg == "--port" && i + 1 < argc) port = std::atoi(argv[++i]);
    }

    std::cout << "=== Ping-Pong Test ===\n"
              << "Pairs: " << num_pairs << "  Messages per pair: "
              << num_messages << "\n\n";

    std::vector<std::thread> threads;
    std::vector<PerfResult> pub_results(num_pairs);
    std::vector<PerfResult> sub_results(num_pairs);

    // Launch all pairs
    for (int i = 0; i < num_pairs; ++i) {
        threads.emplace_back(publisher_worker, i + 1, num_messages,
                             host, port, std::ref(pub_results[i]));
        threads.emplace_back(subscriber_worker, i + 1, num_pairs, num_messages,
                             host, port, std::ref(sub_results[i]));
    }

    for (auto& t : threads) t.join();

    // Summary
    std::cout << "\n=== Summary ===\n";
    double total_pub_tp = 0, total_sub_tp = 0;
    for (auto& r : pub_results) total_pub_tp += r.throughput;
    for (auto& r : sub_results) total_sub_tp += r.throughput;

    std::cout << "Avg publisher throughput:  " << std::fixed << std::setprecision(2)
              << total_pub_tp / num_pairs << " msg/sec\n"
              << "Avg subscriber throughput: " << total_sub_tp / num_pairs
              << " msg/sec\n";

    return 0;
}
