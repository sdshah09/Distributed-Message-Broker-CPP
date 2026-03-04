// =============================================================================
// benchmark_create_topic.cpp — Measures createTopic throughput
//
// Spawns N threads, each creating unique topics for a fixed duration.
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

static const int DEFAULT_DURATION_SEC = 10;
static const int DEFAULT_NUM_CLIENTS = 3;

struct ClientResult {
    int client_id;
    int num_ops;
    double throughput;
};

void run_client(int client_id, int duration_sec,
                const std::string& host, int port, ClientResult& result) {
    BrokerClient client(host, port);
    if (!client.connect()) {
        std::cerr << "Client " << client_id << ": Failed to connect.\n";
        result = {client_id, 0, 0.0};
        return;
    }

    int num_ops = 0;
    auto start = std::chrono::steady_clock::now();
    auto deadline = start + std::chrono::seconds(duration_sec);

    while (std::chrono::steady_clock::now() < deadline) {
        std::string topic = "bench_topic_" + std::to_string(client_id)
                          + "_" + std::to_string(num_ops);
        std::string resp = client.sendCommand(
            protocol::make_command("createTopic", topic));
        if (resp.find("SUCCESS") != std::string::npos) {
            ++num_ops;
        }
    }

    auto end = std::chrono::steady_clock::now();
    double elapsed = std::chrono::duration<double>(end - start).count();
    double tp = num_ops / elapsed;

    result = {client_id, num_ops, tp};
    std::cout << "Client " << client_id << ": " << num_ops << " topics in "
              << std::fixed << std::setprecision(1) << elapsed << "s  →  "
              << std::setprecision(2) << tp << " ops/sec\n";
}

int main(int argc, char* argv[]) {
    std::string host = "localhost";
    int port = 5555;
    int num_clients = DEFAULT_NUM_CLIENTS;
    int duration = DEFAULT_DURATION_SEC;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--clients" && i + 1 < argc) num_clients = std::atoi(argv[++i]);
        else if (arg == "--duration" && i + 1 < argc) duration = std::atoi(argv[++i]);
        else if (arg == "--host" && i + 1 < argc) host = argv[++i];
        else if (arg == "--port" && i + 1 < argc) port = std::atoi(argv[++i]);
    }

    std::cout << "=== createTopic Benchmark ===\n"
              << "Clients: " << num_clients << "  Duration: " << duration << "s\n\n";

    std::vector<std::thread> threads;
    std::vector<ClientResult> results(num_clients);

    for (int i = 0; i < num_clients; ++i) {
        threads.emplace_back(run_client, i + 1, duration, host, port,
                             std::ref(results[i]));
    }
    for (auto& t : threads) t.join();

    double total_tp = 0;
    for (auto& r : results) total_tp += r.throughput;
    std::cout << "\nAggregate throughput: " << std::fixed << std::setprecision(2)
              << total_tp << " ops/sec\n"
              << "Average per client:  " << total_tp / num_clients << " ops/sec\n";

    return 0;
}
