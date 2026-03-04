// =============================================================================
// subscriber_main.cpp — Subscriber CLI
//
// Usage:
//   subscriber --subscribe <topic>
//   subscriber --subscribe <topic> --listen
//   subscriber --unsubscribe <topic>
//   subscriber --pull <topic>
// =============================================================================

#include "broker_client.h"
#include "common/protocol.h"

#include <chrono>
#include <csignal>
#include <iostream>
#include <string>
#include <thread>
#include <atomic>

static std::atomic<bool> g_running{true};

static void sig_handler(int /*sig*/) {
    g_running = false;
}

static void print_usage() {
    std::cout << "Distributed Message Broker — Subscriber\n\n"
              << "Usage:\n"
              << "  subscriber [options]\n\n"
              << "Options:\n"
              << "  --host <host>              Broker host (default: localhost)\n"
              << "  --port <port>              Broker port (default: 5555)\n"
              << "  --subscribe <topic>        Subscribe to a topic\n"
              << "  --unsubscribe <topic>      Unsubscribe from a topic\n"
              << "  --pull <topic>             Pull messages once from a topic\n"
              << "  --listen <topic>           Continuously poll for new messages\n"
              << "  --interval <ms>            Poll interval in ms (default: 1000)\n"
              << "  --help                     Show this help\n";
}

int main(int argc, char* argv[]) {
    std::string host = "localhost";
    int port = 5555;
    int poll_interval_ms = 1000;

    std::string subscribe_topic;
    std::string unsubscribe_topic;
    std::string pull_topic;
    std::string listen_topic;

    // Parse arguments
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--host" && i + 1 < argc) {
            host = argv[++i];
        } else if (arg == "--port" && i + 1 < argc) {
            port = std::atoi(argv[++i]);
        } else if (arg == "--subscribe" && i + 1 < argc) {
            subscribe_topic = argv[++i];
        } else if (arg == "--unsubscribe" && i + 1 < argc) {
            unsubscribe_topic = argv[++i];
        } else if (arg == "--pull" && i + 1 < argc) {
            pull_topic = argv[++i];
        } else if (arg == "--listen" && i + 1 < argc) {
            listen_topic = argv[++i];
        } else if (arg == "--interval" && i + 1 < argc) {
            poll_interval_ms = std::atoi(argv[++i]);
        } else if (arg == "--help") {
            print_usage();
            return 0;
        } else {
            std::cerr << "Unknown argument: " << arg << "\n\n";
            print_usage();
            return 1;
        }
    }

    bool has_action = !subscribe_topic.empty() || !unsubscribe_topic.empty()
                   || !pull_topic.empty() || !listen_topic.empty();
    if (!has_action) {
        print_usage();
        return 1;
    }

    // Connect to broker
    BrokerClient client(host, port);
    if (!client.connect()) {
        std::cerr << "Failed to connect to broker at " << host << ":" << port << "\n";
        return 1;
    }

    // ── Subscribe ───────────────────────────────────────────────────────
    if (!subscribe_topic.empty()) {
        std::cout << "Subscribing to topic: " << subscribe_topic << "\n";
        std::string resp = client.sendCommand(
            protocol::make_command("subscribe", subscribe_topic));
        std::cout << "Response: " << resp << "\n";
    }

    // ── Unsubscribe ─────────────────────────────────────────────────────
    if (!unsubscribe_topic.empty()) {
        std::cout << "Unsubscribing from topic: " << unsubscribe_topic << "\n";
        std::string resp = client.sendCommand(
            protocol::make_command("unsubscribe", unsubscribe_topic));
        std::cout << "Response: " << resp << "\n";
    }

    // ── One-shot pull ───────────────────────────────────────────────────
    if (!pull_topic.empty()) {
        std::string resp = client.sendCommand(
            protocol::make_command("pull", pull_topic));
        if (resp == "NO_MESSAGES") {
            std::cout << "No new messages on topic '" << pull_topic << "'.\n";
        } else {
            std::cout << resp << "\n";
        }
    }

    // ── Continuous listen loop ──────────────────────────────────────────
    if (!listen_topic.empty()) {
        // Install signal handler for graceful exit
        struct sigaction sa{};
        sa.sa_handler = sig_handler;
        sigemptyset(&sa.sa_mask);
        sa.sa_flags = 0;
        sigaction(SIGINT, &sa, nullptr);
        sigaction(SIGTERM, &sa, nullptr);

        std::cout << "Listening for messages on topic '" << listen_topic
                  << "' (Ctrl+C to stop, poll interval: " << poll_interval_ms << "ms)...\n";

        while (g_running) {
            std::string resp = client.sendCommand(
                protocol::make_command("pull", listen_topic));
            if (resp.empty()) {
                std::cerr << "Connection lost.\n";
                break;
            }
            if (resp != "NO_MESSAGES") {
                std::cout << resp << "\n";
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(poll_interval_ms));
        }
        std::cout << "\nStopped listening.\n";
    }

    client.disconnect();
    return 0;
}
