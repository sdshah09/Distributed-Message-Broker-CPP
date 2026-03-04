// =============================================================================
// server/main.cpp — Message Broker server entry point
//
// Listens for TCP connections, spawns a std::thread per client, and supports
// graceful shutdown via SIGINT / SIGTERM.
// =============================================================================

#include "client_session.h"
#include "message_broker.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

// ─── Globals for signal handling ─────────────────────────────────────────────

static std::atomic<bool> g_running{true};
static int g_listen_fd = -1;

static void signal_handler(int /*sig*/) {
    g_running = false;
    // Unblock the accept() call by closing the listening socket
    if (g_listen_fd >= 0) {
        ::close(g_listen_fd);
        g_listen_fd = -1;
    }
}

// ─── Argument parsing ────────────────────────────────────────────────────────

struct ServerConfig {
    std::string host = "0.0.0.0";
    int port = 5555;
};

static ServerConfig parse_args(int argc, char* argv[]) {
    ServerConfig cfg;
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if ((arg == "--host" || arg == "-h") && i + 1 < argc) {
            cfg.host = argv[++i];
        } else if ((arg == "--port" || arg == "-p") && i + 1 < argc) {
            cfg.port = std::atoi(argv[++i]);
        } else if (arg == "--help") {
            std::cout << "Usage: broker_server [--host HOST] [--port PORT]\n"
                      << "  --host, -h   Bind address (default: 0.0.0.0)\n"
                      << "  --port, -p   Bind port    (default: 5555)\n";
            std::exit(0);
        }
    }
    return cfg;
}

// ─── Main ────────────────────────────────────────────────────────────────────

int main(int argc, char* argv[]) {
    auto cfg = parse_args(argc, argv);

    // Install signal handlers
    struct sigaction sa{};
    sa.sa_handler = signal_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);

    // Create listening socket
    g_listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (g_listen_fd < 0) {
        std::cerr << "ERROR: Failed to create socket.\n";
        return 1;
    }

    // Allow address reuse
    int opt = 1;
    setsockopt(g_listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    // Bind
    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(cfg.port));
    if (cfg.host == "0.0.0.0" || cfg.host == "localhost") {
        addr.sin_addr.s_addr = INADDR_ANY;
    } else {
        inet_pton(AF_INET, cfg.host.c_str(), &addr.sin_addr);
    }

    if (::bind(g_listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        std::cerr << "ERROR: Failed to bind to " << cfg.host << ":" << cfg.port
                  << " — " << strerror(errno) << "\n";
        ::close(g_listen_fd);
        return 1;
    }

    // Listen
    if (::listen(g_listen_fd, 128) < 0) {
        std::cerr << "ERROR: listen() failed.\n";
        ::close(g_listen_fd);
        return 1;
    }

    std::cout << "========================================\n"
              << "  Distributed Message Broker (C++)\n"
              << "  Listening on " << cfg.host << ":" << cfg.port << "\n"
              << "  Press Ctrl+C to shut down.\n"
              << "========================================\n";

    MessageBroker broker;
    std::vector<std::thread> sessions;
    int next_client_id = 1;

    while (g_running) {
        struct sockaddr_in client_addr{};
        socklen_t client_len = sizeof(client_addr);

        int client_fd = ::accept(g_listen_fd,
                                 reinterpret_cast<sockaddr*>(&client_addr),
                                 &client_len);
        if (client_fd < 0) {
            if (!g_running) break;      // shutdown requested
            std::cerr << "WARN: accept() failed: " << strerror(errno) << "\n";
            continue;
        }

        int cid = next_client_id++;
        char ip_buf[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &client_addr.sin_addr, ip_buf, sizeof(ip_buf));
        std::cout << "[Server] Client " << cid << " connected from "
                  << ip_buf << ":" << ntohs(client_addr.sin_port) << "\n";

        sessions.emplace_back([client_fd, cid, &broker]() {
            ClientSession session(client_fd, cid, broker);
            session.run();
        });
    }

    // ── Graceful shutdown ─────────────────────────────────────────────────
    std::cout << "\n[Server] Shutting down...\n";

    // Join all session threads
    for (auto& t : sessions) {
        if (t.joinable()) t.join();
    }

    std::cout << "[Server] Goodbye.\n";
    return 0;
}
