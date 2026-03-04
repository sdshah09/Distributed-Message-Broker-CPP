// =============================================================================
// broker_client.cpp — Shared TCP client implementation
// =============================================================================

#include "broker_client.h"
#include "common/protocol.h"

#include <arpa/inet.h>
#include <netdb.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstring>
#include <iostream>

BrokerClient::BrokerClient(const std::string& host, int port)
    : host_(host), port_(port), sockfd_(-1) {}

BrokerClient::~BrokerClient() {
    disconnect();
}

bool BrokerClient::connect() {
    if (sockfd_ >= 0) return true;  // already connected

    sockfd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (sockfd_ < 0) {
        std::cerr << "ERROR: Failed to create socket.\n";
        return false;
    }

    // Resolve hostname
    struct addrinfo hints{}, *result = nullptr;
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;

    std::string port_str = std::to_string(port_);
    int rc = getaddrinfo(host_.c_str(), port_str.c_str(), &hints, &result);
    if (rc != 0 || !result) {
        std::cerr << "ERROR: Cannot resolve host '" << host_ << "': "
                  << gai_strerror(rc) << "\n";
        ::close(sockfd_);
        sockfd_ = -1;
        return false;
    }

    if (::connect(sockfd_, result->ai_addr, result->ai_addrlen) < 0) {
        std::cerr << "ERROR: Cannot connect to " << host_ << ":" << port_
                  << " — " << strerror(errno) << "\n";
        freeaddrinfo(result);
        ::close(sockfd_);
        sockfd_ = -1;
        return false;
    }

    freeaddrinfo(result);
    return true;
}

void BrokerClient::disconnect() {
    if (sockfd_ >= 0) {
        ::close(sockfd_);
        sockfd_ = -1;
    }
}

std::string BrokerClient::sendCommand(const std::string& command) {
    if (sockfd_ < 0) {
        std::cerr << "ERROR: Not connected.\n";
        return "";
    }

    if (!protocol::send_message(sockfd_, command)) {
        std::cerr << "ERROR: Failed to send command.\n";
        return "";
    }

    std::string response;
    if (!protocol::recv_message(sockfd_, response)) {
        std::cerr << "ERROR: Failed to receive response.\n";
        return "";
    }

    return response;
}
