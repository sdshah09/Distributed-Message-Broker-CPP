#pragma once
// =============================================================================
// broker_client.h — Shared TCP client base for publisher & subscriber
//
// Provides connect / disconnect / sendCommand / receiveResponse using the
// length-prefixed protocol from common/protocol.h.
// =============================================================================

#include <string>

class BrokerClient {
public:
    BrokerClient(const std::string& host = "localhost", int port = 5555);
    ~BrokerClient();

    // Non-copyable
    BrokerClient(const BrokerClient&) = delete;
    BrokerClient& operator=(const BrokerClient&) = delete;

    /// Establish connection to the broker.
    bool connect();

    /// Close the connection.
    void disconnect();

    /// Send a command and return the server's response.
    /// Returns empty string on failure.
    std::string sendCommand(const std::string& command);

    /// Check if connected.
    bool isConnected() const { return sockfd_ >= 0; }

private:
    std::string host_;
    int port_;
    int sockfd_;
};
