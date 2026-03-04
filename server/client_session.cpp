// =============================================================================
// client_session.cpp — Per-client TCP session implementation
// =============================================================================

#include "client_session.h"
#include "message_broker.h"
#include "common/protocol.h"

#include <iostream>
#include <unistd.h>

ClientSession::ClientSession(int sockfd, int client_id, MessageBroker& broker)
    : sockfd_(sockfd), client_id_(client_id), broker_(broker) {}

void ClientSession::run() {
    std::cout << "[Session " << client_id_ << "] Connected.\n";

    std::string request;
    while (protocol::recv_message(sockfd_, request)) {
        if (request.empty()) continue;
        handleRequest(request);
    }

    // Client disconnected — clean up
    std::cout << "[Session " << client_id_ << "] Disconnected.\n";
    broker_.removeClient(client_id_);
    ::close(sockfd_);
}

void ClientSession::handleRequest(const std::string& request) {
    auto parts = protocol::split(request, '#');
    if (parts.empty()) {
        sendResponse("ERROR: Empty command.");
        return;
    }

    const std::string& command = parts[0];
    const std::string topic = (parts.size() > 1) ? parts[1] : "";

    std::string response;

    if (command == "createTopic") {
        if (topic.empty()) {
            response = "ERROR: Topic name required.";
        } else {
            response = broker_.createTopic(topic);
        }
    } else if (command == "deleteTopic") {
        if (topic.empty()) {
            response = "ERROR: Topic name required.";
        } else {
            response = broker_.deleteTopic(topic);
        }
    } else if (command == "send") {
        if (parts.size() < 3) {
            response = "ERROR: Usage: send#<topic>#<message>";
        } else {
            // Rejoin everything after the second '#' as the message payload
            std::string payload;
            for (size_t i = 2; i < parts.size(); ++i) {
                if (i > 2) payload += '#';
                payload += parts[i];
            }
            response = broker_.sendMessage(topic, payload);
        }
    } else if (command == "subscribe") {
        if (topic.empty()) {
            response = "ERROR: Topic name required.";
        } else {
            response = broker_.subscribe(client_id_, topic);
        }
    } else if (command == "unsubscribe") {
        if (topic.empty()) {
            response = "ERROR: Topic name required.";
        } else {
            response = broker_.unsubscribe(client_id_, topic);
        }
    } else if (command == "pull") {
        if (topic.empty()) {
            response = "ERROR: Topic name required.";
        } else {
            response = broker_.pull(client_id_, topic);
        }
    } else if (command == "listTopics") {
        response = broker_.listTopics();
    } else {
        response = "ERROR: Unknown command '" + command + "'.";
    }

    sendResponse(response);
}

void ClientSession::sendResponse(const std::string& response) {
    if (!protocol::send_message(sockfd_, response)) {
        std::cerr << "[Session " << client_id_ << "] Failed to send response.\n";
    }
}
