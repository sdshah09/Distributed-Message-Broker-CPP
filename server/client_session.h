#pragma once
// =============================================================================
// client_session.h — Per-client TCP session handler
//
// Each accepted connection is handled in its own std::thread.  The session
// reads length-prefixed messages, parses the command#topic[#payload] protocol,
// and dispatches to the MessageBroker.
// =============================================================================

#include <string>

class MessageBroker;   // forward declaration

class ClientSession {
public:
    ClientSession(int sockfd, int client_id, MessageBroker& broker);

    /// Entry point — run the session loop (blocking).
    void run();

private:
    void handleRequest(const std::string& request);
    void sendResponse(const std::string& response);

    int sockfd_;
    int client_id_;
    MessageBroker& broker_;
};
