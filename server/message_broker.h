#pragma once
// =============================================================================
// message_broker.h — Core message broker logic
//
// Manages topics, messages, and subscriber tracking with per-subscriber offsets
// so that pull() returns only unseen messages without destroying them for others.
// =============================================================================

#include <cstddef>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

class MessageBroker {
public:
    // ── Topic management ────────────────────────────────────────────────
    std::string createTopic(const std::string& topic);
    std::string deleteTopic(const std::string& topic);
    std::string listTopics();

    // ── Publishing ──────────────────────────────────────────────────────
    std::string sendMessage(const std::string& topic, const std::string& message);

    // ── Subscription ────────────────────────────────────────────────────
    std::string subscribe(int client_id, const std::string& topic);
    std::string unsubscribe(int client_id, const std::string& topic);
    std::string pull(int client_id, const std::string& topic);

    // ── Cleanup on disconnect ───────────────────────────────────────────
    void removeClient(int client_id);

private:
    mutable std::shared_mutex mutex_;

    // topic -> list of messages
    std::unordered_map<std::string, std::vector<std::string>> topics_;

    // topic -> set of subscribed client IDs
    std::unordered_map<std::string, std::unordered_set<int>> subscribers_;

    // (client_id, topic) -> read offset into topics_[topic]
    std::unordered_map<int, std::unordered_map<std::string, size_t>> offsets_;
};
