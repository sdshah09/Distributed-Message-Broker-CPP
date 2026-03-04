// =============================================================================
// message_broker.cpp — Implementation of the core message broker
// =============================================================================

#include "message_broker.h"

#include <sstream>

// ─── Topic Management ────────────────────────────────────────────────────────

std::string MessageBroker::createTopic(const std::string& topic) {
    std::unique_lock lock(mutex_);
    if (topics_.count(topic)) {
        return "ERROR: Topic '" + topic + "' already exists.";
    }
    topics_[topic] = {};
    subscribers_[topic] = {};
    return "SUCCESS: Topic '" + topic + "' created.";
}

std::string MessageBroker::deleteTopic(const std::string& topic) {
    std::unique_lock lock(mutex_);
    if (!topics_.count(topic)) {
        return "ERROR: Topic '" + topic + "' does not exist.";
    }
    // Clean up subscriber offsets for this topic
    for (int cid : subscribers_[topic]) {
        auto it = offsets_.find(cid);
        if (it != offsets_.end()) {
            it->second.erase(topic);
        }
    }
    topics_.erase(topic);
    subscribers_.erase(topic);
    return "SUCCESS: Topic '" + topic + "' deleted.";
}

std::string MessageBroker::listTopics() {
    std::shared_lock lock(mutex_);
    if (topics_.empty()) return "No topics available.";

    std::ostringstream oss;
    oss << "Topics (" << topics_.size() << "):";
    for (auto& [name, msgs] : topics_) {
        oss << "\n  - " << name << " (" << msgs.size() << " messages, "
            << subscribers_[name].size() << " subscribers)";
    }
    return oss.str();
}

// ─── Publishing ──────────────────────────────────────────────────────────────

std::string MessageBroker::sendMessage(const std::string& topic,
                                       const std::string& message) {
    std::unique_lock lock(mutex_);
    auto it = topics_.find(topic);
    if (it == topics_.end()) {
        return "ERROR: Topic '" + topic + "' does not exist.";
    }
    it->second.push_back(message);
    return "SUCCESS: Message sent to topic '" + topic + "'.";
}

// ─── Subscription ────────────────────────────────────────────────────────────

std::string MessageBroker::subscribe(int client_id, const std::string& topic) {
    std::unique_lock lock(mutex_);
    if (!topics_.count(topic)) {
        return "ERROR: Topic '" + topic + "' does not exist.";
    }
    if (subscribers_[topic].count(client_id)) {
        return "ERROR: Already subscribed to topic '" + topic + "'.";
    }
    subscribers_[topic].insert(client_id);
    // Start reading from the current end (only see new messages)
    offsets_[client_id][topic] = topics_[topic].size();
    return "SUCCESS: Subscribed to topic '" + topic + "'.";
}

std::string MessageBroker::unsubscribe(int client_id, const std::string& topic) {
    std::unique_lock lock(mutex_);
    if (!topics_.count(topic)) {
        return "ERROR: Topic '" + topic + "' does not exist.";
    }
    auto& subs = subscribers_[topic];
    if (!subs.count(client_id)) {
        return "ERROR: Not subscribed to topic '" + topic + "'.";
    }
    subs.erase(client_id);
    offsets_[client_id].erase(topic);
    return "SUCCESS: Unsubscribed from topic '" + topic + "'.";
}

std::string MessageBroker::pull(int client_id, const std::string& topic) {
    std::unique_lock lock(mutex_);

    // Check topic exists
    auto topic_it = topics_.find(topic);
    if (topic_it == topics_.end()) {
        return "ERROR: Topic '" + topic + "' does not exist.";
    }

    // Check subscription
    if (!subscribers_[topic].count(client_id)) {
        return "ERROR: Not subscribed to topic '" + topic + "'.";
    }

    auto& msgs = topic_it->second;
    size_t& offset = offsets_[client_id][topic];

    if (offset >= msgs.size()) {
        return "NO_MESSAGES";
    }

    // Collect unseen messages
    std::ostringstream oss;
    size_t count = 0;
    for (size_t i = offset; i < msgs.size(); ++i) {
        if (count > 0) oss << "\n";
        oss << "[" << topic << "] " << msgs[i];
        ++count;
    }
    offset = msgs.size();   // advance the read pointer

    return oss.str();
}

// ─── Cleanup ─────────────────────────────────────────────────────────────────

void MessageBroker::removeClient(int client_id) {
    std::unique_lock lock(mutex_);
    // Remove from all subscriber lists
    for (auto& [topic, subs] : subscribers_) {
        subs.erase(client_id);
    }
    // Remove all offsets
    offsets_.erase(client_id);
}
