#pragma once
// =============================================================================
// thread_safe_map.h — A thin thread-safe wrapper around std::unordered_map
//
// Uses std::shared_mutex so multiple readers can proceed concurrently while
// writers obtain exclusive access.
// =============================================================================

#include <functional>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>
#include <vector>

template <typename K, typename V>
class ThreadSafeMap {
public:
    /// Insert or overwrite a key.
    void insert(const K& key, const V& value) {
        std::unique_lock lock(mutex_);
        map_[key] = value;
    }

    /// Erase a key.  Returns true if it existed.
    bool erase(const K& key) {
        std::unique_lock lock(mutex_);
        return map_.erase(key) > 0;
    }

    /// Check if a key exists.
    bool contains(const K& key) const {
        std::shared_lock lock(mutex_);
        return map_.count(key) > 0;
    }

    /// Get a copy of the value.  Returns true if found.
    bool get(const K& key, V& out) const {
        std::shared_lock lock(mutex_);
        auto it = map_.find(key);
        if (it == map_.end()) return false;
        out = it->second;
        return true;
    }

    /// Perform an arbitrary read-write operation under exclusive lock.
    template <typename Fn>
    auto with_lock(Fn&& fn) -> decltype(fn(std::declval<std::unordered_map<K, V>&>())) {
        std::unique_lock lock(mutex_);
        return fn(map_);
    }

    /// Perform an arbitrary read-only operation under shared lock.
    template <typename Fn>
    auto with_shared_lock(Fn&& fn) const
        -> decltype(fn(std::declval<const std::unordered_map<K, V>&>())) {
        std::shared_lock lock(mutex_);
        return fn(map_);
    }

    /// Return all keys.
    std::vector<K> keys() const {
        std::shared_lock lock(mutex_);
        std::vector<K> result;
        result.reserve(map_.size());
        for (auto& [k, _] : map_) result.push_back(k);
        return result;
    }

private:
    mutable std::shared_mutex mutex_;
    std::unordered_map<K, V> map_;
};
