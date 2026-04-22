#ifndef LRUCACHE_H
#define LRUCACHE_H

#include <unordered_map>
#include <list>
#include <mutex>
#include <chrono>
#include <optional>
#include <sstream>
#include "ICachePolicy.h"
#include "ExpirationGenerator.hpp"

using TimePoint = std::chrono::time_point<std::chrono::steady_clock>;


template <typename Key, typename Value>
class LRUCache : public ICachePolicy<Key, Value> {
private: 
    struct Node {
        Key key;
        Value val;
        TimePoint expire_at;
    };

    size_t capacity_;
    std::mutex mtx;
    std::list<Node> lst_;
    std::unordered_map<Key, typename std::list<Node>::iterator> fd_;
    ExpirationGenerator ttl_gen;

public:
    LRUCache(int now_capacity = 10) : capacity_(now_capacity) {}
    
    std::optional<Value> get(Key key) override {
        std::lock_guard<std::mutex> lock(mtx);
        auto it = fd_.find(key);
        if (it == fd_.end()) return std::nullopt;
        auto now = std::chrono::steady_clock::now();

        if (now > it->second->expire_at) {
            lst_.erase(it->second);
            fd_.erase(key);
            return std::nullopt;
        }

        lst_.splice(lst_.begin(), lst_, it->second);
        return it->second->val;
    }
    
    void put(Key key, Value value, int ttl_ms = 60000) override {
        std::lock_guard<std::mutex> lock(mtx);
        int final_ttl = ttl_gen.getJitteredTTL(ttl_ms, 5000);
        auto now = std::chrono::steady_clock::now();
        TimePoint expire_at = now + std::chrono::milliseconds(final_ttl);

        if (fd_.count(key)){
            auto it = fd_[key];
            it->val = value;
            it->expire_at = expire_at;
            lst_.splice(lst_.begin(), lst_, it);
        }
        else {
            if (fd_.size() == capacity_) {
                auto it = lst_.rbegin();
                fd_.erase(it->key);
                lst_.pop_back();
            }

            lst_.push_front({key, value, expire_at});
            fd_[key] = lst_.begin();
        }
    }

    void remove(Key key) override {
        std::lock_guard<std::mutex> lock(mtx);
        auto it = fd_.find(key);
        if (it != fd_.end()) {
            lst_.erase(it->second);
            fd_.erase(it);
        }
    }

    std::string SerializeToString() override {
        std::lock_guard<std::mutex> lock(mtx);
        std::ostringstream oss;
        auto now = std::chrono::steady_clock::now();

        oss << capacity_ << " " << lst_.size() << "\n";

        for (const auto& node : lst_) {
            int ttl = std::chrono::duration_cast<std::chrono::milliseconds>(node.expire_at - now).count();
            oss << node.key << " " << node.val << " " << ttl << "\n";
        }
        return oss.str();
    }

    void DeserializeFromString(const std::string& snapshot) override {
        std::lock_guard<std::mutex> lock(mtx);
        lst_.clear();
        fd_.clear();
        
        std::istringstream iss(snapshot);
        size_t stored_capacity, size;
        if (!(iss >> stored_capacity >> size)) return;
        
        // capacity_ = stored_capacity; // 可选：是否用快照中的容量覆盖当前容量
        
        auto now = std::chrono::steady_clock::now();
        for (size_t i = 0; i < size; ++i) {
            Key k; 
            Value v; 
            int ttl;
            if (iss >> k >> v >> ttl) {
                if (ttl > 0) { // 只恢复未过期的数据
                    auto expire_at = now + std::chrono::milliseconds(ttl);
                    lst_.push_back({k, v, expire_at});
                    fd_[k] = std::prev(lst_.end());
                }
            }
        }
    }
};

#endif