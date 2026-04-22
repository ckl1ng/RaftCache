#ifndef LFUCACHE_H
#define LFUCACHE_H

#include <unordered_map>
#include <list>
#include <mutex>
#include <chrono>
#include <optional>
#include "ICachePolicy.h"
#include "ExpirationGenerator.hpp"

template <typename Key, typename Value>
class LFUCache : public ICachePolicy<Key, Value> {
private:
    struct Node {
        Key key;
        Value val;
        int freq;
        TimePoint expire_at;
    };

    size_t capacity_;
    int min_freq_;
    std::mutex mtx;
    std::unordered_map<Key, typename std::list<Node>::iterator> key_table_;
    std::unordered_map<int, typename std::list<Node>> freq_table_;
    ExpirationGenerator ttl_gen;

public:
    LFUCache(int now_capacity = 10) : capacity_(now_capacity), min_freq_(1) {}
    
    std::optional<Value> get(Key key) override {
        std::lock_guard<std::mutex> lock(mtx);

        auto it = key_table_.find(key);
        if (it == key_table_.end()) return std::nullopt;
        auto now = std::chrono::steady_clock::now();
        int cnt = it->second->freq;

        if (now > it->second->expire_at) {
            freq_table_[cnt].erase(it->second);
            key_table_.erase(key);
            return std::nullopt;
        }

        freq_table_[cnt+1].splice(freq_table_[cnt+1].begin(), freq_table_[cnt], it->second);
        if (min_freq_ == cnt && freq_table_[cnt].size() == 0) min_freq_++;
        it->second->freq++;
        return it->second->val;
    }
    
    void put(Key key, Value value, int ttl_ms = 60000) override {
        std::lock_guard<std::mutex> lock(mtx);

        int final_ttl = ttl_gen.getJitteredTTL(ttl_ms, 5000);
        auto now = std::chrono::steady_clock::now();
        TimePoint expire_at = now + std::chrono::milliseconds(final_ttl);

        auto it = key_table_.find(key);

        if (it != key_table_.end()){
            int cnt = it->second->freq;
            freq_table_[cnt+1].splice(freq_table_[cnt+1].begin(), freq_table_[cnt], it->second);
            if (min_freq_ == cnt && freq_table_[cnt].size() == 0) min_freq_++;
            it->second->freq++;
            it->second->val = value;
            it->second->expire_at = expire_at;
        }
        else {
            if (key_table_.size() == capacity_) {
                key_table_.erase(freq_table_[min_freq_].rbegin()->key);
                freq_table_[min_freq_].pop_back();
            }

            freq_table_[1].push_front({key, value, 1, expire_at});
            key_table_[key] = freq_table_[1].begin();
            min_freq_ = 1;
        }
    }

    void remove(Key key) override {
        std::lock_guard<std::mutex> lock(mtx);
        
        auto it = key_table_.find(key);
        if (it == key_table_.end()) return;

        int cnt = it->second->freq;
        freq_table_[cnt].erase(it->second);
        key_table_.erase(key);
    }

    std::string SerializeToString() override {
        std::lock_guard<std::mutex> lock(mtx);
        std::ostringstream oss;
        auto now = std::chrono::steady_clock::now();
        
        oss << capacity_ << " " << min_freq_ << " " << key_table_.size() << "\n";
        
        for (const auto& pair : freq_table_) {
            for (const auto& node : pair.second) {
                int ttl = std::chrono::duration_cast<std::chrono::milliseconds>(node.expire_at - now).count();
                oss << node.key << " " << node.val << " " << node.freq << " " << ttl << "\n";
            }
        }
        return oss.str();
    }


    void DeserializeFromString(const std::string& snapshot) override {
        std::lock_guard<std::mutex> lock(mtx);
        key_table_.clear();
        freq_table_.clear();
        
        std::istringstream iss(snapshot);
        size_t stored_capacity, size;
        if (!(iss >> stored_capacity >> min_freq_ >> size)) return;
        
        auto now = std::chrono::steady_clock::now();
        for (size_t i = 0; i < size; ++i) {
            Key k; 
            Value v; 
            int freq, ttl;
            if (iss >> k >> v >> freq >> ttl) {
                if (ttl > 0) {
                    auto expire_at = now + std::chrono::milliseconds(ttl);
                    freq_table_[freq].push_back({k, v, freq, expire_at});
                    key_table_[k] = std::prev(freq_table_[freq].end());
                }
            }
        }
    }
};

#endif