#ifndef SAFECACHE_H
#define SAFECACHE_H

#include <mutex>
#include <vector>
#include <memory>
#include <optional>
#include <functional>
#include "BloomFilter.hpp"
#include "ICachePolicy.h"
#include "LRUCache.hpp"
#include "LFUCache.hpp"
#include "ARCCache.hpp"

enum class CacheAlgo { LRU, LFU, ARC };

template <typename Key, typename Value>
class SafeCache {
private:
    std::vector<std::unique_ptr<ICachePolicy<Key, Value>>> shards_; 
    size_t shard_num_;                                  

    static const int SF_LOCK_POOL_SIZE = 128;
    std::mutex mtx_[SF_LOCK_POOL_SIZE];

    BloomFilter<Key> blf; 

public:
    SafeCache(size_t num, size_t capacity, CacheAlgo algo = CacheAlgo::LRU) : shard_num_(num) {
        shards_.reserve(num);
        for (size_t i = 0; i < num; i++) {
            if (algo == CacheAlgo::LRU) {
                shards_.emplace_back(std::make_unique<LRUCache<Key, Value>>(capacity));
            }
            else if (algo == CacheAlgo::LFU) {
                shards_.emplace_back(std::make_unique<LFUCache<Key, Value>>(capacity));
            }
            else if(algo == CacheAlgo::ARC) {
                shards_.emplace_back(std::make_unique<ARCCache<Key, Value>>(capacity));
            }
        }
    }

    void addToBloomFilter(Key key) {
        blf.add(key);
    }

    std::optional<Value> get(Key key) {
        size_t hash_val = std::hash<Key>{}(key);
        size_t id = hash_val % shard_num_;
        return shards_[id]->get(key);
    }

    Value get(Key key, std::function<Value(Key)> db_loader, int ttl_ms = 60000) {
        std::optional<Value> val = get(key);
        if (val.has_value()) {
            return val.value();
        }

        if (!blf.contains(key)) {
            return Value{}; // 返回默认构造值，表示被布隆过滤器拦截
        }

        size_t lock_idx = std::hash<Key>{}(key) % SF_LOCK_POOL_SIZE;
        std::lock_guard<std::mutex> sf_lock(mtx_[lock_idx]);

        val = get(key);
        if (val.has_value()) {
            return val.value();
        }

        addToBloomFilter(key);
        Value db_val = db_loader(key);

        put(key, db_val, ttl_ms);
        return db_val;
    }

    void put(Key key, Value value, int ttl_ms = 60000) {
        size_t hash_val = std::hash<Key>{}(key);
        size_t id = hash_val % shard_num_;
        shards_[id]->put(key, value, ttl_ms);
    }

    void remove(Key key) {
        size_t hash_val = std::hash<Key>{}(key);
        size_t id = hash_val % shard_num_;
        shards_[id]->remove(key);
    }
};

#endif