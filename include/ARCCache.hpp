#ifndef ARCCACHE_H
#define ARCCACHE_H

#include <unordered_map>
#include <list>
#include <mutex>
#include <algorithm>
#include <chrono>
#include <optional>
#include "ICachePolicy.h"
#include "ExpirationGenerator.hpp"

template <typename Key, typename Value>
class ARCCache : public ICachePolicy<Key, Value> {
private:
    enum ListType { TYPE_T1 = 1, TYPE_T2 = 2, TYPE_B1 = 3, TYPE_B2 = 4 };

    struct Entry {
        Value value;
        typename std::list<Key>::iterator it;
        int type;             
        TimePoint expire_at;  
    };

    int c; 
    int p; 
    std::list<Key> T1, T2, B1, B2;
    std::unordered_map<Key, Entry> cache;
    
    std::mutex mtx;                 
    ExpirationGenerator ttl_gen;    

    void remove_from_list(Entry& e) {
        if (e.type == TYPE_T1) T1.erase(e.it);
        else if (e.type == TYPE_T2) T2.erase(e.it);
        else if (e.type == TYPE_B1) B1.erase(e.it);
        else if (e.type == TYPE_B2) B2.erase(e.it);
    }

    void delete_ghost_tail(std::list<Key>& ghost_list) {
        if (!ghost_list.empty()) {
            Key tail_key = ghost_list.back();
            ghost_list.pop_back();
            cache.erase(tail_key); 
        }
    }

    void replace(Key key) {
        if (!T1.empty() && (T1.size() > (size_t)p || (cache.count(key) && cache[key].type == TYPE_B2 && T1.size() == (size_t)p))) {
            Key old_key = T1.back();
            T1.pop_back();
            
            B1.push_front(old_key);
            cache[old_key].it = B1.begin();
            cache[old_key].type = TYPE_B1;
        } else {
            if (!T2.empty()) {
                Key old_key = T2.back();
                T2.pop_back();
                
                B2.push_front(old_key);
                cache[old_key].it = B2.begin();
                cache[old_key].type = TYPE_B2;
            }
        }
    }

public:
    ARCCache(int capacity = 10) : c(capacity), p(0) {}

    std::optional<Value> get(Key key) override {
        std::lock_guard<std::mutex> lock(mtx);
        
        auto it = cache.find(key);
        if (it == cache.end()) return std::nullopt;

        Entry& entry = it->second;

        if (std::chrono::steady_clock::now() > entry.expire_at) {
            remove_from_list(entry);
            cache.erase(it);
            return std::nullopt;
        }

        if (entry.type == TYPE_B1 || entry.type == TYPE_B2) {
            return std::nullopt;
        }

        remove_from_list(entry);
        T2.push_front(key);
        entry.it = T2.begin();
        entry.type = TYPE_T2;

        return entry.value;
    }

    void put(Key key, Value val, int ttl_ms = 60000) override {
        std::lock_guard<std::mutex> lock(mtx);
        auto expire = std::chrono::steady_clock::now() + std::chrono::milliseconds(ttl_gen.generate(ttl_ms));

        if (cache.count(key)) {
            Entry& entry = cache[key];
            remove_from_list(entry);
            
            if (entry.type == TYPE_T1 || entry.type == TYPE_T2) {
                entry.value = val;
                entry.expire_at = expire;
            } else if (entry.type == TYPE_B1) {
                p = std::min(c, p + (int)std::max(B1.size() / std::max(B2.size(), (size_t)1), (size_t)1));
                replace(key);
                entry.value = val;
                entry.expire_at = expire;
            } else if (entry.type == TYPE_B2) {
                p = std::max(0, p - (int)std::max(B2.size() / std::max(B1.size(), (size_t)1), (size_t)1));
                replace(key);
                entry.value = val;
                entry.expire_at = expire;
            }
            
            T2.push_front(key);
            entry.it = T2.begin();
            entry.type = TYPE_T2;
        } else {
            if (T1.size() + B1.size() == (size_t)c) {
                if (T1.size() < (size_t)c) {
                    delete_ghost_tail(B1);
                    replace(key);
                } else {
                    Key old_key = T1.back();
                    T1.pop_back();
                    cache.erase(old_key);
                }
            } else if (T1.size() + B1.size() + T2.size() + B2.size() >= (size_t)c) {
                if (T1.size() + B1.size() + T2.size() + B2.size() == (size_t)2 * c) {
                    delete_ghost_tail(B2);
                }
                replace(key);
            }

            T1.push_front(key);
            cache[key] = {val, T1.begin(), TYPE_T1, expire};
        }
    }

    void remove(Key key) override {
        std::lock_guard<std::mutex> lock(mtx);
        auto it = cache.find(key);
        if (it != cache.end()) {
            remove_from_list(it->second); // 调用你现有的私有辅助函数
            cache.erase(it);
        }
    }

    std::string SerializeToString() override {
        std::lock_guard<std::mutex> lock(mtx);
        std::ostringstream oss;
        auto now = std::chrono::steady_clock::now();
        
        oss << c << " " << p << "\n";
        oss << T1.size() << " " << T2.size() << " " << B1.size() << " " << B2.size() << "\n";

        // 定义一个 Lambda 来遍历并序列化具体的队列
        auto serialize_list = [&](const std::list<Key>& lst) {
            for (const auto& k : lst) {
                if (cache.count(k)) {
                    auto& entry = cache[k];
                    int ttl = std::chrono::duration_cast<std::chrono::milliseconds>(entry.expire_at - now).count();
                    oss << k << " " << entry.value << " " << entry.type << " " << ttl << "\n";
                }
            }
        };

        serialize_list(T1);
        serialize_list(T2);
        serialize_list(B1);
        serialize_list(B2);

        return oss.str();
    }

    void DeserializeFromString(const std::string& snapshot) override {
        std::lock_guard<std::mutex> lock(mtx);
        cache.clear();
        T1.clear(); T2.clear(); B1.clear(); B2.clear();
        
        std::istringstream iss(snapshot);
        size_t t1_size, t2_size, b1_size, b2_size;
        if (!(iss >> c >> p >> t1_size >> t2_size >> b1_size >> b2_size)) return;
        
        auto now = std::chrono::steady_clock::now();
        size_t total_size = t1_size + t2_size + b1_size + b2_size;
        
        for (size_t i = 0; i < total_size; ++i) {
            Key k; 
            Value v; 
            int type, ttl;
            if (iss >> k >> v >> type >> ttl) {
                auto expire_at = now + std::chrono::milliseconds(ttl);
                
                // 恢复到对应链表和 cache 表中
                if (type == TYPE_T1) {
                    T1.push_back(k);
                    cache[k] = {v, std::prev(T1.end()), type, expire_at};
                } else if (type == TYPE_T2) {
                    T2.push_back(k);
                    cache[k] = {v, std::prev(T2.end()), type, expire_at};
                } else if (type == TYPE_B1) {
                    B1.push_back(k);
                    cache[k] = {v, std::prev(B1.end()), type, expire_at};
                } else if (type == TYPE_B2) {
                    B2.push_back(k);
                    cache[k] = {v, std::prev(B2.end()), type, expire_at};
                }
            }
        }
    }
};

#endif