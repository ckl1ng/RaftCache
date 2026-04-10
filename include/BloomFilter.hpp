#ifndef BLOOM_FILTER_H
#define BLOOM_FILTER_H

#include <vector>
#include <functional>

template <typename Key>
class BloomFilter {
private:
    std::vector<bool> bit_array;
    size_t bit_size;
    std::vector<int> seeds = {31, 131, 13131, 131313, 1313131};

    size_t hash(const Key& key, int seed) {
        std::hash<Key> hasher;
        size_t base_hash = hasher(key);
        return (base_hash * seed) % bit_size;
    }

public: 
    BloomFilter(size_t size = 1000000) : bit_size(size) {
        bit_array.resize(bit_size, false);
    }

    void add(const Key& key) {
        for (int seed : seeds) {
            size_t idx = hash(key, seed);
            bit_array[idx] = true;
        }
    }

    bool contains(const Key& key) {
        for (int seed : seeds) {
            size_t idx = hash(key, seed);
            if (!bit_array[idx]) {
                return false;
            }
        }
        return true;
    }
};

#endif