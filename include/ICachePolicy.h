#ifndef ICACHE_POLICY_H
#define ICACHE_POLICY_H

#include <optional>
#include <string>

template <typename Key, typename Value>
class ICachePolicy {
public:
    virtual ~ICachePolicy() = default;
    virtual std::optional<Value> get(Key key) = 0;
    virtual void put(Key key, Value value, int ttl_ms = 60000) = 0;
    virtual void remove(Key key) = 0;

    virtual std::string SerializeToString() = 0;
    virtual void DeserializeFromString(const std::string& snapshot) = 0;
};

#endif