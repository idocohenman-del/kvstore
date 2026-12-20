// The keyspace: every key maps to an Entry holding a string, list or hash.
//
// Besides the hash table itself, the store keeps two side structures:
//   * an LRU list (most recently used at the front) for maxmemory eviction;
//   * a "volatile" set of keys that have a TTL, so active expiry can pick
//     random candidates in O(1) instead of scanning every key.
//
// Time is injected through a Clock so tests can move time forward instantly.
#pragma once

#include <cstdint>
#include <deque>
#include <functional>
#include <list>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

namespace kv {

using Clock = std::function<int64_t()>;  // milliseconds since the Unix epoch
int64_t system_now_ms();

enum class Status { Ok, WrongType, NotInteger, Overflow };

using List = std::deque<std::string>;
using Hash = std::unordered_map<std::string, std::string>;
using Value = std::variant<std::string, List, Hash>;

enum class ValueType { String = 0, List = 1, Hash = 2 };

struct Entry {
    Value value;
    int64_t expire_at = -1;  // absolute ms timestamp, -1 = no TTL
    std::size_t mem = 0;     // estimated bytes used by key + value
    std::list<std::string>::iterator lru;
};

enum class EvictionPolicy { NoEviction, AllKeysLru };

struct StoreStats {
    uint64_t expired_keys = 0;
    uint64_t evicted_keys = 0;
};

class Store {
public:
    explicit Store(Clock clock = system_now_ms);

    // Called with the key name whenever a key disappears because it expired or
    // was evicted. The engine uses it to write DEL into the append-only file.
    std::function<void(const std::string&)> on_key_removed;

    void set_maxmemory(std::size_t bytes, EvictionPolicy policy);
    std::size_t maxmemory() const { return maxmemory_; }
    EvictionPolicy policy() const { return policy_; }

    // ---- strings ----
    struct SetOptions {
        int64_t expire_at = -1;  // absolute ms; -1 = no TTL
        bool nx = false;         // only set if the key does not exist
        bool xx = false;         // only set if the key already exists
        bool keep_ttl = false;   // keep the existing TTL
    };
    // Returns false when an NX/XX condition prevented the write.
    bool set(const std::string& key, std::string value, const SetOptions& opt);
    std::optional<std::string> get(const std::string& key, Status& st);
    Status incr_by(const std::string& key, long long delta, long long& result);

    // ---- generic ----
    bool del(const std::string& key);
    bool exists(const std::string& key);
    std::optional<ValueType> type(const std::string& key);
    bool expire_at(const std::string& key, int64_t at_ms);  // false if missing
    long long pttl(const std::string& key);                 // -2 missing, -1 no TTL
    bool persist(const std::string& key);
    std::vector<std::string> keys(std::string_view pattern);
    void flush();
    std::size_t size() const { return map_.size(); }
    std::size_t volatile_count() const { return volatile_keys_.size(); }

    // ---- lists ----
    Status push(const std::string& key, const std::vector<std::string>& values, bool front, std::size_t& new_len);
    std::optional<std::string> pop(const std::string& key, bool front, Status& st);
    Status range(const std::string& key, long long start, long long stop, std::vector<std::string>& out);
    Status llen(const std::string& key, std::size_t& len);

    // ---- hashes ----
    Status hset(const std::string& key, const std::vector<std::pair<std::string, std::string>>& fields,
                std::size_t& added);
    std::optional<std::string> hget(const std::string& key, const std::string& field, Status& st);
    Status hgetall(const std::string& key, std::vector<std::pair<std::string, std::string>>& out);
    Status hdel(const std::string& key, const std::vector<std::string>& fields, std::size_t& removed);
    Status hlen(const std::string& key, std::size_t& len);

    // ---- memory & eviction ----
    std::size_t used_memory() const { return used_memory_; }
    bool over_limit() const { return maxmemory_ > 0 && used_memory_ > maxmemory_; }
    // Evict least-recently-used keys until under maxmemory (allkeys-lru only).
    std::size_t evict_if_needed();

    // ---- expiry ----
    // Redis-style active expiry: sample random keys that have a TTL, delete the
    // expired ones, and repeat while more than 25% of a sample was expired.
    std::size_t active_expire_cycle(std::size_t sample_size = 20);

    const StoreStats& stats() const { return stats_; }
    int64_t now() const { return clock_(); }

    // Visit every live (non-expired) key. Read-only: used for snapshots.
    void for_each(const std::function<void(const std::string&, const Entry&)>& fn) const;

private:
    using Map = std::unordered_map<std::string, Entry>;

    Entry* find(const std::string& key);  // lazy expiry + LRU touch
    Entry& create(const std::string& key, Value v);
    void remove(Map::iterator it);
    void expire_now(Map::iterator it);
    void adjust_mem(Entry& e, long long delta);
    void set_ttl(const std::string& key, Entry& e, int64_t at_ms);
    bool is_expired(const Entry& e) const { return e.expire_at >= 0 && e.expire_at <= clock_(); }

    static std::size_t value_mem(const Value& v);

    Clock clock_;
    Map map_;
    std::list<std::string> lru_;  // front = most recently used

    // Keys with a TTL, stored so a random one can be picked in O(1).
    std::vector<std::string> volatile_keys_;
    std::unordered_map<std::string, std::size_t> volatile_pos_;
    void volatile_add(const std::string& key);
    void volatile_remove(const std::string& key);

    std::size_t used_memory_ = 0;
    std::size_t maxmemory_ = 0;
    EvictionPolicy policy_ = EvictionPolicy::NoEviction;
    StoreStats stats_;
    std::mt19937_64 rng_{0x6b76u};
};

// Rough per-item overheads used for memory accounting. These are estimates of
// the allocator + container cost, not exact numbers; Redis does the same.
constexpr std::size_t kKeyOverhead = 96;
constexpr std::size_t kListItemOverhead = 32;
constexpr std::size_t kHashItemOverhead = 64;

}  // namespace kv
