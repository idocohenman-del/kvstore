#include "kv/store.hpp"

#include <chrono>

#include "kv/glob.hpp"
#include "kv/resp.hpp"

namespace kv {

int64_t system_now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

Store::Store(Clock clock) : clock_(std::move(clock)) {}

void Store::set_maxmemory(std::size_t bytes, EvictionPolicy policy) {
    maxmemory_ = bytes;
    policy_ = policy;
}

std::size_t Store::value_mem(const Value& v) {
    if (const auto* s = std::get_if<std::string>(&v)) return s->size();
    std::size_t total = 0;
    if (const auto* l = std::get_if<List>(&v)) {
        for (const auto& item : *l) total += item.size() + kListItemOverhead;
    } else if (const auto* h = std::get_if<Hash>(&v)) {
        for (const auto& [f, val] : *h) total += f.size() + val.size() + kHashItemOverhead;
    }
    return total;
}

// ---------------------------------------------------------------------------
// internal helpers
// ---------------------------------------------------------------------------

Entry* Store::find(const std::string& key) {
    auto it = map_.find(key);
    if (it == map_.end()) return nullptr;
    if (is_expired(it->second)) {  // lazy expiry: the key dies the moment someone looks at it
        expire_now(it);
        return nullptr;
    }
    lru_.splice(lru_.begin(), lru_, it->second.lru);  // O(1) move to front
    return &it->second;
}

Entry& Store::create(const std::string& key, Value v) {
    auto [it, inserted] = map_.try_emplace(key);
    (void)inserted;
    Entry& e = it->second;
    e.value = std::move(v);
    lru_.push_front(key);
    e.lru = lru_.begin();
    e.mem = key.size() + kKeyOverhead + value_mem(e.value);
    used_memory_ += e.mem;
    return e;
}

void Store::remove(Map::iterator it) {
    Entry& e = it->second;
    if (e.expire_at >= 0) volatile_remove(it->first);
    lru_.erase(e.lru);
    used_memory_ -= e.mem;
    map_.erase(it);
}

void Store::expire_now(Map::iterator it) {
    const std::string key = it->first;
    remove(it);
    ++stats_.expired_keys;
    if (on_key_removed) on_key_removed(key);
}

void Store::adjust_mem(Entry& e, long long delta) {
    e.mem = static_cast<std::size_t>(static_cast<long long>(e.mem) + delta);
    used_memory_ = static_cast<std::size_t>(static_cast<long long>(used_memory_) + delta);
}

void Store::set_ttl(const std::string& key, Entry& e, int64_t at_ms) {
    if (at_ms < 0) {
        if (e.expire_at >= 0) volatile_remove(key);
        e.expire_at = -1;
        return;
    }
    if (e.expire_at < 0) volatile_add(key);
    e.expire_at = at_ms;
}

void Store::volatile_add(const std::string& key) {
    volatile_pos_[key] = volatile_keys_.size();
    volatile_keys_.push_back(key);
}

void Store::volatile_remove(const std::string& key) {
    auto it = volatile_pos_.find(key);
    if (it == volatile_pos_.end()) return;
    const std::size_t idx = it->second;
    // Swap with the last element so removal is O(1).
    if (idx != volatile_keys_.size() - 1) {
        volatile_keys_[idx] = std::move(volatile_keys_.back());
        volatile_pos_[volatile_keys_[idx]] = idx;
    }
    volatile_keys_.pop_back();
    volatile_pos_.erase(key);
}

// ---------------------------------------------------------------------------
// strings
// ---------------------------------------------------------------------------

bool Store::set(const std::string& key, std::string value, const SetOptions& opt) {
    Entry* e = find(key);
    if (opt.nx && e) return false;
    if (opt.xx && !e) return false;
    if (e) {
        const int64_t ttl = opt.keep_ttl ? e->expire_at : opt.expire_at;
        const long long delta =
            static_cast<long long>(value.size()) - static_cast<long long>(value_mem(e->value));
        e->value = std::move(value);
        adjust_mem(*e, delta);
        set_ttl(key, *e, ttl);
    } else {
        Entry& ne = create(key, std::move(value));
        set_ttl(key, ne, opt.expire_at);
    }
    return true;
}

std::optional<std::string> Store::get(const std::string& key, Status& st) {
    st = Status::Ok;
    Entry* e = find(key);
    if (!e) return std::nullopt;
    const auto* s = std::get_if<std::string>(&e->value);
    if (!s) {
        st = Status::WrongType;
        return std::nullopt;
    }
    return *s;
}

Status Store::incr_by(const std::string& key, long long delta, long long& result) {
    Entry* e = find(key);
    if (!e) {
        result = delta;
        create(key, std::to_string(delta));
        return Status::Ok;
    }
    auto* s = std::get_if<std::string>(&e->value);
    if (!s) return Status::WrongType;
    long long current = 0;
    if (!resp::parse_int(*s, current)) return Status::NotInteger;
    if (__builtin_add_overflow(current, delta, &result)) return Status::Overflow;
    std::string next = std::to_string(result);
    const long long d = static_cast<long long>(next.size()) - static_cast<long long>(s->size());
    *s = std::move(next);
    adjust_mem(*e, d);
    return Status::Ok;
}

// ---------------------------------------------------------------------------
// generic
// ---------------------------------------------------------------------------

bool Store::del(const std::string& key) {
    auto it = map_.find(key);
    if (it == map_.end()) return false;
    if (is_expired(it->second)) {
        expire_now(it);
        return false;
    }
    remove(it);
    return true;
}

bool Store::exists(const std::string& key) { return find(key) != nullptr; }

std::optional<ValueType> Store::type(const std::string& key) {
    Entry* e = find(key);
    if (!e) return std::nullopt;
    return static_cast<ValueType>(e->value.index());
}

bool Store::expire_at(const std::string& key, int64_t at_ms) {
    Entry* e = find(key);
    if (!e) return false;
    if (at_ms <= clock_()) {  // a TTL in the past deletes the key right away
        remove(map_.find(key));
        return true;
    }
    set_ttl(key, *e, at_ms);
    return true;
}

long long Store::pttl(const std::string& key) {
    Entry* e = find(key);
    if (!e) return -2;
    if (e->expire_at < 0) return -1;
    return e->expire_at - clock_();
}

bool Store::persist(const std::string& key) {
    Entry* e = find(key);
    if (!e || e->expire_at < 0) return false;
    set_ttl(key, *e, -1);
    return true;
}

std::vector<std::string> Store::keys(std::string_view pattern) {
    std::vector<std::string> out;
    const bool all = pattern == "*";
    for (const auto& [k, e] : map_) {
        if (is_expired(e)) continue;
        if (all || glob_match(pattern, k)) out.push_back(k);
    }
    return out;
}

void Store::flush() {
    map_.clear();
    lru_.clear();
    volatile_keys_.clear();
    volatile_pos_.clear();
    used_memory_ = 0;
}

// ---------------------------------------------------------------------------
// lists
// ---------------------------------------------------------------------------

Status Store::push(const std::string& key, const std::vector<std::string>& values, bool front,
                   std::size_t& new_len) {
    Entry* e = find(key);
    if (!e) e = &create(key, List{});
    auto* list = std::get_if<List>(&e->value);
    if (!list) return Status::WrongType;
    long long delta = 0;
    for (const auto& v : values) {
        if (front)
            list->push_front(v);
        else
            list->push_back(v);
        delta += static_cast<long long>(v.size() + kListItemOverhead);
    }
    adjust_mem(*e, delta);
    new_len = list->size();
    return Status::Ok;
}

std::optional<std::string> Store::pop(const std::string& key, bool front, Status& st) {
    st = Status::Ok;
    Entry* e = find(key);
    if (!e) return std::nullopt;
    auto* list = std::get_if<List>(&e->value);
    if (!list) {
        st = Status::WrongType;
        return std::nullopt;
    }
    std::string v;
    if (front) {
        v = std::move(list->front());
        list->pop_front();
    } else {
        v = std::move(list->back());
        list->pop_back();
    }
    adjust_mem(*e, -static_cast<long long>(v.size() + kListItemOverhead));
    if (list->empty()) remove(map_.find(key));  // like Redis, empty lists vanish
    return v;
}

Status Store::range(const std::string& key, long long start, long long stop, std::vector<std::string>& out) {
    out.clear();
    Entry* e = find(key);
    if (!e) return Status::Ok;
    const auto* list = std::get_if<List>(&e->value);
    if (!list) return Status::WrongType;
    const long long len = static_cast<long long>(list->size());
    if (start < 0) start += len;
    if (stop < 0) stop += len;
    if (start < 0) start = 0;
    if (stop >= len) stop = len - 1;
    if (start > stop || start >= len) return Status::Ok;
    out.reserve(static_cast<std::size_t>(stop - start + 1));
    for (long long i = start; i <= stop; ++i) out.push_back((*list)[static_cast<std::size_t>(i)]);
    return Status::Ok;
}

Status Store::llen(const std::string& key, std::size_t& len) {
    len = 0;
    Entry* e = find(key);
    if (!e) return Status::Ok;
    const auto* list = std::get_if<List>(&e->value);
    if (!list) return Status::WrongType;
    len = list->size();
    return Status::Ok;
}

// ---------------------------------------------------------------------------
// hashes
// ---------------------------------------------------------------------------

Status Store::hset(const std::string& key, const std::vector<std::pair<std::string, std::string>>& fields,
                   std::size_t& added) {
    added = 0;
    Entry* e = find(key);
    if (!e) e = &create(key, Hash{});
    auto* hash = std::get_if<Hash>(&e->value);
    if (!hash) return Status::WrongType;
    long long delta = 0;
    for (const auto& [f, v] : fields) {
        auto it = hash->find(f);
        if (it == hash->end()) {
            hash->emplace(f, v);
            ++added;
            delta += static_cast<long long>(f.size() + v.size() + kHashItemOverhead);
        } else {
            delta += static_cast<long long>(v.size()) - static_cast<long long>(it->second.size());
            it->second = v;
        }
    }
    adjust_mem(*e, delta);
    return Status::Ok;
}

std::optional<std::string> Store::hget(const std::string& key, const std::string& field, Status& st) {
    st = Status::Ok;
    Entry* e = find(key);
    if (!e) return std::nullopt;
    const auto* hash = std::get_if<Hash>(&e->value);
    if (!hash) {
        st = Status::WrongType;
        return std::nullopt;
    }
    auto it = hash->find(field);
    if (it == hash->end()) return std::nullopt;
    return it->second;
}

Status Store::hgetall(const std::string& key, std::vector<std::pair<std::string, std::string>>& out) {
    out.clear();
    Entry* e = find(key);
    if (!e) return Status::Ok;
    const auto* hash = std::get_if<Hash>(&e->value);
    if (!hash) return Status::WrongType;
    out.assign(hash->begin(), hash->end());
    return Status::Ok;
}

Status Store::hdel(const std::string& key, const std::vector<std::string>& fields, std::size_t& removed) {
    removed = 0;
    Entry* e = find(key);
    if (!e) return Status::Ok;
    auto* hash = std::get_if<Hash>(&e->value);
    if (!hash) return Status::WrongType;
    long long delta = 0;
    for (const auto& f : fields) {
        auto it = hash->find(f);
        if (it == hash->end()) continue;
        delta -= static_cast<long long>(it->first.size() + it->second.size() + kHashItemOverhead);
        hash->erase(it);
        ++removed;
    }
    adjust_mem(*e, delta);
    if (hash->empty()) remove(map_.find(key));
    return Status::Ok;
}

Status Store::hlen(const std::string& key, std::size_t& len) {
    len = 0;
    Entry* e = find(key);
    if (!e) return Status::Ok;
    const auto* hash = std::get_if<Hash>(&e->value);
    if (!hash) return Status::WrongType;
    len = hash->size();
    return Status::Ok;
}

// ---------------------------------------------------------------------------
// eviction & expiry
// ---------------------------------------------------------------------------

std::size_t Store::evict_if_needed() {
    if (policy_ != EvictionPolicy::AllKeysLru || maxmemory_ == 0) return 0;
    std::size_t evicted = 0;
    while (used_memory_ > maxmemory_ && !lru_.empty()) {
        const std::string victim = lru_.back();  // least recently used
        remove(map_.find(victim));
        ++stats_.evicted_keys;
        ++evicted;
        if (on_key_removed) on_key_removed(victim);
    }
    return evicted;
}

std::size_t Store::active_expire_cycle(std::size_t sample_size) {
    std::size_t total = 0;
    for (int round = 0; round < 16 && !volatile_keys_.empty(); ++round) {
        const std::size_t n = std::min(sample_size, volatile_keys_.size());
        std::size_t expired = 0;
        for (std::size_t i = 0; i < n && !volatile_keys_.empty(); ++i) {
            const std::size_t idx = static_cast<std::size_t>(rng_() % volatile_keys_.size());
            auto it = map_.find(volatile_keys_[idx]);
            if (it != map_.end() && is_expired(it->second)) {
                expire_now(it);
                ++expired;
            }
        }
        total += expired;
        // Stop when at most 25% of the sample was expired: few expired keys left.
        if (expired * 4 <= n) break;
    }
    return total;
}

void Store::for_each(const std::function<void(const std::string&, const Entry&)>& fn) const {
    for (const auto& [k, e] : map_) {
        if (is_expired(e)) continue;
        fn(k, e);
    }
}

}  // namespace kv
