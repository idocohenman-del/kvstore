// Unit and end-to-end tests for kvstore.
#include <climits>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "kv/engine.hpp"
#include "kv/glob.hpp"
#include "kv/persistence.hpp"
#include "kv/resp.hpp"
#include "kv/server.hpp"
#include "kv/store.hpp"
#include "mini_test.hpp"

using kv::resp::ParseStatus;
using kv::resp::Value;

namespace {

// A clock the tests can move forward by hand.
struct FakeClock {
    int64_t now = 1'700'000'000'000;
    kv::Clock fn() {
        return [this] { return now; };
    }
};

std::string make_temp_dir() {
    char tmpl[] = "/tmp/kvtest-XXXXXX";
    char* d = ::mkdtemp(tmpl);
    return d ? std::string(d) : std::string("/tmp");
}

// Run one command against an engine and return the raw RESP reply.
std::string run(kv::Engine& e, kv::Client& c, std::vector<std::string> argv) {
    c.out.clear();
    e.execute(c, argv);
    std::string r = c.out;
    c.out.clear();
    return r;
}

Value parse(const std::string& raw) {
    Value v;
    kv::resp::parse_reply(raw, v);
    return v;
}

}  // namespace

// ============================================================================
// RESP protocol
// ============================================================================

TEST(resp_parses_array_command) {
    std::vector<std::string> argv;
    const std::string in = "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";
    const auto r = kv::resp::parse_request(in, argv);
    CHECK(r.status == ParseStatus::Ok);
    CHECK_EQ(r.consumed, in.size());
    CHECK_EQ(argv.size(), 3u);
    CHECK_EQ(argv[0], std::string("SET"));
    CHECK_EQ(argv[2], std::string("value"));
}

TEST(resp_handles_bytes_arriving_one_at_a_time) {
    const std::string in = "*2\r\n$4\r\nECHO\r\n$11\r\nhello world\r\n";
    std::vector<std::string> argv;
    for (std::size_t n = 0; n < in.size(); ++n) {
        const auto r = kv::resp::parse_request(std::string_view(in).substr(0, n), argv);
        CHECK(r.status == ParseStatus::Incomplete);
    }
    const auto r = kv::resp::parse_request(in, argv);
    CHECK(r.status == ParseStatus::Ok);
    CHECK_EQ(argv[1], std::string("hello world"));
}

TEST(resp_parses_pipelined_commands_back_to_back) {
    std::string in;
    for (int i = 0; i < 100; ++i) in += kv::resp::encode_command({"INCR", "n"});
    std::size_t pos = 0;
    int count = 0;
    std::vector<std::string> argv;
    while (pos < in.size()) {
        const auto r = kv::resp::parse_request(std::string_view(in).substr(pos), argv);
        CHECK(r.status == ParseStatus::Ok);
        if (r.status != ParseStatus::Ok) break;
        pos += r.consumed;
        ++count;
    }
    CHECK_EQ(count, 100);
}

TEST(resp_is_binary_safe) {
    const std::string payload("a\r\nb\0c", 6);
    std::vector<std::string> argv;
    const std::string in = kv::resp::encode_command({"SET", "k", payload});
    const auto r = kv::resp::parse_request(in, argv);
    CHECK(r.status == ParseStatus::Ok);
    CHECK_EQ(argv[2].size(), 6u);
    CHECK(argv[2] == payload);
}

TEST(resp_parses_inline_commands) {
    std::vector<std::string> argv;
    const auto r = kv::resp::parse_request("SET greeting \"hello there\"\r\n", argv);
    CHECK(r.status == ParseStatus::Ok);
    CHECK_EQ(argv.size(), 3u);
    CHECK_EQ(argv[2], std::string("hello there"));
}

TEST(resp_rejects_malformed_input) {
    std::vector<std::string> argv;
    CHECK(kv::resp::parse_request("*1\r\n+OOPS\r\n", argv).status == ParseStatus::Error);
    CHECK(kv::resp::parse_request("*x\r\n", argv).status == ParseStatus::Error);
    CHECK(kv::resp::parse_request("*1\r\n$3\r\nabcde\r\n", argv).status == ParseStatus::Error);
    CHECK(kv::resp::parse_request("*1\r\n$-5\r\n", argv).status == ParseStatus::Error);
}

TEST(resp_reply_roundtrip_nested_array) {
    std::string out;
    kv::resp::array_header(out, 4);
    kv::resp::simple(out, "OK");
    kv::resp::integer(out, -42);
    kv::resp::null_bulk(out);
    kv::resp::array_header(out, 1);
    kv::resp::bulk(out, "inner");
    Value v;
    const auto r = kv::resp::parse_reply(out, v);
    CHECK(r.status == ParseStatus::Ok);
    CHECK_EQ(r.consumed, out.size());
    CHECK(v.type == Value::Type::Array);
    CHECK_EQ(v.elems.size(), 4u);
    CHECK_EQ(v.elems[1].integer, -42);
    CHECK(v.elems[2].type == Value::Type::Null);
    CHECK_EQ(v.elems[3].elems[0].str, std::string("inner"));
}

TEST(resp_parse_int_is_strict) {
    long long v = 0;
    CHECK(kv::resp::parse_int("123", v) && v == 123);
    CHECK(kv::resp::parse_int("-9223372036854775808", v) && v == LLONG_MIN);
    CHECK(!kv::resp::parse_int("9223372036854775808", v));
    CHECK(!kv::resp::parse_int("", v));
    CHECK(!kv::resp::parse_int("12a", v));
    CHECK(!kv::resp::parse_int(" 1", v));
}

// ============================================================================
// glob matching (KEYS)
// ============================================================================

TEST(glob_matches_like_redis) {
    using kv::glob_match;
    CHECK(glob_match("*", "anything"));
    CHECK(glob_match("user:*", "user:42"));
    CHECK(!glob_match("user:*", "order:42"));
    CHECK(glob_match("h?llo", "hello"));
    CHECK(glob_match("h[ae]llo", "hallo"));
    CHECK(!glob_match("h[ae]llo", "hillo"));
    CHECK(glob_match("h[^e]llo", "hallo"));
    CHECK(glob_match("key[0-9]", "key7"));
    CHECK(glob_match("a\\*b", "a*b"));
    CHECK(!glob_match("a\\*b", "axb"));
    CHECK(glob_match("*:*:end", "a:b:c:end"));
}

// ============================================================================
// Store: data structures
// ============================================================================

TEST(store_set_get_del) {
    kv::Store s;
    kv::Status st;
    CHECK(s.set("a", "1", {}));
    CHECK_EQ(*s.get("a", st), std::string("1"));
    CHECK(s.del("a"));
    CHECK(!s.get("a", st).has_value());
    CHECK(!s.del("a"));
    CHECK_EQ(s.used_memory(), 0u);
}

TEST(store_set_nx_and_xx) {
    kv::Store s;
    kv::Store::SetOptions nx;
    nx.nx = true;
    kv::Store::SetOptions xx;
    xx.xx = true;
    CHECK(!s.set("k", "v", xx));  // XX on missing key: no write
    CHECK(s.set("k", "v1", nx));
    CHECK(!s.set("k", "v2", nx));  // NX on existing key: no write
    CHECK(s.set("k", "v3", xx));
    kv::Status st;
    CHECK_EQ(*s.get("k", st), std::string("v3"));
}

TEST(store_incr_and_errors) {
    kv::Store s;
    long long r = 0;
    CHECK(s.incr_by("n", 5, r) == kv::Status::Ok && r == 5);
    CHECK(s.incr_by("n", -7, r) == kv::Status::Ok && r == -2);
    s.set("text", "abc", {});
    CHECK(s.incr_by("text", 1, r) == kv::Status::NotInteger);
    s.set("big", "9223372036854775807", {});
    CHECK(s.incr_by("big", 1, r) == kv::Status::Overflow);
    std::size_t len = 0;
    s.push("list", {"x"}, false, len);
    CHECK(s.incr_by("list", 1, r) == kv::Status::WrongType);
}

TEST(store_lists_push_pop_range) {
    kv::Store s;
    std::size_t len = 0;
    CHECK(s.push("l", {"b", "c"}, false, len) == kv::Status::Ok && len == 2);
    CHECK(s.push("l", {"a"}, true, len) == kv::Status::Ok && len == 3);
    std::vector<std::string> out;
    s.range("l", 0, -1, out);
    CHECK_EQ(out.size(), 3u);
    CHECK_EQ(out[0], std::string("a"));
    CHECK_EQ(out[2], std::string("c"));
    s.range("l", -2, 100, out);
    CHECK_EQ(out.size(), 2u);
    CHECK_EQ(out[0], std::string("b"));
    s.range("l", 5, 10, out);
    CHECK(out.empty());
    kv::Status st;
    CHECK_EQ(*s.pop("l", true, st), std::string("a"));
    CHECK_EQ(*s.pop("l", false, st), std::string("c"));
    CHECK_EQ(*s.pop("l", false, st), std::string("b"));
    CHECK(!s.exists("l"));  // empty list is deleted
    CHECK_EQ(s.used_memory(), 0u);
}

TEST(store_hashes) {
    kv::Store s;
    std::size_t added = 0;
    CHECK(s.hset("h", {{"name", "ido"}, {"lang", "c++"}}, added) == kv::Status::Ok && added == 2);
    CHECK(s.hset("h", {{"lang", "python"}, {"city", "tlv"}}, added) == kv::Status::Ok && added == 1);
    kv::Status st;
    CHECK_EQ(*s.hget("h", "lang", st), std::string("python"));
    std::size_t len = 0;
    s.hlen("h", len);
    CHECK_EQ(len, 3u);
    std::size_t removed = 0;
    s.hdel("h", {"name", "lang", "city", "nope"}, removed);
    CHECK_EQ(removed, 3u);
    CHECK(!s.exists("h"));
    CHECK_EQ(s.used_memory(), 0u);
}

TEST(store_wrong_type_is_reported) {
    kv::Store s;
    s.set("str", "x", {});
    std::size_t n = 0;
    CHECK(s.push("str", {"a"}, false, n) == kv::Status::WrongType);
    CHECK(s.hset("str", {{"f", "v"}}, n) == kv::Status::WrongType);
    kv::Status st;
    s.hget("str", "f", st);
    CHECK(st == kv::Status::WrongType);
}

TEST(store_memory_accounting_tracks_updates) {
    kv::Store s;
    s.set("k", std::string(1000, 'a'), {});
    const std::size_t m1 = s.used_memory();
    s.set("k", std::string(10, 'a'), {});
    CHECK_EQ(m1 - s.used_memory(), 990u);
    s.flush();
    CHECK_EQ(s.used_memory(), 0u);
}

// ============================================================================
// Expiry
// ============================================================================

TEST(expiry_lazy_on_access) {
    FakeClock clk;
    kv::Store s(clk.fn());
    kv::Store::SetOptions o;
    o.expire_at = clk.now + 1000;
    s.set("session", "abc", o);
    CHECK_EQ(s.pttl("session"), 1000);
    clk.now += 999;
    CHECK(s.exists("session"));
    clk.now += 1;
    CHECK(!s.exists("session"));  // deleted the moment it is touched
    CHECK_EQ(s.stats().expired_keys, 1u);
    CHECK_EQ(s.pttl("session"), -2);
}

TEST(expiry_active_cycle_removes_untouched_keys) {
    FakeClock clk;
    kv::Store s(clk.fn());
    for (int i = 0; i < 1000; ++i) {
        kv::Store::SetOptions o;
        o.expire_at = clk.now + (i < 900 ? 100 : 100000);  // 900 short-lived, 100 long-lived
        s.set("k" + std::to_string(i), "v", o);
    }
    clk.now += 200;
    // Nobody reads the keys; only the background sampler can find them.
    for (int i = 0; i < 200 && s.size() > 100; ++i) s.active_expire_cycle();
    CHECK_EQ(s.size(), 100u);
    CHECK_EQ(s.volatile_count(), 100u);
    CHECK_EQ(s.stats().expired_keys, 900u);
}

TEST(expiry_persist_and_overwrite) {
    FakeClock clk;
    kv::Store s(clk.fn());
    kv::Store::SetOptions o;
    o.expire_at = clk.now + 500;
    s.set("a", "1", o);
    CHECK(s.persist("a"));
    CHECK_EQ(s.pttl("a"), -1);
    s.expire_at("a", clk.now + 500);
    s.set("a", "2", {});  // plain SET clears the TTL, like Redis
    CHECK_EQ(s.pttl("a"), -1);
    CHECK_EQ(s.volatile_count(), 0u);
}

// ============================================================================
// Eviction
// ============================================================================

TEST(lru_eviction_keeps_recently_used_keys) {
    kv::Store s;
    s.set_maxmemory(20 * 1024, kv::EvictionPolicy::AllKeysLru);
    std::vector<std::string> removed;
    s.on_key_removed = [&](const std::string& k) { removed.push_back(k); };
    const std::string value(500, 'v');
    kv::Status st;
    for (int i = 0; i < 200; ++i) {
        s.set("key" + std::to_string(i), value, {});
        s.get("key0", st);  // keep key0 hot
        s.evict_if_needed();
    }
    CHECK(s.used_memory() <= 20 * 1024);
    CHECK(s.exists("key0"));       // recently used: survived
    CHECK(!s.exists("key1"));      // old and untouched: evicted
    CHECK(s.exists("key199"));     // newest: survived
    CHECK(s.stats().evicted_keys > 100);
    CHECK_EQ(removed.size(), static_cast<std::size_t>(s.stats().evicted_keys));
}

TEST(noeviction_policy_rejects_writes_with_oom) {
    kv::EngineConfig cfg;
    cfg.maxmemory = 4096;
    cfg.policy = kv::EvictionPolicy::NoEviction;
    kv::Engine e(cfg);
    kv::Client c;
    const std::string big(1000, 'x');
    std::string last;
    for (int i = 0; i < 20; ++i) last = run(e, c, {"SET", "k" + std::to_string(i), big});
    CHECK(last.rfind("-OOM", 0) == 0);
    CHECK(run(e, c, {"GET", "k0"}).find("xxxx") != std::string::npos);  // reads still work
    CHECK(run(e, c, {"DEL", "k0"}) == ":1\r\n");                         // and deletes
}

// ============================================================================
// Engine: commands
// ============================================================================

TEST(engine_basic_commands) {
    kv::Engine e(kv::EngineConfig{});
    kv::Client c;
    CHECK_EQ(run(e, c, {"PING"}), std::string("+PONG\r\n"));
    CHECK_EQ(run(e, c, {"set", "name", "ido"}), std::string("+OK\r\n"));  // case-insensitive
    CHECK_EQ(run(e, c, {"GET", "name"}), std::string("$3\r\nido\r\n"));
    CHECK_EQ(run(e, c, {"GET", "missing"}), std::string("$-1\r\n"));
    CHECK_EQ(run(e, c, {"MSET", "a", "1", "b", "2"}), std::string("+OK\r\n"));
    const Value mget = parse(run(e, c, {"MGET", "a", "nope", "b"}));
    CHECK_EQ(mget.elems.size(), 3u);
    CHECK(mget.elems[1].type == Value::Type::Null);
    CHECK_EQ(run(e, c, {"INCRBY", "a", "41"}), std::string(":42\r\n"));
    CHECK_EQ(run(e, c, {"EXISTS", "a", "b", "zzz"}), std::string(":2\r\n"));
    CHECK_EQ(run(e, c, {"TYPE", "a"}), std::string("+string\r\n"));
    CHECK_EQ(run(e, c, {"DBSIZE"}), std::string(":3\r\n"));
    const Value keys = parse(run(e, c, {"KEYS", "*a*"}));
    CHECK_EQ(keys.elems.size(), 2u);  // "a" and "name"
}

TEST(engine_reports_errors_like_redis) {
    kv::Engine e(kv::EngineConfig{});
    kv::Client c;
    CHECK(run(e, c, {"NOSUCH", "x"}).rfind("-ERR unknown command 'NOSUCH'", 0) == 0);
    CHECK_EQ(run(e, c, {"GET"}), std::string("-ERR wrong number of arguments for 'get' command\r\n"));
    run(e, c, {"RPUSH", "l", "x"});
    CHECK(run(e, c, {"GET", "l"}).rfind("-WRONGTYPE", 0) == 0);
    CHECK(run(e, c, {"SET", "k", "v", "EX", "abc"}).rfind("-ERR value is not an integer", 0) == 0);
    CHECK(run(e, c, {"SET", "k", "v", "NX", "XX"}).rfind("-ERR syntax error", 0) == 0);
    CHECK(run(e, c, {"SET", "k", "v", "EX", "0"}).rfind("-ERR invalid expire time", 0) == 0);
}

TEST(engine_set_with_ttl_options) {
    FakeClock clk;
    kv::Engine e(kv::EngineConfig{}, clk.fn());
    kv::Client c;
    CHECK_EQ(run(e, c, {"SET", "s", "v", "EX", "10"}), std::string("+OK\r\n"));
    CHECK_EQ(run(e, c, {"TTL", "s"}), std::string(":10\r\n"));
    CHECK_EQ(run(e, c, {"PTTL", "s"}), std::string(":10000\r\n"));
    CHECK_EQ(run(e, c, {"SET", "s", "v2", "KEEPTTL"}), std::string("+OK\r\n"));
    CHECK_EQ(run(e, c, {"PTTL", "s"}), std::string(":10000\r\n"));
    CHECK_EQ(run(e, c, {"SET", "s", "v3", "NX"}), std::string("$-1\r\n"));
    clk.now += 10'000;
    CHECK_EQ(run(e, c, {"GET", "s"}), std::string("$-1\r\n"));
    CHECK_EQ(run(e, c, {"TTL", "s"}), std::string(":-2\r\n"));
}

TEST(engine_info_has_sections) {
    kv::Engine e(kv::EngineConfig{});
    kv::Client c;
    run(e, c, {"SET", "a", "1"});
    run(e, c, {"GET", "a"});
    run(e, c, {"GET", "b"});
    const Value v = parse(run(e, c, {"INFO"}));
    CHECK(v.str.find("# Memory") != std::string::npos);
    CHECK(v.str.find("keyspace_hits:1") != std::string::npos);
    CHECK(v.str.find("keyspace_misses:1") != std::string::npos);
    CHECK(v.str.find("db0:keys=1,expires=0") != std::string::npos);
    const Value mem = parse(run(e, c, {"INFO", "memory"}));
    CHECK(mem.str.find("# Stats") == std::string::npos);
}

TEST(engine_pubsub_delivers_messages) {
    kv::Engine e(kv::EngineConfig{});
    kv::Client sub1, sub2, pub;
    int woken = 0;
    e.on_output = [&](kv::Client&) { ++woken; };
    run(e, sub1, {"SUBSCRIBE", "news", "sport"});
    run(e, sub2, {"SUBSCRIBE", "news"});
    CHECK_EQ(run(e, pub, {"PUBLISH", "news", "hello"}), std::string(":2\r\n"));
    CHECK_EQ(woken, 2);
    const Value m = parse(sub1.out);
    CHECK_EQ(m.elems.size(), 3u);
    CHECK_EQ(m.elems[0].str, std::string("message"));
    CHECK_EQ(m.elems[2].str, std::string("hello"));
    // subscribed clients can't run normal commands
    CHECK(run(e, sub1, {"GET", "x"}).rfind("-ERR Can't execute 'get'", 0) == 0);
    e.client_disconnected(sub2);
    CHECK_EQ(run(e, pub, {"PUBLISH", "news", "again"}), std::string(":1\r\n"));
}

// ============================================================================
// Persistence
// ============================================================================

TEST(aof_replay_restores_everything) {
    const std::string dir = make_temp_dir();
    FakeClock clk;
    kv::EngineConfig cfg;
    cfg.aof_enabled = true;
    cfg.aof_path = dir + "/appendonly.aof";
    cfg.snapshot_path = dir + "/dump.kvs";
    {
        kv::Engine e(cfg, clk.fn());
        std::string log;
        CHECK(e.start(log));
        kv::Client c;
        run(e, c, {"SET", "user", "ido"});
        run(e, c, {"SET", "temp", "x", "EX", "5"});       // logged as SET + PEXPIREAT
        run(e, c, {"SET", "longlived", "y", "EX", "3600"});
        run(e, c, {"INCR", "visits"});
        run(e, c, {"INCR", "visits"});
        run(e, c, {"RPUSH", "queue", "a", "b", "c"});
        run(e, c, {"LPOP", "queue"});
        run(e, c, {"HSET", "profile", "lang", "c++", "role", "engineer"});
        run(e, c, {"SET", "gone", "1"});
        run(e, c, {"DEL", "gone"});
        e.shutdown();
    }
    clk.now += 10'000;  // "temp" has expired by the time we restart
    kv::Engine e2(cfg, clk.fn());
    std::string log;
    CHECK(e2.start(log));
    kv::Client c;
    CHECK_EQ(run(e2, c, {"GET", "user"}), std::string("$3\r\nido\r\n"));
    CHECK_EQ(run(e2, c, {"GET", "visits"}), std::string("$1\r\n2\r\n"));
    CHECK_EQ(run(e2, c, {"GET", "temp"}), std::string("$-1\r\n"));
    CHECK_EQ(run(e2, c, {"EXISTS", "gone"}), std::string(":0\r\n"));
    CHECK_EQ(run(e2, c, {"LLEN", "queue"}), std::string(":2\r\n"));
    CHECK_EQ(run(e2, c, {"HGET", "profile", "role"}), std::string("$8\r\nengineer\r\n"));
    const Value ttl = parse(run(e2, c, {"TTL", "longlived"}));
    CHECK_EQ(ttl.integer, 3590);  // absolute expiry survived the restart exactly
}

TEST(aof_survives_truncated_last_command) {
    const std::string dir = make_temp_dir();
    const std::string path = dir + "/appendonly.aof";
    {
        std::ofstream f(path, std::ios::binary);
        f << kv::resp::encode_command({"SET", "a", "1"});
        f << kv::resp::encode_command({"SET", "b", "2"});
        f << "*3\r\n$3\r\nSET\r\n$1\r\nc\r\n$5\r\nhal";  // crash mid-write
    }
    kv::EngineConfig cfg;
    cfg.aof_enabled = true;
    cfg.aof_path = path;
    cfg.snapshot_path = dir + "/dump.kvs";
    kv::Engine e(cfg);
    std::string log;
    CHECK(e.start(log));
    CHECK(log.find("truncated") != std::string::npos);
    CHECK_EQ(e.store().size(), 2u);
}

TEST(aof_logs_expired_and_evicted_keys_as_del) {
    const std::string dir = make_temp_dir();
    FakeClock clk;
    kv::EngineConfig cfg;
    cfg.aof_enabled = true;
    cfg.aof_path = dir + "/appendonly.aof";
    cfg.snapshot_path = dir + "/dump.kvs";
    kv::Engine e(cfg, clk.fn());
    std::string log;
    CHECK(e.start(log));
    kv::Client c;
    run(e, c, {"SET", "k", "v", "PX", "50"});
    clk.now += 100;
    run(e, c, {"GET", "k"});  // lazy expiry
    e.shutdown();
    std::ifstream f(cfg.aof_path, std::ios::binary);
    const std::string content((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
    CHECK(content.find("$3\r\nDEL\r\n$1\r\nk\r\n") != std::string::npos);
}

TEST(snapshot_save_and_load) {
    const std::string dir = make_temp_dir();
    kv::EngineConfig cfg;
    cfg.snapshot_path = dir + "/dump.kvs";
    {
        kv::Engine e(cfg);
        kv::Client c;
        for (int i = 0; i < 2000; ++i) run(e, c, {"RPUSH", "big", std::to_string(i)});  // > one RPUSH batch
        run(e, c, {"HSET", "h", "f", "v"});
        run(e, c, {"SET", "s", "hello", "EX", "1000"});
        CHECK_EQ(run(e, c, {"SAVE"}), std::string("+OK\r\n"));
    }
    kv::Engine e2(cfg);
    std::string log;
    CHECK(e2.start(log));
    kv::Client c;
    CHECK_EQ(run(e2, c, {"LLEN", "big"}), std::string(":2000\r\n"));
    const Value last = parse(run(e2, c, {"LRANGE", "big", "-1", "-1"}));
    CHECK_EQ(last.elems[0].str, std::string("1999"));
    CHECK_EQ(run(e2, c, {"HGET", "h", "f"}), std::string("$1\r\nv\r\n"));
    CHECK(parse(run(e2, c, {"TTL", "s"})).integer > 990);
}

TEST(bgsave_forks_and_writes_snapshot) {
    const std::string dir = make_temp_dir();
    kv::EngineConfig cfg;
    cfg.snapshot_path = dir + "/dump.kvs";
    kv::Engine e(cfg);
    kv::Client c;
    for (int i = 0; i < 5000; ++i) run(e, c, {"SET", "key:" + std::to_string(i), "value"});
    CHECK_EQ(run(e, c, {"BGSAVE"}), std::string("+Background saving started\r\n"));
    run(e, c, {"SET", "after", "fork"});  // parent keeps working; child has the old image
    for (int i = 0; i < 200 && e.bgsave_in_progress(); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        e.cron();
    }
    CHECK(!e.bgsave_in_progress());
    kv::Engine e2(cfg);
    std::string log;
    CHECK(e2.start(log));
    CHECK_EQ(e2.store().size(), 5000u);  // point-in-time: "after" is not in it
}

TEST(rewrite_aof_compacts_the_log) {
    const std::string dir = make_temp_dir();
    kv::EngineConfig cfg;
    cfg.aof_enabled = true;
    cfg.aof_path = dir + "/appendonly.aof";
    cfg.snapshot_path = dir + "/dump.kvs";
    kv::Engine e(cfg);
    std::string log;
    CHECK(e.start(log));
    kv::Client c;
    for (int i = 0; i < 1000; ++i) run(e, c, {"INCR", "counter"});
    e.before_sleep();
    struct stat before {};
    ::stat(cfg.aof_path.c_str(), &before);
    CHECK_EQ(run(e, c, {"REWRITEAOF"}), std::string("+OK\r\n"));
    struct stat after {};
    ::stat(cfg.aof_path.c_str(), &after);
    CHECK(after.st_size < before.st_size / 100);
    run(e, c, {"INCR", "counter"});
    e.shutdown();
    kv::Engine e2(cfg);
    CHECK(e2.start(log));
    kv::Client c2;
    CHECK_EQ(run(e2, c2, {"GET", "counter"}), std::string("$4\r\n1001\r\n"));
}

// ============================================================================
// End-to-end over TCP
// ============================================================================

namespace {

struct TestServer {
    kv::Engine engine{kv::EngineConfig{}};
    std::unique_ptr<kv::Server> server;
    std::thread thread;
    TestServer() {
        kv::ServerConfig cfg;
        cfg.port = 0;  // any free port
        server = std::make_unique<kv::Server>(engine, cfg);
        std::string err;
        if (!server->listen(err)) std::printf("listen failed: %s\n", err.c_str());
        thread = std::thread([this] { server->run(); });
    }
    ~TestServer() {
        server->stop();
        thread.join();
    }
    int port() const { return server->port(); }
};

struct Conn {
    int fd = -1;
    std::string buf;
    explicit Conn(int port) {
        fd = ::socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in a{};
        a.sin_family = AF_INET;
        a.sin_port = htons(static_cast<uint16_t>(port));
        ::inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
        if (::connect(fd, reinterpret_cast<sockaddr*>(&a), sizeof a) != 0) {
            ::close(fd);
            fd = -1;
        }
    }
    ~Conn() {
        if (fd >= 0) ::close(fd);
    }
    void send_raw(const std::string& s) {
        std::size_t off = 0;
        while (off < s.size()) {
            const ssize_t n = ::send(fd, s.data() + off, s.size() - off, MSG_NOSIGNAL);
            if (n <= 0) return;
            off += static_cast<std::size_t>(n);
        }
    }
    Value read_reply() {
        char chunk[65536];
        for (;;) {
            Value v;
            const auto r = kv::resp::parse_reply(buf, v);
            if (r.status == ParseStatus::Ok) {
                buf.erase(0, r.consumed);
                return v;
            }
            const ssize_t n = ::recv(fd, chunk, sizeof chunk, 0);
            if (n <= 0) return Value{};
            buf.append(chunk, static_cast<std::size_t>(n));
        }
    }
    Value cmd(const std::vector<std::string>& argv) {
        send_raw(kv::resp::encode_command(argv));
        return read_reply();
    }
};

}  // namespace

TEST(e2e_tcp_round_trip) {
    TestServer srv;
    Conn c(srv.port());
    CHECK(c.fd >= 0);
    CHECK_EQ(c.cmd({"PING"}).str, std::string("PONG"));
    CHECK_EQ(c.cmd({"SET", "hello", "world"}).str, std::string("OK"));
    CHECK_EQ(c.cmd({"GET", "hello"}).str, std::string("world"));
    c.send_raw("ECHO inline-works\r\n");  // telnet-style inline command
    CHECK_EQ(c.read_reply().str, std::string("inline-works"));
}

TEST(e2e_pipelining_10000_commands_in_one_write) {
    TestServer srv;
    Conn c(srv.port());
    std::string batch;
    for (int i = 0; i < 10000; ++i) batch += kv::resp::encode_command({"INCR", "pipelined"});
    c.send_raw(batch);
    Value last;
    for (int i = 0; i < 10000; ++i) last = c.read_reply();
    CHECK_EQ(last.integer, 10000);
}

TEST(e2e_concurrent_clients_increment_atomically) {
    TestServer srv;
    constexpr int kClients = 20, kIncr = 250;
    std::vector<std::thread> threads;
    for (int t = 0; t < kClients; ++t) {
        threads.emplace_back([&] {
            Conn c(srv.port());
            for (int i = 0; i < kIncr; ++i) c.cmd({"INCR", "shared"});
        });
    }
    for (auto& th : threads) th.join();
    Conn c(srv.port());
    CHECK_EQ(c.cmd({"GET", "shared"}).str, std::to_string(kClients * kIncr));
}

TEST(e2e_large_value_streams_through_partial_writes) {
    TestServer srv;
    Conn c(srv.port());
    const std::string big(8 * 1024 * 1024, 'z');  // 8 MiB: far larger than a socket buffer
    CHECK_EQ(c.cmd({"SET", "blob", big}).str, std::string("OK"));
    const Value v = c.cmd({"GET", "blob"});
    CHECK_EQ(v.str.size(), big.size());
    CHECK(v.str == big);
}

TEST(e2e_pubsub_over_tcp) {
    TestServer srv;
    Conn sub(srv.port());
    Conn pub(srv.port());
    const Value ack = sub.cmd({"SUBSCRIBE", "chat"});
    CHECK_EQ(ack.elems[0].str, std::string("subscribe"));
    CHECK_EQ(pub.cmd({"PUBLISH", "chat", "hi there"}).integer, 1);
    const Value msg = sub.read_reply();
    CHECK_EQ(msg.elems[0].str, std::string("message"));
    CHECK_EQ(msg.elems[1].str, std::string("chat"));
    CHECK_EQ(msg.elems[2].str, std::string("hi there"));
}

TEST(e2e_protocol_error_closes_connection) {
    TestServer srv;
    Conn c(srv.port());
    c.send_raw("*1\r\n+bad\r\n");
    const Value v = c.read_reply();
    CHECK(v.type == Value::Type::Error);
    char b;
    CHECK(::recv(c.fd, &b, 1, 0) == 0);  // server hung up
    Conn ok(srv.port());
    CHECK_EQ(ok.cmd({"PING"}).str, std::string("PONG"));  // server still healthy
}

int main() { return mini_test::run_all(); }
