#include "kv/engine.hpp"

#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <climits>
#include <cstdio>

#include "kv/glob.hpp"
#include "kv/resp.hpp"

namespace kv {

namespace {

constexpr const char* kVersion = "1.0.0";
constexpr const char* kWrongType = "WRONGTYPE Operation against a key holding the wrong kind of value";
constexpr const char* kNotInteger = "ERR value is not an integer or out of range";
constexpr const char* kSyntax = "ERR syntax error";

std::string upper(std::string s) {
    for (auto& ch : s) ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
    return s;
}

std::string lower(std::string s) {
    for (auto& ch : s) ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
    return s;
}

std::string human_bytes(std::size_t n) {
    char buf[32];
    if (n >= 1024ULL * 1024 * 1024)
        std::snprintf(buf, sizeof buf, "%.2fG", static_cast<double>(n) / (1024.0 * 1024 * 1024));
    else if (n >= 1024ULL * 1024)
        std::snprintf(buf, sizeof buf, "%.2fM", static_cast<double>(n) / (1024.0 * 1024));
    else if (n >= 1024)
        std::snprintf(buf, sizeof buf, "%.2fK", static_cast<double>(n) / 1024.0);
    else
        std::snprintf(buf, sizeof buf, "%zuB", n);
    return buf;
}

// Write a status-dependent error, returns true if an error was written.
bool reply_status_error(std::string& out, Status st) {
    switch (st) {
        case Status::Ok:
            return false;
        case Status::WrongType:
            resp::error(out, kWrongType);
            return true;
        case Status::NotInteger:
            resp::error(out, kNotInteger);
            return true;
        case Status::Overflow:
            resp::error(out, "ERR increment or decrement would overflow");
            return true;
    }
    return false;
}

const char* policy_name(EvictionPolicy p) { return p == EvictionPolicy::AllKeysLru ? "allkeys-lru" : "noeviction"; }
const char* fsync_name(FsyncPolicy p) {
    switch (p) {
        case FsyncPolicy::Always:
            return "always";
        case FsyncPolicy::EverySec:
            return "everysec";
        case FsyncPolicy::No:
            return "no";
    }
    return "?";
}

}  // namespace

// ---------------------------------------------------------------------------
// lifecycle
// ---------------------------------------------------------------------------

Engine::Engine(EngineConfig cfg, Clock clock) : cfg_(std::move(cfg)), clock_(clock), store_(clock) {
    store_.set_maxmemory(cfg_.maxmemory, cfg_.policy);
    // Keys that vanish on their own (expiry, eviction) are logged as DEL so the
    // AOF never resurrects them on restart.
    store_.on_key_removed = [this](const std::string& key) { propagate({"DEL", key}); };
    start_ms_ = clock_();
    stats_.last_save_s = start_ms_ / 1000;
    register_commands();
}

Engine::~Engine() { shutdown(); }

bool Engine::load_file(const std::string& path, std::string& log) {
    Client loader;  // replies go here and are discarded
    loading_ = true;
    const LoadResult r = load_command_file(path, [&](std::vector<std::string>& argv) {
        execute(loader, argv);
        loader.out.clear();
    });
    loading_ = false;
    if (r.missing) return true;
    if (!r.ok) {
        log += "error loading " + path + ": " + r.error + "\n";
        return false;
    }
    log += "loaded " + std::to_string(r.commands) + " commands from " + path + " (" +
           std::to_string(store_.size()) + " keys)";
    if (r.truncated) log += " - ignored a truncated last command";
    log += "\n";
    stats_.commands = 0;  // replay does not count as client traffic
    return true;
}

bool Engine::start(std::string& log) {
    const std::string source = cfg_.aof_enabled ? cfg_.aof_path : cfg_.snapshot_path;
    bool aof_existed = false;
    if (cfg_.aof_enabled) {
        aof_existed = ::access(cfg_.aof_path.c_str(), F_OK) == 0;
        if (aof_existed) {
            if (!load_file(cfg_.aof_path, log)) return false;
        } else if (!load_file(cfg_.snapshot_path, log)) {
            return false;
        }
    } else if (!load_file(source, log)) {
        return false;
    }
    stats_.dirty = 0;
    if (cfg_.aof_enabled) {
        // Turning the AOF on for a database that only had a snapshot: seed the
        // log with the current data so it is complete on its own.
        if (!aof_existed && store_.size() > 0) {
            std::string err;
            if (!write_snapshot(store_, cfg_.aof_path, err)) {
                log += "cannot create AOF: " + err + "\n";
                return false;
            }
        }
        std::string err;
        if (!aof_.open(cfg_.aof_path, cfg_.fsync, err)) {
            log += err + "\n";
            return false;
        }
        log += std::string("append-only file enabled (") + cfg_.aof_path + ", fsync " + fsync_name(cfg_.fsync) +
               ")\n";
    }
    return true;
}

void Engine::shutdown() {
    before_sleep();
    aof_.close();
    if (bgsave_pid_ > 0) {
        int status = 0;
        ::waitpid(bgsave_pid_, &status, 0);
        bgsave_pid_ = -1;
    }
}

void Engine::client_connected(Client&) {
    ++stats_.connections;
    ++stats_.connected;
}

void Engine::client_disconnected(Client& c) {
    for (auto it = c.channels.begin(); it != c.channels.end();) {
        auto ch = channels_.find(*it);
        if (ch != channels_.end()) {
            ch->second.erase(&c);
            if (ch->second.empty()) channels_.erase(ch);
        }
        it = c.channels.erase(it);
    }
    if (stats_.connected > 0) --stats_.connected;
}

void Engine::cron() {
    store_.active_expire_cycle();
    if (bgsave_pid_ > 0) {
        int status = 0;
        const pid_t r = ::waitpid(bgsave_pid_, &status, WNOHANG);
        if (r == bgsave_pid_) {
            stats_.last_bgsave_ok = WIFEXITED(status) && WEXITSTATUS(status) == 0;
            if (stats_.last_bgsave_ok) {
                stats_.last_save_s = clock_() / 1000;
                stats_.dirty -= std::min(stats_.dirty, dirty_at_bgsave_);
            }
            bgsave_pid_ = -1;
        }
    }
}

void Engine::before_sleep() { aof_.flush(clock_()); }

void Engine::propagate(const Args& argv) {
    if (loading_) return;
    ++stats_.dirty;
    if (aof_.enabled()) aof_.append(argv);
}

// ---------------------------------------------------------------------------
// dispatch
// ---------------------------------------------------------------------------

void Engine::register_commands() {
    auto add = [this](const char* name, Handler fn, int arity, unsigned flags) {
        commands_[name] = Command{fn, arity, flags};
    };
    add("PING", &Engine::cmd_ping, -1, kPubSubOk);
    add("ECHO", &Engine::cmd_echo, 2, 0);
    add("QUIT", &Engine::cmd_quit, -1, kPubSubOk);
    add("SELECT", &Engine::cmd_select, 2, 0);
    add("COMMAND", &Engine::cmd_command, -1, 0);
    add("CONFIG", &Engine::cmd_config, -2, 0);
    add("CLIENT", &Engine::cmd_client, -2, 0);
    add("INFO", &Engine::cmd_info, -1, 0);
    add("DBSIZE", &Engine::cmd_dbsize, 1, 0);
    add("FLUSHALL", &Engine::cmd_flushall, -1, kWrite);
    add("FLUSHDB", &Engine::cmd_flushall, -1, kWrite);
    add("SAVE", &Engine::cmd_save, 1, 0);
    add("BGSAVE", &Engine::cmd_bgsave, -1, 0);
    add("LASTSAVE", &Engine::cmd_lastsave, 1, 0);
    add("REWRITEAOF", &Engine::cmd_rewriteaof, 1, 0);

    add("DEL", &Engine::cmd_del, -2, kWrite);
    add("EXISTS", &Engine::cmd_exists, -2, 0);
    add("TYPE", &Engine::cmd_type, 2, 0);
    add("KEYS", &Engine::cmd_keys, 2, 0);
    add("EXPIRE", &Engine::cmd_expire, 3, kWrite);
    add("PEXPIRE", &Engine::cmd_expire, 3, kWrite);
    add("EXPIREAT", &Engine::cmd_expire, 3, kWrite);
    add("PEXPIREAT", &Engine::cmd_expire, 3, kWrite);
    add("TTL", &Engine::cmd_ttl, 2, 0);
    add("PTTL", &Engine::cmd_ttl, 2, 0);
    add("PERSIST", &Engine::cmd_persist, 2, kWrite);

    add("SET", &Engine::cmd_set, -3, kWrite | kDenyOom);
    add("GET", &Engine::cmd_get, 2, 0);
    add("MSET", &Engine::cmd_mset, -3, kWrite | kDenyOom);
    add("MGET", &Engine::cmd_mget, -2, 0);
    add("INCR", &Engine::cmd_incr, 2, kWrite | kDenyOom);
    add("DECR", &Engine::cmd_incr, 2, kWrite | kDenyOom);
    add("INCRBY", &Engine::cmd_incr, 3, kWrite | kDenyOom);
    add("DECRBY", &Engine::cmd_incr, 3, kWrite | kDenyOom);

    add("LPUSH", &Engine::cmd_push, -3, kWrite | kDenyOom);
    add("RPUSH", &Engine::cmd_push, -3, kWrite | kDenyOom);
    add("LPOP", &Engine::cmd_pop, 2, kWrite);
    add("RPOP", &Engine::cmd_pop, 2, kWrite);
    add("LRANGE", &Engine::cmd_lrange, 4, 0);
    add("LLEN", &Engine::cmd_llen, 2, 0);

    add("HSET", &Engine::cmd_hset, -4, kWrite | kDenyOom);
    add("HGET", &Engine::cmd_hget, 3, 0);
    add("HGETALL", &Engine::cmd_hgetall, 2, 0);
    add("HDEL", &Engine::cmd_hdel, -3, kWrite);
    add("HLEN", &Engine::cmd_hlen, 2, 0);

    add("SUBSCRIBE", &Engine::cmd_subscribe, -2, kPubSubOk);
    add("UNSUBSCRIBE", &Engine::cmd_unsubscribe, -1, kPubSubOk);
    add("PUBLISH", &Engine::cmd_publish, 3, 0);
}

void Engine::execute(Client& c, std::vector<std::string>& argv) {
    if (argv.empty()) return;
    argv[0] = upper(argv[0]);
    auto it = commands_.find(argv[0]);
    if (it == commands_.end()) {
        std::string msg = "ERR unknown command '" + argv[0] + "', with args beginning with: ";
        for (std::size_t i = 1; i < argv.size() && i < 4; ++i) msg += "'" + argv[i] + "' ";
        resp::error(c.out, msg);
        return;
    }
    const Command& cmd = it->second;
    const int argc = static_cast<int>(argv.size());
    if ((cmd.arity > 0 && argc != cmd.arity) || (cmd.arity < 0 && argc < -cmd.arity)) {
        resp::error(c.out, "ERR wrong number of arguments for '" + lower(argv[0]) + "' command");
        return;
    }
    if (!c.channels.empty() && !(cmd.flags & kPubSubOk)) {
        resp::error(c.out, "ERR Can't execute '" + lower(argv[0]) +
                               "': only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT are allowed in this context");
        return;
    }
    if ((cmd.flags & kDenyOom) && store_.maxmemory() > 0 && !loading_) {
        store_.evict_if_needed();  // allkeys-lru makes room first
        if (store_.over_limit()) {
            resp::error(c.out, "OOM command not allowed when used memory > 'maxmemory'.");
            return;
        }
    }
    ++stats_.commands;
    (this->*cmd.fn)(c, argv);
    if (cmd.flags & kWrite) store_.evict_if_needed();
}

// ---------------------------------------------------------------------------
// connection & server commands
// ---------------------------------------------------------------------------

void Engine::cmd_ping(Client& c, Args& a) {
    if (a.size() > 2) {
        resp::error(c.out, "ERR wrong number of arguments for 'ping' command");
        return;
    }
    if (!c.channels.empty()) {  // in subscribe mode PING answers with a push-style array
        resp::array_header(c.out, 2);
        resp::bulk(c.out, "pong");
        resp::bulk(c.out, a.size() == 2 ? a[1] : "");
        return;
    }
    if (a.size() == 2)
        resp::bulk(c.out, a[1]);
    else
        resp::simple(c.out, "PONG");
}

void Engine::cmd_echo(Client& c, Args& a) { resp::bulk(c.out, a[1]); }

void Engine::cmd_quit(Client& c, Args&) {
    resp::simple(c.out, "OK");
    c.close_after_write = true;
}

void Engine::cmd_select(Client& c, Args& a) {
    if (a[1] == "0")
        resp::simple(c.out, "OK");
    else
        resp::error(c.out, "ERR DB index is out of range");
}

void Engine::cmd_command(Client& c, Args& a) {
    // redis-cli asks for command docs on start-up; an empty answer is valid.
    if (a.size() >= 2 && upper(a[1]) == "COUNT") {
        resp::integer(c.out, static_cast<long long>(commands_.size()));
        return;
    }
    resp::array_header(c.out, 0);
}

void Engine::cmd_config(Client& c, Args& a) {
    const std::string sub = upper(a[1]);
    if (sub == "GET" && a.size() == 3) {
        const std::vector<std::pair<std::string, std::string>> params = {
            {"maxmemory", std::to_string(store_.maxmemory())},
            {"maxmemory-policy", policy_name(store_.policy())},
            {"appendonly", cfg_.aof_enabled ? "yes" : "no"},
            {"appendfsync", fsync_name(cfg_.fsync)},
            {"save", ""},
            {"port", std::to_string(cfg_.port)},
            {"databases", "1"},
        };
        std::vector<std::pair<std::string, std::string>> hits;
        for (const auto& p : params)
            if (glob_match(lower(a[2]), p.first)) hits.push_back(p);
        resp::array_header(c.out, hits.size() * 2);
        for (const auto& [k, v] : hits) {
            resp::bulk(c.out, k);
            resp::bulk(c.out, v);
        }
        return;
    }
    if (sub == "SET" && a.size() == 4) {
        const std::string param = lower(a[2]);
        if (param == "maxmemory") {
            long long bytes = 0;
            if (!resp::parse_int(a[3], bytes) || bytes < 0) {
                resp::error(c.out, "ERR invalid maxmemory value");
                return;
            }
            store_.set_maxmemory(static_cast<std::size_t>(bytes), store_.policy());
            store_.evict_if_needed();
            resp::simple(c.out, "OK");
            return;
        }
        if (param == "maxmemory-policy") {
            const std::string v = lower(a[3]);
            if (v != "noeviction" && v != "allkeys-lru") {
                resp::error(c.out, "ERR supported policies: noeviction, allkeys-lru");
                return;
            }
            store_.set_maxmemory(store_.maxmemory(),
                                 v == "allkeys-lru" ? EvictionPolicy::AllKeysLru : EvictionPolicy::NoEviction);
            resp::simple(c.out, "OK");
            return;
        }
        resp::error(c.out, "ERR Unsupported CONFIG parameter: " + a[2]);
        return;
    }
    resp::error(c.out, "ERR unknown subcommand or wrong number of arguments for 'config'");
}

void Engine::cmd_client(Client& c, Args& a) {
    const std::string sub = upper(a[1]);
    if (sub == "SETNAME" && a.size() == 3) {
        c.name = a[2];
        resp::simple(c.out, "OK");
    } else if (sub == "GETNAME" && a.size() == 2) {
        if (c.name.empty())
            resp::null_bulk(c.out);
        else
            resp::bulk(c.out, c.name);
    } else if (sub == "ID" && a.size() == 2) {
        resp::integer(c.out, static_cast<long long>(c.id));
    } else {
        resp::error(c.out, "ERR unknown subcommand or wrong number of arguments for 'client'");
    }
}

std::string Engine::info_text(const std::string& section) {
    const std::string want = lower(section);
    const bool all = want.empty() || want == "all" || want == "everything" || want == "default";
    std::string s;
    auto block = [&](const char* name, const std::vector<std::pair<std::string, std::string>>& fields) {
        if (!all && want != name) return;
        if (!s.empty()) s += "\r\n";
        s += "# ";
        s += static_cast<char>(std::toupper(static_cast<unsigned char>(name[0])));
        s += name + 1;
        s += "\r\n";
        for (const auto& [k, v] : fields) s += k + ":" + v + "\r\n";
    };
    const int64_t now = clock_();
    block("server", {{"kvstore_version", kVersion},
                     {"redis_version", "7.0.0-compatible-subset"},
                     {"process_id", std::to_string(::getpid())},
                     {"tcp_port", std::to_string(cfg_.port)},
                     {"uptime_in_seconds", std::to_string((now - start_ms_) / 1000)},
                     {"event_loop", "epoll"}});
    block("clients", {{"connected_clients", std::to_string(stats_.connected)},
                      {"pubsub_channels", std::to_string(channels_.size())}});
    block("memory", {{"used_memory", std::to_string(store_.used_memory())},
                     {"used_memory_human", human_bytes(store_.used_memory())},
                     {"maxmemory", std::to_string(store_.maxmemory())},
                     {"maxmemory_human", human_bytes(store_.maxmemory())},
                     {"maxmemory_policy", policy_name(store_.policy())}});
    block("persistence", {{"loading", loading_ ? "1" : "0"},
                          {"aof_enabled", cfg_.aof_enabled ? "1" : "0"},
                          {"aof_fsync", fsync_name(cfg_.fsync)},
                          {"aof_bytes_written", std::to_string(aof_.bytes_written())},
                          {"changes_since_last_save", std::to_string(stats_.dirty)},
                          {"bgsave_in_progress", bgsave_pid_ > 0 ? "1" : "0"},
                          {"last_save_time", std::to_string(stats_.last_save_s)},
                          {"last_bgsave_status", stats_.last_bgsave_ok ? "ok" : "err"}});
    block("stats", {{"total_connections_received", std::to_string(stats_.connections)},
                    {"total_commands_processed", std::to_string(stats_.commands)},
                    {"keyspace_hits", std::to_string(stats_.hits)},
                    {"keyspace_misses", std::to_string(stats_.misses)},
                    {"expired_keys", std::to_string(store_.stats().expired_keys)},
                    {"evicted_keys", std::to_string(store_.stats().evicted_keys)},
                    {"pubsub_messages_published", std::to_string(stats_.published)}});
    std::vector<std::pair<std::string, std::string>> ks;
    if (store_.size() > 0)
        ks.push_back({"db0", "keys=" + std::to_string(store_.size()) +
                                 ",expires=" + std::to_string(store_.volatile_count())});
    block("keyspace", ks);
    return s;
}

void Engine::cmd_info(Client& c, Args& a) { resp::bulk(c.out, info_text(a.size() > 1 ? a[1] : "")); }

void Engine::cmd_dbsize(Client& c, Args&) { resp::integer(c.out, static_cast<long long>(store_.size())); }

void Engine::cmd_flushall(Client& c, Args&) {
    store_.flush();
    propagate({"FLUSHALL"});
    resp::simple(c.out, "OK");
}

void Engine::cmd_save(Client& c, Args&) {
    if (bgsave_pid_ > 0) {
        resp::error(c.out, "ERR Background save already in progress");
        return;
    }
    std::string err;
    if (!write_snapshot(store_, cfg_.snapshot_path, err)) {
        resp::error(c.out, "ERR " + err);
        return;
    }
    stats_.dirty = 0;
    stats_.last_save_s = clock_() / 1000;
    resp::simple(c.out, "OK");
}

void Engine::cmd_bgsave(Client& c, Args&) {
    if (bgsave_pid_ > 0) {
        resp::error(c.out, "ERR Background save already in progress");
        return;
    }
    // fork() gives the child a copy-on-write image of the whole keyspace at
    // this exact instant. The child writes it out; the parent keeps serving.
    const pid_t pid = ::fork();
    if (pid < 0) {
        resp::error(c.out, "ERR fork failed");
        return;
    }
    if (pid == 0) {
        std::string err;
        const bool ok = write_snapshot(store_, cfg_.snapshot_path, err);
        ::_exit(ok ? 0 : 1);
    }
    bgsave_pid_ = pid;
    dirty_at_bgsave_ = stats_.dirty;
    resp::simple(c.out, "Background saving started");
}

void Engine::cmd_lastsave(Client& c, Args&) { resp::integer(c.out, stats_.last_save_s); }

void Engine::cmd_rewriteaof(Client& c, Args&) {
    // Compact the AOF: replace the full write history with the smallest set of
    // commands that rebuilds the current data. Synchronous in this version.
    if (!cfg_.aof_enabled) {
        resp::error(c.out, "ERR append-only file is not enabled");
        return;
    }
    aof_.close();
    std::string err;
    const bool ok = write_snapshot(store_, cfg_.aof_path, err);
    std::string open_err;
    aof_.open(cfg_.aof_path, cfg_.fsync, open_err);
    if (!ok) {
        resp::error(c.out, "ERR " + err);
        return;
    }
    resp::simple(c.out, "OK");
}

// ---------------------------------------------------------------------------
// keys
// ---------------------------------------------------------------------------

void Engine::cmd_del(Client& c, Args& a) {
    long long n = 0;
    for (std::size_t i = 1; i < a.size(); ++i) n += store_.del(a[i]) ? 1 : 0;
    if (n > 0) propagate(a);
    resp::integer(c.out, n);
}

void Engine::cmd_exists(Client& c, Args& a) {
    long long n = 0;
    for (std::size_t i = 1; i < a.size(); ++i) n += store_.exists(a[i]) ? 1 : 0;
    resp::integer(c.out, n);
}

void Engine::cmd_type(Client& c, Args& a) {
    const auto t = store_.type(a[1]);
    if (!t) {
        resp::simple(c.out, "none");
        return;
    }
    static const char* names[] = {"string", "list", "hash"};
    resp::simple(c.out, names[static_cast<int>(*t)]);
}

void Engine::cmd_keys(Client& c, Args& a) {
    auto keys = store_.keys(a[1]);
    std::sort(keys.begin(), keys.end());
    resp::array_header(c.out, keys.size());
    for (const auto& k : keys) resp::bulk(c.out, k);
}

void Engine::cmd_expire(Client& c, Args& a) {
    long long v = 0;
    if (!resp::parse_int(a[2], v) || v > 100'000'000'000'000LL || v < -100'000'000'000'000LL) {
        resp::error(c.out, kNotInteger);
        return;
    }
    int64_t at = 0;
    const std::string& name = a[0];
    if (name == "EXPIRE")
        at = clock_() + v * 1000;
    else if (name == "PEXPIRE")
        at = clock_() + v;
    else if (name == "EXPIREAT")
        at = v * 1000;
    else
        at = v;  // PEXPIREAT
    const bool ok = store_.expire_at(a[1], at);
    // Always log the absolute form so replaying the AOF later is exact.
    if (ok) propagate({"PEXPIREAT", a[1], std::to_string(at)});
    resp::integer(c.out, ok ? 1 : 0);
}

void Engine::cmd_ttl(Client& c, Args& a) {
    const long long ms = store_.pttl(a[1]);
    if (ms < 0 || a[0] == "PTTL") {
        resp::integer(c.out, ms);
        return;
    }
    resp::integer(c.out, (ms + 500) / 1000);
}

void Engine::cmd_persist(Client& c, Args& a) {
    const bool ok = store_.persist(a[1]);
    if (ok) propagate(a);
    resp::integer(c.out, ok ? 1 : 0);
}

// ---------------------------------------------------------------------------
// strings
// ---------------------------------------------------------------------------

void Engine::cmd_set(Client& c, Args& a) {
    Store::SetOptions opt;
    for (std::size_t i = 3; i < a.size(); ++i) {
        const std::string o = upper(a[i]);
        if (o == "NX") {
            opt.nx = true;
        } else if (o == "XX") {
            opt.xx = true;
        } else if (o == "KEEPTTL") {
            opt.keep_ttl = true;
        } else if ((o == "EX" || o == "PX" || o == "EXAT" || o == "PXAT") && i + 1 < a.size()) {
            long long v = 0;
            if (!resp::parse_int(a[++i], v)) {
                resp::error(c.out, kNotInteger);
                return;
            }
            if (v <= 0 || v > 100'000'000'000'000LL) {
                resp::error(c.out, "ERR invalid expire time in 'set' command");
                return;
            }
            if (opt.expire_at >= 0) {
                resp::error(c.out, kSyntax);
                return;
            }
            if (o == "EX")
                opt.expire_at = clock_() + v * 1000;
            else if (o == "PX")
                opt.expire_at = clock_() + v;
            else if (o == "EXAT")
                opt.expire_at = v * 1000;
            else
                opt.expire_at = v;
        } else {
            resp::error(c.out, kSyntax);
            return;
        }
    }
    if ((opt.nx && opt.xx) || (opt.keep_ttl && opt.expire_at >= 0)) {
        resp::error(c.out, kSyntax);
        return;
    }
    if (!store_.set(a[1], a[2], opt)) {
        resp::null_bulk(c.out);  // NX/XX condition not met
        return;
    }
    if (opt.keep_ttl) {
        propagate({"SET", a[1], a[2], "KEEPTTL"});
    } else {
        propagate({"SET", a[1], a[2]});
        if (opt.expire_at >= 0) propagate({"PEXPIREAT", a[1], std::to_string(opt.expire_at)});
    }
    resp::simple(c.out, "OK");
}

void Engine::cmd_get(Client& c, Args& a) {
    Status st;
    const auto v = store_.get(a[1], st);
    if (reply_status_error(c.out, st)) return;
    if (!v) {
        ++stats_.misses;
        resp::null_bulk(c.out);
        return;
    }
    ++stats_.hits;
    resp::bulk(c.out, *v);
}

void Engine::cmd_mset(Client& c, Args& a) {
    if (a.size() % 2 != 1) {
        resp::error(c.out, "ERR wrong number of arguments for 'mset' command");
        return;
    }
    for (std::size_t i = 1; i + 1 < a.size(); i += 2) store_.set(a[i], a[i + 1], {});
    propagate(a);
    resp::simple(c.out, "OK");
}

void Engine::cmd_mget(Client& c, Args& a) {
    resp::array_header(c.out, a.size() - 1);
    for (std::size_t i = 1; i < a.size(); ++i) {
        Status st;
        const auto v = store_.get(a[i], st);
        if (v) {
            ++stats_.hits;
            resp::bulk(c.out, *v);
        } else {
            ++stats_.misses;
            resp::null_bulk(c.out);  // wrong type also returns nil, like Redis
        }
    }
}

void Engine::cmd_incr(Client& c, Args& a) {
    long long delta = 1;
    if (a[0] == "DECR") delta = -1;
    if (a[0] == "INCRBY" || a[0] == "DECRBY") {
        if (!resp::parse_int(a[2], delta)) {
            resp::error(c.out, kNotInteger);
            return;
        }
        if (a[0] == "DECRBY") {
            if (delta == LLONG_MIN) {
                resp::error(c.out, "ERR decrement would overflow");
                return;
            }
            delta = -delta;
        }
    }
    long long result = 0;
    if (reply_status_error(c.out, store_.incr_by(a[1], delta, result))) return;
    propagate(a);
    resp::integer(c.out, result);
}

// ---------------------------------------------------------------------------
// lists
// ---------------------------------------------------------------------------

void Engine::cmd_push(Client& c, Args& a) {
    const std::vector<std::string> values(a.begin() + 2, a.end());
    std::size_t len = 0;
    if (reply_status_error(c.out, store_.push(a[1], values, a[0] == "LPUSH", len))) return;
    propagate(a);
    resp::integer(c.out, static_cast<long long>(len));
}

void Engine::cmd_pop(Client& c, Args& a) {
    Status st;
    const auto v = store_.pop(a[1], a[0] == "LPOP", st);
    if (reply_status_error(c.out, st)) return;
    if (!v) {
        resp::null_bulk(c.out);
        return;
    }
    propagate(a);
    resp::bulk(c.out, *v);
}

void Engine::cmd_lrange(Client& c, Args& a) {
    long long start = 0, stop = 0;
    if (!resp::parse_int(a[2], start) || !resp::parse_int(a[3], stop)) {
        resp::error(c.out, kNotInteger);
        return;
    }
    std::vector<std::string> items;
    if (reply_status_error(c.out, store_.range(a[1], start, stop, items))) return;
    resp::array_header(c.out, items.size());
    for (const auto& it : items) resp::bulk(c.out, it);
}

void Engine::cmd_llen(Client& c, Args& a) {
    std::size_t len = 0;
    if (reply_status_error(c.out, store_.llen(a[1], len))) return;
    resp::integer(c.out, static_cast<long long>(len));
}

// ---------------------------------------------------------------------------
// hashes
// ---------------------------------------------------------------------------

void Engine::cmd_hset(Client& c, Args& a) {
    if (a.size() % 2 != 0) {
        resp::error(c.out, "ERR wrong number of arguments for 'hset' command");
        return;
    }
    std::vector<std::pair<std::string, std::string>> fields;
    for (std::size_t i = 2; i + 1 < a.size(); i += 2) fields.emplace_back(a[i], a[i + 1]);
    std::size_t added = 0;
    if (reply_status_error(c.out, store_.hset(a[1], fields, added))) return;
    propagate(a);
    resp::integer(c.out, static_cast<long long>(added));
}

void Engine::cmd_hget(Client& c, Args& a) {
    Status st;
    const auto v = store_.hget(a[1], a[2], st);
    if (reply_status_error(c.out, st)) return;
    if (!v) {
        ++stats_.misses;
        resp::null_bulk(c.out);
        return;
    }
    ++stats_.hits;
    resp::bulk(c.out, *v);
}

void Engine::cmd_hgetall(Client& c, Args& a) {
    std::vector<std::pair<std::string, std::string>> fields;
    if (reply_status_error(c.out, store_.hgetall(a[1], fields))) return;
    std::sort(fields.begin(), fields.end());
    resp::array_header(c.out, fields.size() * 2);
    for (const auto& [f, v] : fields) {
        resp::bulk(c.out, f);
        resp::bulk(c.out, v);
    }
}

void Engine::cmd_hdel(Client& c, Args& a) {
    const std::vector<std::string> fields(a.begin() + 2, a.end());
    std::size_t removed = 0;
    if (reply_status_error(c.out, store_.hdel(a[1], fields, removed))) return;
    if (removed > 0) propagate(a);
    resp::integer(c.out, static_cast<long long>(removed));
}

void Engine::cmd_hlen(Client& c, Args& a) {
    std::size_t len = 0;
    if (reply_status_error(c.out, store_.hlen(a[1], len))) return;
    resp::integer(c.out, static_cast<long long>(len));
}

// ---------------------------------------------------------------------------
// pub/sub
// ---------------------------------------------------------------------------

void Engine::cmd_subscribe(Client& c, Args& a) {
    for (std::size_t i = 1; i < a.size(); ++i) {
        channels_[a[i]].insert(&c);
        c.channels.insert(a[i]);
        resp::array_header(c.out, 3);
        resp::bulk(c.out, "subscribe");
        resp::bulk(c.out, a[i]);
        resp::integer(c.out, static_cast<long long>(c.channels.size()));
    }
}

void Engine::unsubscribe(Client& c, const std::string& channel, bool reply) {
    auto ch = channels_.find(channel);
    if (ch != channels_.end()) {
        ch->second.erase(&c);
        if (ch->second.empty()) channels_.erase(ch);
    }
    c.channels.erase(channel);
    if (reply) {
        resp::array_header(c.out, 3);
        resp::bulk(c.out, "unsubscribe");
        resp::bulk(c.out, channel);
        resp::integer(c.out, static_cast<long long>(c.channels.size()));
    }
}

void Engine::cmd_unsubscribe(Client& c, Args& a) {
    if (a.size() == 1) {
        if (c.channels.empty()) {
            resp::array_header(c.out, 3);
            resp::bulk(c.out, "unsubscribe");
            resp::null_bulk(c.out);
            resp::integer(c.out, 0);
            return;
        }
        const std::vector<std::string> all(c.channels.begin(), c.channels.end());
        for (const auto& ch : all) unsubscribe(c, ch, true);
        return;
    }
    for (std::size_t i = 1; i < a.size(); ++i) unsubscribe(c, a[i], true);
}

void Engine::cmd_publish(Client& c, Args& a) {
    long long receivers = 0;
    auto ch = channels_.find(a[1]);
    if (ch != channels_.end()) {
        for (Client* sub : ch->second) {
            resp::array_header(sub->out, 3);
            resp::bulk(sub->out, "message");
            resp::bulk(sub->out, a[1]);
            resp::bulk(sub->out, a[2]);
            ++receivers;
            if (sub != &c && on_output) on_output(*sub);
        }
    }
    stats_.published += static_cast<uint64_t>(receivers > 0 ? 1 : 0);
    resp::integer(c.out, receivers);
}

}  // namespace kv
