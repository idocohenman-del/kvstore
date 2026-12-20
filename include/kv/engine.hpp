// The engine executes commands. It owns the keyspace (Store), the append-only
// file, pub/sub channels and the server statistics, but knows nothing about
// sockets: the network layer hands it parsed commands and gets replies back in
// Client::out. That split is what makes the engine easy to unit-test.
#pragma once

#include <sys/types.h>

#include <cstdint>
#include <functional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "kv/persistence.hpp"
#include "kv/store.hpp"

namespace kv {

struct Client {
    uint64_t id = 0;
    int fd = -1;
    std::string in;   // bytes received but not parsed yet
    std::string out;  // replies waiting to be written to the socket
    std::unordered_set<std::string> channels;  // pub/sub subscriptions
    std::string name;
    bool close_after_write = false;
    bool pending_write = false;  // already queued for writing (server bookkeeping)
};

struct EngineConfig {
    bool aof_enabled = false;
    std::string aof_path = "appendonly.aof";
    FsyncPolicy fsync = FsyncPolicy::EverySec;
    std::string snapshot_path = "dump.kvs";
    std::size_t maxmemory = 0;  // 0 = unlimited
    EvictionPolicy policy = EvictionPolicy::NoEviction;
    int port = 0;  // reported by INFO only
};

class Engine {
public:
    explicit Engine(EngineConfig cfg, Clock clock = system_now_ms);
    ~Engine();
    Engine(const Engine&) = delete;
    Engine& operator=(const Engine&) = delete;

    // Load existing data (AOF if enabled, otherwise the snapshot) and open
    // the AOF for appending. `log` receives human-readable startup messages.
    bool start(std::string& log);

    // Run one command; the reply is appended to c.out.
    void execute(Client& c, std::vector<std::string>& argv);

    void client_connected(Client& c);
    void client_disconnected(Client& c);

    // Periodic housekeeping (~10 times per second): active expiry, BGSAVE child.
    void cron();
    // Called at the end of every event-loop iteration, before replies are sent:
    // the AOF is written first, so a client never sees "OK" for a write that
    // is not in the log yet.
    void before_sleep();
    // Flush everything and wait for a running BGSAVE (graceful shutdown).
    void shutdown();

    // The server sets this so PUBLISH can wake up *other* clients' sockets.
    std::function<void(Client&)> on_output;

    Store& store() { return store_; }
    const EngineConfig& config() const { return cfg_; }
    uint64_t commands_processed() const { return stats_.commands; }
    bool bgsave_in_progress() const { return bgsave_pid_ > 0; }
    std::size_t channel_count() const { return channels_.size(); }

private:
    using Args = std::vector<std::string>;
    using Handler = void (Engine::*)(Client&, Args&);
    enum Flags : unsigned { kWrite = 1, kDenyOom = 2, kPubSubOk = 4 };
    struct Command {
        Handler fn;
        int arity;  // > 0: exact argc, < 0: at least -arity
        unsigned flags;
    };

    void register_commands();
    void propagate(const Args& argv);  // to the AOF (+ dirty counter)

    // connection / server
    void cmd_ping(Client&, Args&);
    void cmd_echo(Client&, Args&);
    void cmd_quit(Client&, Args&);
    void cmd_select(Client&, Args&);
    void cmd_command(Client&, Args&);
    void cmd_config(Client&, Args&);
    void cmd_client(Client&, Args&);
    void cmd_info(Client&, Args&);
    void cmd_dbsize(Client&, Args&);
    void cmd_flushall(Client&, Args&);
    void cmd_save(Client&, Args&);
    void cmd_bgsave(Client&, Args&);
    void cmd_lastsave(Client&, Args&);
    void cmd_rewriteaof(Client&, Args&);
    // keys
    void cmd_del(Client&, Args&);
    void cmd_exists(Client&, Args&);
    void cmd_type(Client&, Args&);
    void cmd_keys(Client&, Args&);
    void cmd_expire(Client&, Args&);  // EXPIRE / PEXPIRE / EXPIREAT / PEXPIREAT
    void cmd_ttl(Client&, Args&);     // TTL / PTTL
    void cmd_persist(Client&, Args&);
    // strings
    void cmd_set(Client&, Args&);
    void cmd_get(Client&, Args&);
    void cmd_mset(Client&, Args&);
    void cmd_mget(Client&, Args&);
    void cmd_incr(Client&, Args&);  // INCR / DECR / INCRBY / DECRBY
    // lists
    void cmd_push(Client&, Args&);  // LPUSH / RPUSH
    void cmd_pop(Client&, Args&);   // LPOP / RPOP
    void cmd_lrange(Client&, Args&);
    void cmd_llen(Client&, Args&);
    // hashes
    void cmd_hset(Client&, Args&);
    void cmd_hget(Client&, Args&);
    void cmd_hgetall(Client&, Args&);
    void cmd_hdel(Client&, Args&);
    void cmd_hlen(Client&, Args&);
    // pub/sub
    void cmd_subscribe(Client&, Args&);
    void cmd_unsubscribe(Client&, Args&);
    void cmd_publish(Client&, Args&);

    void unsubscribe(Client& c, const std::string& channel, bool reply);
    std::string info_text(const std::string& section);
    bool load_file(const std::string& path, std::string& log);

    EngineConfig cfg_;
    Clock clock_;
    Store store_;
    AofWriter aof_;
    std::unordered_map<std::string, Command> commands_;
    std::unordered_map<std::string, std::unordered_set<Client*>> channels_;

    bool loading_ = false;  // replaying a file: no AOF propagation
    pid_t bgsave_pid_ = -1;
    uint64_t dirty_at_bgsave_ = 0;
    int64_t start_ms_ = 0;

    struct Stats {
        uint64_t commands = 0;
        uint64_t connections = 0;
        uint64_t connected = 0;
        uint64_t hits = 0;
        uint64_t misses = 0;
        uint64_t published = 0;
        uint64_t dirty = 0;  // writes since the last successful save
        int64_t last_save_s = 0;
        bool last_bgsave_ok = true;
    } stats_;
};

}  // namespace kv
