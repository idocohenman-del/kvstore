// kvstore-server: start the database.
//
//   ./kvstore-server --port 6380 --appendonly yes --maxmemory 100mb --maxmemory-policy allkeys-lru
//
// Then talk to it with any Redis client, for example: redis-cli -p 6380
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

#include "kv/engine.hpp"
#include "kv/resp.hpp"
#include "kv/server.hpp"

namespace {

kv::Server* g_server = nullptr;

void on_signal(int) {
    if (g_server) g_server->stop();
}

// "100", "64kb", "100mb", "2gb" -> bytes
bool parse_size(const std::string& s, std::size_t& out) {
    std::size_t i = 0;
    while (i < s.size() && s[i] >= '0' && s[i] <= '9') ++i;
    if (i == 0) return false;
    long long n = 0;
    if (!kv::resp::parse_int(s.substr(0, i), n) || n < 0) return false;
    std::string unit = s.substr(i);
    for (auto& ch : unit) ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
    std::size_t mult = 1;
    if (unit == "" || unit == "b") mult = 1;
    else if (unit == "k" || unit == "kb") mult = 1024;
    else if (unit == "m" || unit == "mb") mult = 1024 * 1024;
    else if (unit == "g" || unit == "gb") mult = 1024ULL * 1024 * 1024;
    else return false;
    out = static_cast<std::size_t>(n) * mult;
    return true;
}

void usage() {
    std::printf(
        "usage: kvstore-server [options]\n"
        "  --port N                 TCP port (default 6380)\n"
        "  --bind ADDR              address to listen on (default 127.0.0.1)\n"
        "  --dir PATH               directory for the AOF and snapshot (default .)\n"
        "  --appendonly yes|no      enable the append-only file (default no)\n"
        "  --appendfsync always|everysec|no   (default everysec)\n"
        "  --maxmemory SIZE         e.g. 100mb, 0 = unlimited (default 0)\n"
        "  --maxmemory-policy noeviction|allkeys-lru   (default noeviction)\n");
}

}  // namespace

int main(int argc, char** argv) {
    kv::EngineConfig ecfg;
    kv::ServerConfig scfg;
    std::string dir = ".";

    for (int i = 1; i < argc; ++i) {
        const std::string opt = argv[i];
        if (opt == "-h" || opt == "--help") {
            usage();
            return 0;
        }
        if (i + 1 >= argc) {
            std::fprintf(stderr, "missing value for %s\n", opt.c_str());
            usage();
            return 1;
        }
        const std::string val = argv[++i];
        if (opt == "--port") {
            scfg.port = std::atoi(val.c_str());
        } else if (opt == "--bind") {
            scfg.bind = val;
        } else if (opt == "--dir") {
            dir = val;
        } else if (opt == "--appendonly") {
            ecfg.aof_enabled = (val == "yes");
        } else if (opt == "--appendfsync") {
            if (val == "always") ecfg.fsync = kv::FsyncPolicy::Always;
            else if (val == "everysec") ecfg.fsync = kv::FsyncPolicy::EverySec;
            else if (val == "no") ecfg.fsync = kv::FsyncPolicy::No;
            else { std::fprintf(stderr, "bad --appendfsync\n"); return 1; }
        } else if (opt == "--maxmemory") {
            if (!parse_size(val, ecfg.maxmemory)) { std::fprintf(stderr, "bad --maxmemory\n"); return 1; }
        } else if (opt == "--maxmemory-policy") {
            if (val == "allkeys-lru") ecfg.policy = kv::EvictionPolicy::AllKeysLru;
            else if (val == "noeviction") ecfg.policy = kv::EvictionPolicy::NoEviction;
            else { std::fprintf(stderr, "bad --maxmemory-policy\n"); return 1; }
        } else {
            std::fprintf(stderr, "unknown option %s\n", opt.c_str());
            usage();
            return 1;
        }
    }
    ecfg.aof_path = dir + "/appendonly.aof";
    ecfg.snapshot_path = dir + "/dump.kvs";
    ecfg.port = scfg.port;

    kv::Engine engine(ecfg);
    std::string log;
    const bool loaded = engine.start(log);
    std::fputs(log.c_str(), stdout);
    if (!loaded) return 1;

    kv::Server server(engine, scfg);
    std::string err;
    if (!server.listen(err)) {
        std::fprintf(stderr, "%s\n", err.c_str());
        return 1;
    }
    g_server = &server;
    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);
    std::signal(SIGPIPE, SIG_IGN);

    std::printf("kvstore ready on %s:%d (epoll event loop, maxmemory %zu, policy %s)\n", scfg.bind.c_str(),
                server.port(), ecfg.maxmemory,
                ecfg.policy == kv::EvictionPolicy::AllKeysLru ? "allkeys-lru" : "noeviction");
    std::fflush(stdout);
    server.run();

    std::printf("shutting down: flushing append-only file\n");
    engine.shutdown();
    return 0;
}
