// kv-bench: measure throughput and latency of any RESP server (kvstore or Redis).
//
//   ./kv-bench -p 6380 -c 50 -n 200000 -P 16 -t set,get
//
// Each client is a thread with its own TCP connection. A client sends a batch
// of P commands (P = pipeline depth), waits for all P replies, and records how
// long the round trip took. With -P 1 that is plain request/response latency.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "kv/resp.hpp"

namespace {

struct Options {
    std::string host = "127.0.0.1";
    int port = 6380;
    int clients = 50;
    long long requests = 100000;
    int pipeline = 1;
    std::size_t value_size = 3;
    long long keyspace = 100000;
    std::vector<std::string> tests = {"set", "get"};
    bool csv = false;
};

int connect_to(const Options& o) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(o.port));
    ::inet_pton(AF_INET, o.host.c_str(), &addr.sin_addr);
    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof addr) != 0) {
        ::close(fd);
        return -1;
    }
    const int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    return fd;
}

bool send_all(int fd, const std::string& data) {
    std::size_t sent = 0;
    while (sent < data.size()) {
        const ssize_t n = ::send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
        if (n <= 0) return false;
        sent += static_cast<std::size_t>(n);
    }
    return true;
}

// Read until `count` complete replies have arrived. Returns false on error.
bool read_replies(int fd, std::string& buf, int count, long long& errors) {
    int got = 0;
    char chunk[64 * 1024];
    while (got < count) {
        kv::resp::Value v;
        const auto r = kv::resp::parse_reply(buf, v);
        if (r.status == kv::resp::ParseStatus::Ok) {
            if (v.type == kv::resp::Value::Type::Error) ++errors;
            buf.erase(0, r.consumed);
            ++got;
            continue;
        }
        if (r.status == kv::resp::ParseStatus::Error) return false;
        const ssize_t n = ::recv(fd, chunk, sizeof chunk, 0);
        if (n <= 0) return false;
        buf.append(chunk, static_cast<std::size_t>(n));
    }
    return true;
}

std::string make_command(const std::string& test, long long key, const std::string& value) {
    const std::string k = "key:" + std::to_string(key);
    if (test == "set") return kv::resp::encode_command({"SET", k, value});
    if (test == "get") return kv::resp::encode_command({"GET", k});
    if (test == "incr") return kv::resp::encode_command({"INCR", "counter:" + std::to_string(key % 100)});
    if (test == "lpush") return kv::resp::encode_command({"LPUSH", "list:" + std::to_string(key % 100), value});
    if (test == "hset") return kv::resp::encode_command({"HSET", "hash:" + std::to_string(key % 100), k, value});
    if (test == "ping") return kv::resp::encode_command({"PING"});
    return {};
}

struct Result {
    double seconds = 0;
    long long ops = 0;
    long long errors = 0;
    std::vector<double> latencies_us;  // one sample per batch
    bool failed = false;
};

Result run_test(const Options& o, const std::string& test) {
    const std::string value(o.value_size, 'x');
    const long long per_client = o.requests / o.clients;
    std::vector<std::vector<double>> lat(static_cast<std::size_t>(o.clients));
    std::vector<long long> errs(static_cast<std::size_t>(o.clients), 0);
    std::atomic<bool> failed{false};
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};

    std::vector<std::thread> threads;
    for (int t = 0; t < o.clients; ++t) {
        threads.emplace_back([&, t] {
            const int fd = connect_to(o);
            if (fd < 0) {
                failed = true;
                ++ready;
                return;
            }
            std::mt19937_64 rng(static_cast<uint64_t>(t) * 7919 + 1);
            std::string inbuf;
            auto& my_lat = lat[static_cast<std::size_t>(t)];
            my_lat.reserve(static_cast<std::size_t>(per_client / o.pipeline + 1));
            ++ready;
            while (!go.load()) std::this_thread::yield();  // start all clients together
            for (long long done = 0; done < per_client && !failed;) {
                const int batch = static_cast<int>(std::min<long long>(o.pipeline, per_client - done));
                std::string out;
                for (int i = 0; i < batch; ++i)
                    out += make_command(test, static_cast<long long>(rng() % static_cast<uint64_t>(o.keyspace)), value);
                const auto t0 = std::chrono::steady_clock::now();
                if (!send_all(fd, out) || !read_replies(fd, inbuf, batch, errs[static_cast<std::size_t>(t)])) {
                    failed = true;
                    break;
                }
                const auto t1 = std::chrono::steady_clock::now();
                my_lat.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
                done += batch;
            }
            ::close(fd);
        });
    }
    while (ready.load() < o.clients) std::this_thread::yield();
    const auto start = std::chrono::steady_clock::now();
    go = true;
    for (auto& th : threads) th.join();
    const auto end = std::chrono::steady_clock::now();

    Result r;
    r.failed = failed;
    r.seconds = std::chrono::duration<double>(end - start).count();
    r.ops = per_client * o.clients;
    for (std::size_t i = 0; i < lat.size(); ++i) {
        r.latencies_us.insert(r.latencies_us.end(), lat[i].begin(), lat[i].end());
        r.errors += errs[i];
    }
    std::sort(r.latencies_us.begin(), r.latencies_us.end());
    return r;
}

double pct(const std::vector<double>& v, double p) {
    if (v.empty()) return 0;
    const std::size_t idx = static_cast<std::size_t>(p / 100.0 * static_cast<double>(v.size() - 1) + 0.5);
    return v[std::min(idx, v.size() - 1)];
}

std::vector<std::string> split(const std::string& s, char sep) {
    std::vector<std::string> out;
    std::stringstream ss(s);
    std::string item;
    while (std::getline(ss, item, sep))
        if (!item.empty()) out.push_back(item);
    return out;
}

void usage() {
    std::printf(
        "usage: kv-bench [-h host] [-p port] [-c clients] [-n requests] [-P pipeline]\n"
        "                [-d value_bytes] [-r keyspace] [-t set,get,incr,lpush,hset,ping] [--csv]\n");
}

}  // namespace

int main(int argc, char** argv) {
    Options o;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        auto next = [&]() -> std::string {
            if (i + 1 >= argc) {
                usage();
                std::exit(1);
            }
            return argv[++i];
        };
        if (a == "-h") o.host = next();
        else if (a == "-p") o.port = std::atoi(next().c_str());
        else if (a == "-c") o.clients = std::max(1, std::atoi(next().c_str()));
        else if (a == "-n") o.requests = std::max(1LL, std::atoll(next().c_str()));
        else if (a == "-P") o.pipeline = std::max(1, std::atoi(next().c_str()));
        else if (a == "-d") o.value_size = static_cast<std::size_t>(std::max(1, std::atoi(next().c_str())));
        else if (a == "-r") o.keyspace = std::max(1LL, std::atoll(next().c_str()));
        else if (a == "-t") o.tests = split(next(), ',');
        else if (a == "--csv") o.csv = true;
        else if (a == "--help") { usage(); return 0; }
        else { usage(); return 1; }
    }
    if (o.requests < o.clients) o.clients = static_cast<int>(o.requests);

    if (!o.csv)
        std::printf("kv-bench: %s:%d  clients=%d  requests=%lld  pipeline=%d  value=%zuB\n\n", o.host.c_str(), o.port,
                    o.clients, o.requests, o.pipeline, o.value_size);
    else
        std::printf("test,ops_per_sec,p50_ms,p99_ms,max_ms,errors\n");

    int rc = 0;
    for (const auto& test : o.tests) {
        if (make_command(test, 0, "x").empty()) {
            std::fprintf(stderr, "unknown test '%s'\n", test.c_str());
            return 1;
        }
        const Result r = run_test(o, test);
        if (r.failed) {
            std::fprintf(stderr, "%s: connection failed (is the server running on port %d?)\n", test.c_str(), o.port);
            rc = 1;
            continue;
        }
        const double ops = static_cast<double>(r.ops) / r.seconds;
        const double p50 = pct(r.latencies_us, 50) / 1000.0;
        const double p99 = pct(r.latencies_us, 99) / 1000.0;
        const double mx = r.latencies_us.empty() ? 0 : r.latencies_us.back() / 1000.0;
        std::string name = test;
        for (auto& ch : name) ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
        if (o.csv)
            std::printf("%s,%.0f,%.3f,%.3f,%.3f,%lld\n", name.c_str(), ops, p50, p99, mx, r.errors);
        else
            std::printf("%-6s %10.0f ops/sec   latency per %s: p50 %.3f ms   p99 %.3f ms   max %.3f ms%s\n", name.c_str(),
                        ops, o.pipeline == 1 ? "request" : "batch", p50, p99, mx,
                        r.errors ? ("   errors " + std::to_string(r.errors)).c_str() : "");
    }
    return rc;
}
