// A single-threaded, event-driven TCP server built on Linux epoll.
//
// One thread watches every socket at once. epoll tells it which sockets are
// readable or writable, so it never blocks on a slow client. Each loop:
//   1. wait for events (at most 100 ms, so housekeeping still runs when idle)
//   2. accept new clients, read requests, run every complete command
//      (a client may pipeline many commands in one packet)
//   3. engine.before_sleep(): write the AOF
//   4. write replies; sockets that can't take everything get EPOLLOUT and the
//      rest is sent when the kernel says there is room again
//
// Running all commands on one thread means no locks and every command is
// atomic, which is exactly how Redis is designed.
#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "kv/engine.hpp"

namespace kv {

struct ServerConfig {
    std::string bind = "127.0.0.1";
    int port = 6380;  // 0 = pick a free port (used by tests)
    std::size_t max_query_buffer = 64 * 1024 * 1024;
};

class Server {
public:
    Server(Engine& engine, ServerConfig cfg);
    ~Server();
    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;

    bool listen(std::string& err);
    int port() const { return port_; }

    void run();   // returns after stop()
    void stop();  // safe to call from another thread or a signal handler

private:
    void accept_clients();
    void handle_read(Client& c);
    void process_input(Client& c);
    void queue_write(Client& c);
    void write_to(Client& c);
    void flush_pending_writes();
    void close_client(int fd);
    void set_write_interest(Client& c, bool on);

    Engine& engine_;
    ServerConfig cfg_;
    int listen_fd_ = -1;
    int epoll_fd_ = -1;
    int wake_fd_ = -1;  // eventfd used by stop() to interrupt epoll_wait
    int port_ = 0;
    uint64_t next_id_ = 1;
    std::atomic<bool> running_{false};

    std::unordered_map<int, std::unique_ptr<Client>> clients_;
    std::unordered_map<int, bool> write_interest_;
    std::vector<int> pending_writes_;  // clients with replies queued this iteration
    std::vector<int> to_close_;
};

}  // namespace kv
