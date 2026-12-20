#include "kv/server.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstring>

#include "kv/resp.hpp"

namespace kv {

namespace {

int64_t monotonic_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}

}  // namespace

Server::Server(Engine& engine, ServerConfig cfg) : engine_(engine), cfg_(std::move(cfg)) {
    // PUBLISH appends to other clients' buffers; make sure they get flushed.
    engine_.on_output = [this](Client& c) { queue_write(c); };
}

Server::~Server() {
    for (auto& [fd, c] : clients_) ::close(fd);
    clients_.clear();
    if (listen_fd_ >= 0) ::close(listen_fd_);
    if (epoll_fd_ >= 0) ::close(epoll_fd_);
    if (wake_fd_ >= 0) ::close(wake_fd_);
    engine_.on_output = nullptr;
}

bool Server::listen(std::string& err) {
    listen_fd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (listen_fd_ < 0) {
        err = std::string("socket: ") + std::strerror(errno);
        return false;
    }
    const int one = 1;
    ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(cfg_.port));
    if (::inet_pton(AF_INET, cfg_.bind.c_str(), &addr.sin_addr) != 1) {
        err = "invalid bind address: " + cfg_.bind;
        return false;
    }
    if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof addr) != 0) {
        err = "bind " + cfg_.bind + ":" + std::to_string(cfg_.port) + ": " + std::strerror(errno);
        return false;
    }
    if (::listen(listen_fd_, 511) != 0) {
        err = std::string("listen: ") + std::strerror(errno);
        return false;
    }
    socklen_t len = sizeof addr;
    ::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len);
    port_ = ntohs(addr.sin_port);

    epoll_fd_ = ::epoll_create1(EPOLL_CLOEXEC);
    wake_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (epoll_fd_ < 0 || wake_fd_ < 0) {
        err = std::string("epoll/eventfd: ") + std::strerror(errno);
        return false;
    }
    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.fd = listen_fd_;
    ::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, listen_fd_, &ev);
    ev.data.fd = wake_fd_;
    ::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, wake_fd_, &ev);
    return true;
}

void Server::stop() {
    running_.store(false);
    if (wake_fd_ >= 0) {
        const uint64_t one = 1;
        [[maybe_unused]] ssize_t n = ::write(wake_fd_, &one, sizeof one);  // async-signal-safe
    }
}

void Server::run() {
    running_.store(true);
    constexpr int kMaxEvents = 1024;
    epoll_event events[kMaxEvents];
    int64_t last_cron = monotonic_ms();

    while (running_.load()) {
        const int n = ::epoll_wait(epoll_fd_, events, kMaxEvents, 100);
        if (n < 0 && errno != EINTR) break;
        for (int i = 0; i < n; ++i) {
            const int fd = events[i].data.fd;
            const uint32_t ev = events[i].events;
            if (fd == listen_fd_) {
                accept_clients();
                continue;
            }
            if (fd == wake_fd_) {
                uint64_t buf;
                [[maybe_unused]] ssize_t r = ::read(wake_fd_, &buf, sizeof buf);
                continue;
            }
            auto it = clients_.find(fd);
            if (it == clients_.end()) continue;
            Client& c = *it->second;
            if ((ev & (EPOLLERR | EPOLLHUP)) && !(ev & EPOLLIN)) {
                to_close_.push_back(fd);
                continue;
            }
            if (ev & EPOLLIN) handle_read(c);
            if ((ev & EPOLLOUT) && clients_.count(fd)) write_to(c);
        }

        const int64_t now = monotonic_ms();
        if (now - last_cron >= 100) {
            engine_.cron();
            last_cron = now;
        }
        engine_.before_sleep();  // AOF first ...
        flush_pending_writes();  // ... then replies
        for (int fd : to_close_) close_client(fd);
        to_close_.clear();
    }
}

void Server::accept_clients() {
    for (;;) {
        const int fd = ::accept4(listen_fd_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) {
            if (errno == EINTR) continue;
            return;  // EAGAIN: no more pending connections
        }
        const int one = 1;
        ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);  // don't delay small replies
        auto client = std::make_unique<Client>();
        client->fd = fd;
        client->id = next_id_++;
        epoll_event ev{};
        ev.events = EPOLLIN;
        ev.data.fd = fd;
        ::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &ev);
        engine_.client_connected(*client);
        write_interest_[fd] = false;
        clients_[fd] = std::move(client);
    }
}

void Server::handle_read(Client& c) {
    char buf[16 * 1024];
    for (;;) {
        const ssize_t n = ::read(c.fd, buf, sizeof buf);
        if (n > 0) {
            c.in.append(buf, static_cast<std::size_t>(n));
            if (c.in.size() > cfg_.max_query_buffer) {
                to_close_.push_back(c.fd);  // client is flooding us without valid commands
                return;
            }
            continue;
        }
        if (n == 0) {  // peer closed the connection
            process_input(c);
            to_close_.push_back(c.fd);
            return;
        }
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
        to_close_.push_back(c.fd);
        return;
    }
    process_input(c);
}

void Server::process_input(Client& c) {
    std::size_t offset = 0;
    std::vector<std::string> argv;
    // Pipelining: run every complete command already in the buffer.
    while (offset < c.in.size() && !c.close_after_write) {
        const resp::ParseResult r = resp::parse_request(std::string_view(c.in).substr(offset), argv);
        if (r.status == resp::ParseStatus::Incomplete) break;
        if (r.status == resp::ParseStatus::Error) {
            resp::error(c.out, "ERR " + r.error);
            c.close_after_write = true;
            offset = c.in.size();
            break;
        }
        offset += r.consumed;
        engine_.execute(c, argv);
    }
    c.in.erase(0, offset);
    if (!c.out.empty() || c.close_after_write) queue_write(c);
}

void Server::queue_write(Client& c) {
    if (c.pending_write) return;
    c.pending_write = true;
    pending_writes_.push_back(c.fd);
}

void Server::flush_pending_writes() {
    std::vector<int> fds;
    fds.swap(pending_writes_);
    for (int fd : fds) {
        auto it = clients_.find(fd);
        if (it == clients_.end()) continue;
        it->second->pending_write = false;
        write_to(*it->second);
    }
}

void Server::write_to(Client& c) {
    std::size_t sent = 0;
    while (sent < c.out.size()) {
        const ssize_t n = ::send(c.fd, c.out.data() + sent, c.out.size() - sent, MSG_NOSIGNAL);
        if (n > 0) {
            sent += static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            // Kernel buffer full: keep the rest and wait for EPOLLOUT.
            c.out.erase(0, sent);
            set_write_interest(c, true);
            return;
        }
        to_close_.push_back(c.fd);
        return;
    }
    c.out.clear();
    set_write_interest(c, false);
    if (c.close_after_write) to_close_.push_back(c.fd);
}

void Server::set_write_interest(Client& c, bool on) {
    bool& current = write_interest_[c.fd];
    if (current == on) return;
    epoll_event ev{};
    ev.events = EPOLLIN | (on ? EPOLLOUT : 0u);
    ev.data.fd = c.fd;
    ::epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, c.fd, &ev);
    current = on;
}

void Server::close_client(int fd) {
    auto it = clients_.find(fd);
    if (it == clients_.end()) return;
    engine_.client_disconnected(*it->second);
    ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
    ::close(fd);
    write_interest_.erase(fd);
    clients_.erase(it);
}

}  // namespace kv
