#include "kv/persistence.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstring>

#include "kv/resp.hpp"

namespace kv {

namespace {

bool write_all(int fd, const char* data, std::size_t len) {
    while (len > 0) {
        const ssize_t n = ::write(fd, data, len);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        data += n;
        len -= static_cast<std::size_t>(n);
    }
    return true;
}

}  // namespace

// ---------------------------------------------------------------------------
// AOF writer
// ---------------------------------------------------------------------------

AofWriter::~AofWriter() { close(); }

bool AofWriter::open(const std::string& path, FsyncPolicy policy, std::string& err) {
    close();
    fd_ = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (fd_ < 0) {
        err = "cannot open AOF '" + path + "': " + std::strerror(errno);
        return false;
    }
    policy_ = policy;
    return true;
}

void AofWriter::append(const std::vector<std::string>& argv) {
    if (fd_ < 0) return;
    buf_ += resp::encode_command(argv);
}

bool AofWriter::flush(int64_t now_ms) {
    if (fd_ < 0) return true;
    if (!buf_.empty()) {
        if (!write_all(fd_, buf_.data(), buf_.size())) return false;
        bytes_written_ += buf_.size();
        buf_.clear();
        if (policy_ == FsyncPolicy::Always) {
            ::fdatasync(fd_);
            last_fsync_ms_ = now_ms;
        }
    }
    // "everysec": at most one second of writes can be lost on power failure.
    if (policy_ == FsyncPolicy::EverySec && now_ms - last_fsync_ms_ >= 1000) {
        ::fdatasync(fd_);
        last_fsync_ms_ = now_ms;
    }
    return true;
}

void AofWriter::close() {
    if (fd_ < 0) return;
    if (!buf_.empty()) {
        write_all(fd_, buf_.data(), buf_.size());
        bytes_written_ += buf_.size();
        buf_.clear();
    }
    ::fdatasync(fd_);
    ::close(fd_);
    fd_ = -1;
}

// ---------------------------------------------------------------------------
// loading
// ---------------------------------------------------------------------------

LoadResult load_command_file(const std::string& path,
                             const std::function<void(std::vector<std::string>&)>& exec) {
    LoadResult result;
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        if (errno == ENOENT) {
            result.missing = true;
        } else {
            result.ok = false;
            result.error = std::string("cannot open: ") + std::strerror(errno);
        }
        return result;
    }
    std::string data;
    char chunk[64 * 1024];
    for (;;) {
        const ssize_t n = ::read(fd, chunk, sizeof chunk);
        if (n < 0) {
            if (errno == EINTR) continue;
            ::close(fd);
            result.ok = false;
            result.error = std::string("read failed: ") + std::strerror(errno);
            return result;
        }
        if (n == 0) break;
        data.append(chunk, static_cast<std::size_t>(n));
    }
    ::close(fd);

    std::size_t pos = 0;
    std::vector<std::string> argv;
    while (pos < data.size()) {
        const resp::ParseResult r = resp::parse_request(std::string_view(data).substr(pos), argv);
        if (r.status == resp::ParseStatus::Incomplete) {
            // The server died half-way through writing the last command.
            // Everything before it is valid, so keep it (Redis does the same).
            result.truncated = true;
            break;
        }
        if (r.status == resp::ParseStatus::Error) {
            result.ok = false;
            result.error = "corrupt file at byte " + std::to_string(pos) + ": " + r.error;
            return result;
        }
        pos += r.consumed;
        if (argv.empty()) continue;
        exec(argv);
        ++result.commands;
    }
    return result;
}

// ---------------------------------------------------------------------------
// snapshot
// ---------------------------------------------------------------------------

bool write_snapshot(const Store& store, const std::string& path, std::string& err) {
    const std::string tmp = path + ".tmp";
    const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        err = "cannot create '" + tmp + "': " + std::strerror(errno);
        return false;
    }

    std::string buf;
    bool ok = true;
    auto emit = [&](const std::vector<std::string>& argv) {
        buf += resp::encode_command(argv);
        if (buf.size() >= 1 << 20) {  // write in 1 MiB chunks to bound memory
            ok = ok && write_all(fd, buf.data(), buf.size());
            buf.clear();
        }
    };
    constexpr std::size_t kBatch = 512;  // items per RPUSH/HSET command

    store.for_each([&](const std::string& key, const Entry& e) {
        if (const auto* s = std::get_if<std::string>(&e.value)) {
            emit({"SET", key, *s});
        } else if (const auto* list = std::get_if<List>(&e.value)) {
            std::vector<std::string> cmd{"RPUSH", key};
            for (const auto& item : *list) {
                cmd.push_back(item);
                if (cmd.size() - 2 == kBatch) {
                    emit(cmd);
                    cmd.resize(2);
                }
            }
            if (cmd.size() > 2) emit(cmd);
        } else if (const auto* hash = std::get_if<Hash>(&e.value)) {
            std::vector<std::string> cmd{"HSET", key};
            for (const auto& [f, v] : *hash) {
                cmd.push_back(f);
                cmd.push_back(v);
                if ((cmd.size() - 2) / 2 == kBatch) {
                    emit(cmd);
                    cmd.resize(2);
                }
            }
            if (cmd.size() > 2) emit(cmd);
        }
        if (e.expire_at >= 0) emit({"PEXPIREAT", key, std::to_string(e.expire_at)});
    });

    ok = ok && write_all(fd, buf.data(), buf.size());
    ok = ok && ::fsync(fd) == 0;
    ::close(fd);
    if (!ok) {
        err = std::string("write failed: ") + std::strerror(errno);
        ::unlink(tmp.c_str());
        return false;
    }
    // rename() is atomic: readers see either the old snapshot or the new one.
    if (::rename(tmp.c_str(), path.c_str()) != 0) {
        err = std::string("rename failed: ") + std::strerror(errno);
        ::unlink(tmp.c_str());
        return false;
    }
    return true;
}

}  // namespace kv
