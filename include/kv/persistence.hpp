// Durability, the two classic Redis ways:
//
//  * Append-only file (AOF): every write command is appended to a log as RESP.
//    On restart the log is replayed command by command. Commands are rewritten
//    to be deterministic first: "SET k v EX 10" becomes "SET k v" plus
//    "PEXPIREAT k <absolute ms>", so replaying tomorrow gives the same result.
//
//  * Snapshot: a point-in-time dump of the whole keyspace, written to a temp
//    file and atomically renamed. BGSAVE forks the process so the child writes
//    the snapshot from a copy-on-write view of memory while the parent keeps
//    serving clients.
//
// Both files use the same format (a sequence of RESP commands), so one loader
// handles both and you can read them with `cat -v`.
#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <vector>

#include "kv/store.hpp"

namespace kv {

enum class FsyncPolicy { Always, EverySec, No };

class AofWriter {
public:
    AofWriter() = default;
    ~AofWriter();
    AofWriter(const AofWriter&) = delete;
    AofWriter& operator=(const AofWriter&) = delete;

    bool open(const std::string& path, FsyncPolicy policy, std::string& err);
    bool enabled() const { return fd_ >= 0; }

    // Buffer a command in memory. Nothing touches the disk until flush().
    void append(const std::vector<std::string>& argv);

    // Write buffered commands to the file and fsync according to the policy.
    // Called once per event-loop iteration, *before* replies go out to clients.
    bool flush(int64_t now_ms);

    void close();
    uint64_t bytes_written() const { return bytes_written_; }
    std::size_t pending_bytes() const { return buf_.size(); }

private:
    int fd_ = -1;
    FsyncPolicy policy_ = FsyncPolicy::EverySec;
    std::string buf_;
    int64_t last_fsync_ms_ = 0;
    uint64_t bytes_written_ = 0;
};

struct LoadResult {
    bool ok = true;
    bool missing = false;    // file does not exist (not an error)
    bool truncated = false;  // last command was cut short (e.g. crash mid-write)
    std::size_t commands = 0;
    std::string error;
};

// Read a file of RESP commands and call `exec` for each one.
LoadResult load_command_file(const std::string& path, const std::function<void(std::vector<std::string>&)>& exec);

// Write every live key of `store` as RESP commands to `path` (atomic rename).
bool write_snapshot(const Store& store, const std::string& path, std::string& err);

}  // namespace kv
