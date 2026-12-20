# Learning KVStore

This guide follows one request from the moment its bytes reach the socket until the reply goes back and the change is safe on disk. Read it with the code open next to you. Every section names the files it covers.

## 0. The big picture

A Redis-style server has a surprisingly small core:

1. **Network**: accept connections and move bytes in and out without ever blocking (`server.cpp`).
2. **Protocol**: turn bytes into commands and replies into bytes (`resp.cpp`).
3. **Engine**: look up the command, check its arguments, run it (`engine.cpp`).
4. **Store**: the actual data and its rules, such as expiry and eviction (`store.cpp`).
5. **Persistence**: survive a restart (`persistence.cpp`).

Everything runs on **one thread**. That's not a shortcut, it's the same design Redis uses. With one thread, a command like `INCR` is atomic without any locks, because nothing else can run halfway through it.

## 1. The event loop: `src/server.cpp`

**The problem:** 50 clients are connected, but only 3 of them sent anything. If we called `read()` on a quiet socket, our single thread would freeze.

**The solution:** sockets are **non-blocking** (`SOCK_NONBLOCK`), and we ask the kernel which ones are ready using `epoll`:

```cpp
const int n = ::epoll_wait(epoll_fd_, events, kMaxEvents, 100);   // wait at most 100 ms
```

Each loop iteration does four things:

1. Handles every ready socket: a new connection (`accept_clients`), incoming data (`handle_read`), or room to send more (`write_to`).
2. Every 100 ms, runs `engine_.cron()` for background work: expiring keys, fsync, checking on `BGSAVE`.
3. Calls `engine_.before_sleep()` to write this iteration's commands to the append-only file.
4. Calls `flush_pending_writes()` to send the replies.

Steps 3 and 4 come in that order on purpose: a client only sees `OK` after its write has been handed to the log.

**Back-pressure:** if a reply is bigger than the kernel's socket buffer (try an 8 MB value), `send()` returns `EAGAIN`. We keep the rest and ask epoll to tell us when the socket is writable again (`EPOLLOUT`). We never block, and we never drop data. The test `e2e_large_value_streams_through_partial_writes` proves this.

**Safety:** a client that sends garbage that never becomes a complete command is disconnected once its buffer passes `max_query_buffer`.

## 2. The protocol: `src/resp.cpp`

Redis clients send commands as **RESP arrays**. `SET a 1` travels as:

```
*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n
```

`*3` means an array of 3 items, and `$3` means a 3-byte string. Strings carry their length, so they can contain any bytes, including `\r\n`.

The key idea is that **TCP is a stream, not messages.** A command can arrive in pieces, or ten commands can arrive in one `read()`. So `parse_request()` returns one of three results:

- **Ok** plus how many bytes it consumed: run the command, continue from there.
- **Incomplete**: keep the bytes and wait for more.
- **Error**: reply with an error and close the connection.

`process_input()` loops over the buffer and runs **every complete command already there**. That's **pipelining**, and it's why the benchmark jumps from about 110k to over 1M ops/sec with a pipeline of 16: one `read()`, many commands, one `write()`.

The parser also accepts **inline commands** (`PING\r\n` typed by hand through telnet), like Redis does.

`parse_int()` checks for overflow *before* multiplying. `INCR` on 9223372036854775807 must fail cleanly, not wrap around.

## 3. The engine: `src/engine.cpp`

`Engine::execute()` upper-cases the command name, finds it in a table, checks the argument count, and calls its handler. The handlers are short, because the real logic lives in the store.

Other things the engine owns:

- **Pub/Sub.** It keeps a map from each channel to its subscribers. `PUBLISH` appends the message to every subscriber's output buffer and asks the server to flush them.
- **INFO.** Server, clients, memory, persistence, stats and keyspace sections, in the same format Redis uses.
- **What goes into the AOF.** Only commands that change data are logged. When a key expires or is evicted, the engine logs a `DEL`, so a replay gives exactly the same data.

## 4. The store: `src/store.cpp`

The keyspace is a `std::unordered_map<std::string, Entry>`. An `Entry` holds:

- the value, a `std::variant` of string, list or hash;
- `expire_at`, in milliseconds since the epoch, or -1 for no expiry;
- `mem`, an estimate of the bytes it uses;
- `lru`, an iterator into the LRU list.

**Expiry has two sides:**

- **Lazy:** every read checks `expire_at`. An expired key behaves as missing and is deleted on the spot.
- **Active:** `active_expire_cycle()` samples keys that have a TTL every 100 ms and deletes the expired ones. If many in the sample were expired, it repeats; once at most 25% were, it stops. That's the same heuristic Redis uses. Without it, keys that nobody reads would keep their memory forever.

**LRU eviction in O(1):** `lru_` is a `std::list` of keys, with the most recently used at the front. Every access splices that key's node to the front, which costs O(1) because the entry keeps its own iterator. When memory goes over `maxmemory`, we pop keys off the back until we're under the limit. With `noeviction`, write commands get an `OOM` error instead.

## 5. Persistence: `src/persistence.cpp`

There are two complementary methods, both used by real Redis:

**AOF (append-only file):** every write command is appended in RESP format. On startup the file is **replayed**: parsed and executed like normal commands. The `--appendfsync` option sets the durability trade-off:

| Policy | What can be lost on power failure | Speed |
|---|---|---|
| `always` | nothing | slowest (an fsync on every write batch) |
| `everysec` | at most about 1 second | the usual default |
| `no` | whatever the OS hasn't flushed yet | fastest |

**A torn last command:** if the server dies in the middle of a write, the file ends with half a command. The loader keeps everything before it and reports `truncated`. Throwing away the whole file would be the wrong choice.

**Snapshots (`SAVE` / `BGSAVE`):** the whole keyspace is written as a compact list of commands to `dump.kvs.tmp`, fsynced, then **renamed** over `dump.kvs`. `rename()` is atomic, so a crash never leaves a half-written snapshot behind.

**`BGSAVE` uses `fork()`.** The child process gets a *copy-on-write* image of memory at that instant, writes the snapshot and exits. The parent keeps serving clients. Memory pages are only copied when the parent changes them.

**`REWRITEAOF`** compacts the log. After a million `INCR counter`, the AOF holds a million lines, but a single `SET counter 1000000` says the same thing.

## 6. Tests: `tests/`

- `mini_test.hpp` is a tiny framework of its own, with `TEST`, `CHECK` and `CHECK_EQ`.
- `test_all.cpp` covers the parser (split packets, inline, malformed input), every data type, expiry, eviction, AOF replay and truncation, snapshots, `BGSAVE`, AOF rewrite, and **end-to-end** tests. Those start a real server on a free port and talk to it over TCP: pipelining 10,000 commands, concurrent clients, an 8 MB value, pub/sub, and protocol errors.
- `redis_cli_compat.sh` drives the server with the official `redis-cli`, and then restarts the server to check that the data came back from the AOF.
- There's also a sanitizer build (`-DKV_SANITIZE=ON`), which catches memory errors and undefined behaviour while the tests run.

## 7. The benchmark: `apps/kv_bench.cpp`

It opens N connections. Each client sends its requests, optionally pipelined, and records each round-trip time. It then reports throughput and the p50, p99 and max latencies.

Why p99 and not just the average? Users feel the slow requests. A system averaging 0.3 ms with a p99 of 50 ms feels broken to 1 user in 100.

## Interview talking points

- **"Why single-threaded?"** No locks, every command is atomic, and it gives cache-friendly, predictable latency. The bottleneck of a key-value server is usually the network and syscalls, not the CPU. Redis made the same choice. To scale, you run several instances, or add I/O threads for reading and writing.
- **"How do you handle many clients without a thread each?"** Non-blocking sockets plus `epoll`. The kernel tells us which sockets are ready, so one thread can serve thousands of connections.
- **"What does TCP being a stream mean for your parser?"** Messages can be split or merged, so the parser must be incremental. It keeps partial input, and when given a full buffer it runs every complete command (pipelining).
- **"How do you make sure data survives a crash?"** An AOF with a chosen fsync policy, replay on boot that tolerates a torn last command, and snapshots made with write-temp, fsync, then atomic rename.
- **"How does BGSAVE not block the server?"** `fork()` with copy-on-write. The child writes a frozen view while the parent keeps changing its own copy.
- **"How is LRU O(1)?"** A hash map points into a doubly linked list. Moving a node or popping the tail never needs a search.
- **"What was hard?"** Ordering durability against replies (the AOF before replies), back-pressure for large replies, and making a replay match exactly, by logging `DEL` for keys that expired or were evicted.
- **"What would you add next?"** RESP3, sets and sorted sets (a skip list), `MULTI/EXEC` transactions, replication through a stream of the AOF, and I/O threads.
