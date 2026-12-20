# KVStore

![C++17](https://img.shields.io/badge/C%2B%2B-17-blue) ![Linux](https://img.shields.io/badge/platform-Linux-lightgrey) ![epoll](https://img.shields.io/badge/I%2FO-epoll-green) ![tests](https://img.shields.io/badge/tests-38%20unit%20%2B%20redis--cli-brightgreen) ![license](https://img.shields.io/badge/license-MIT-yellow)

**A Redis-compatible in-memory database, written from scratch in modern C++17.**

![KVStore answering the official redis-cli, with redis-benchmark results](docs/kvstore.png)

KVStore speaks the real Redis wire protocol (RESP2), so the official `redis-cli` and `redis-benchmark` talk to it directly. One epoll event loop serves many clients at once, with pipelining, key expiry, lists, hashes, publish/subscribe, an append-only log plus snapshots for durability, and LRU eviction under a memory limit.

```
$ ./kvstore-server --port 6391 --appendonly yes
append-only file enabled (./appendonly.aof, fsync everysec)
kvstore ready on 127.0.0.1:6391 (epoll event loop, maxmemory 0, policy noeviction)
```

## Highlights

- **Wire-compatible with Redis.** It has an incremental RESP2 parser that handles commands split across TCP packets, and the official tools work unchanged (see the session and benchmarks below).
- **Event-driven networking.** Non-blocking sockets, `epoll`, `TCP_NODELAY`, pipelining, back-pressure through `EPOLLOUT` for large replies, and a guard against oversized query buffers.
- **Data model.** Strings, integer counters, lists and hashes, with `EX/PX/NX/XX/KEEPTTL` options on `SET`.
- **Expiry.** Lazy (checked on access) plus active (a background sampler every 100 ms, the same approach Redis uses).
- **Durability.** An append-only file with `always / everysec / no` fsync, replay on restart, recovery from a half-written last command, `SAVE`, a forked `BGSAVE` snapshot (copy-on-write) and `REWRITEAOF` compaction.
- **Memory limit.** `--maxmemory` with an `allkeys-lru` eviction policy.
- **Pub/Sub.** `SUBSCRIBE`, `UNSUBSCRIBE` and `PUBLISH` across connections.
- **Tested.** 38 unit and end-to-end tests, a redis-cli compatibility test, zero warnings with `-Wall -Wextra -Wpedantic`, and clean under AddressSanitizer and UBSan.

## Architecture

```mermaid
flowchart LR
    C1[redis-cli] -->|RESP over TCP| S
    C2[your app] -->|RESP over TCP| S
    C3[kv-bench] -->|RESP over TCP| S
    subgraph kvstore-server
      S[Server<br/>epoll event loop<br/>non-blocking sockets] -->|bytes| R[RESP parser<br/>incremental, pipelining]
      R -->|argv| E[Engine<br/>command table,<br/>pub/sub, INFO, cron]
      E --> ST[Store<br/>hash map + LRU list<br/>+ expiry index]
      E -->|write commands| A[AOF writer<br/>fsync policy]
      E -->|SAVE / BGSAVE fork| SN[Snapshot<br/>atomic rename]
    end
    A --> D[(appendonly.aof)]
    SN --> D2[(dump.kvs)]
```

| Layer | File | Responsibility |
|---|---|---|
| Server | `src/server.cpp` | Accepts connections, reads and writes sockets with epoll, flushes replies after each loop iteration |
| Protocol | `src/resp.cpp` | Parses requests (multibulk and inline), encodes replies, handles partial input |
| Engine | `src/engine.cpp` | Command dispatch and arity checks, pub/sub, `INFO`, persistence hooks, the 100 ms cron (active expiry, fsync, `BGSAVE` reaping) |
| Store | `src/store.cpp` | The keyspace: `std::unordered_map` plus an LRU list, expiry index, memory accounting and eviction |
| Persistence | `src/persistence.cpp` | AOF append and fsync, file replay with truncation recovery, snapshot writer |

## Supported commands

| Group | Commands |
|---|---|
| Connection | `PING` `ECHO` `QUIT` `SELECT 0` `CLIENT SETNAME/GETNAME` `COMMAND COUNT` |
| Strings | `SET` (`EX` `PX` `EXAT` `PXAT` `NX` `XX` `KEEPTTL`) `GET` `MSET` `MGET` `INCR` `DECR` `INCRBY` `DECRBY` |
| Keys | `DEL` `EXISTS` `TYPE` `KEYS pattern` `DBSIZE` `FLUSHDB` `FLUSHALL` |
| Expiry | `EXPIRE` `PEXPIRE` `EXPIREAT` `PEXPIREAT` `TTL` `PTTL` `PERSIST` |
| Lists | `LPUSH` `RPUSH` `LPOP` `RPOP` `LRANGE` `LLEN` |
| Hashes | `HSET` `HGET` `HDEL` `HGETALL` `HLEN` |
| Pub/Sub | `SUBSCRIBE` `UNSUBSCRIBE` `PUBLISH` |
| Server | `INFO` `CONFIG GET` `SAVE` `BGSAVE` `LASTSAVE` `REWRITEAOF` |

## Build, run, test

Requirements: Linux, a C++17 compiler and CMake 3.16 or later. There are no other dependencies.

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j

# run the server
./build/kvstore-server --port 6380 --appendonly yes --maxmemory 100mb --maxmemory-policy allkeys-lru

# tests (the unit tests, plus the redis-cli compatibility test when redis-cli is installed)
cd build && ctest --output-on-failure

# sanitizer build
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DKV_SANITIZE=ON && cmake --build build-asan -j && ./build-asan/unit_tests
```

### A real session with the official `redis-cli`

```
127.0.0.1:6391> SET user:42 Ido EX 3600
OK
127.0.0.1:6391> TTL user:42
3600
127.0.0.1:6391> INCR page:views
1
127.0.0.1:6391> RPUSH jobs build test deploy
3
127.0.0.1:6391> LRANGE jobs 0 -1
build
test
deploy
127.0.0.1:6391> HSET profile lang cpp role engineer
2
127.0.0.1:6391> HGETALL profile
lang
cpp
role
engineer
127.0.0.1:6391> KEYS user:*
user:42
127.0.0.1:6391> TYPE jobs
list
127.0.0.1:6391> INFO keyspace
# Keyspace
db0:keys=4,expires=1
```

### Tests

```
[ PASS ] engine_pubsub_delivers_messages
[ PASS ] aof_replay_restores_everything
[ PASS ] aof_survives_truncated_last_command
[ PASS ] aof_logs_expired_and_evicted_keys_as_del
[ PASS ] snapshot_save_and_load
[ PASS ] bgsave_forks_and_writes_snapshot
[ PASS ] rewrite_aof_compacts_the_log
[ PASS ] e2e_tcp_round_trip
[ PASS ] e2e_pipelining_10000_commands_in_one_write
[ PASS ] e2e_concurrent_clients_increment_atomically
[ PASS ] e2e_large_value_streams_through_partial_writes
[ PASS ] e2e_pubsub_over_tcp
[ PASS ] e2e_protocol_error_closes_connection

38 tests, 0 failed
```

The full suite covers the RESP parser (split packets, inline commands, malformed input), every data type, `SET` options, lazy and active expiry, LRU eviction, AOF replay and recovery, snapshots, `BGSAVE`, AOF rewrite, and end-to-end TCP tests: pipelining 10,000 commands, concurrent clients, an 8 MiB value through partial writes, pub/sub, and protocol errors. `tests/redis_cli_compat.sh` drives the server with the real `redis-cli`, including 1,000 pipelined commands and a restart that reloads data from the AOF.

## Benchmarks

These are real runs on a 2-core Linux VM, with the benchmark client and the server sharing the same two cores. Values are 64 bytes and the keyspace is 100,000 keys.

**`kv-bench`** (included), 50 concurrent clients:

| Command | No pipelining | p50 / p99 latency | Pipeline of 16 |
|---|---|---|---|
| SET | 96,565 ops/s | 0.40 / 2.23 ms | 436,498 ops/s |
| GET | 110,513 ops/s | 0.40 / 1.08 ms | 502,401 ops/s |
| INCR | 117,756 ops/s | 0.35 / 1.15 ms | 1,224,976 ops/s |
| LPUSH | 101,386 ops/s | 0.38 / 1.79 ms | |
| HSET | 102,082 ops/s | 0.40 / 1.40 ms | |

**The official `redis-benchmark`** against KVStore (`-c 50 -n 200000`):

```
SET:   123001.23 requests per second, p50=0.231 msec
GET:   127388.53 requests per second, p50=0.223 msec
INCR:  142551.67 requests per second, p50=0.199 msec
LPUSH: 134499.00 requests per second, p50=0.207 msec
```

Pipelining is where the event-loop design pays off: the server parses every complete command already in the buffer and answers them all in a single write.

## Design decisions

- **A single-threaded event loop, like Redis.** Every command runs to completion on one thread, so there are no locks and every command is atomic by construction. Concurrency comes from never blocking on I/O.
- **Replies are written after the AOF.** Each loop iteration first appends that iteration's write commands to the AOF, then flushes replies. So a client never sees `OK` for a write that wasn't handed to the log.
- **LRU in O(1).** A doubly linked list of keys, with each map entry storing its own list iterator. A hit splices the key to the front, and eviction pops from the back.
- **Two-sided expiry.** Lazy checks keep reads correct, and the active sampler reclaims memory from keys nobody reads again.
- **Crash-tolerant files.** Snapshots are written to a temp file, fsynced and renamed atomically. An AOF with a torn last command is replayed up to the last complete command.
- **`BGSAVE` with `fork()`.** The child process gets a copy-on-write image of the keyspace, so the server keeps serving while the snapshot is written.

## Honest scope

KVStore is a learning project, not a Redis replacement. It implements a subset of commands (no sets, sorted sets, streams, transactions, Lua, ACLs or clustering), one database (`SELECT 0` only), RESP2 only (no RESP3), and IPv4 listening. Memory accounting is an estimate of the data size, not the allocator's real usage.

## Learning

New to the code? [LEARN.md](LEARN.md) walks through every part, from the first byte on the socket to the AOF on disk, with interview talking points.

## License

MIT, see [LICENSE](LICENSE).

## Author

**Ido Cohen**, B.Sc. Computer Science, College of Law and Business (CLB) · [GitHub](https://github.com/idocohenman-del) · [LinkedIn](https://linkedin.com/in/ido-cohen220)
