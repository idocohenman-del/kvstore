#!/usr/bin/env bash
# Compatibility check: start kvstore-server and drive it with the official redis-cli.
# Usage: tests/redis_cli_compat.sh <path-to-kvstore-server> <path-to-redis-cli>
set -euo pipefail
SERVER="$1"; CLI="$2"
PORT=$(( 20000 + RANDOM % 20000 ))
DIR=$(mktemp -d)
"$SERVER" --port "$PORT" --dir "$DIR" --appendonly yes >"$DIR/server.log" 2>&1 &
PID=$!
cleanup() { kill "$PID" 2>/dev/null || true; wait "$PID" 2>/dev/null || true; rm -rf "$DIR"; }
trap cleanup EXIT

for _ in $(seq 50); do "$CLI" -p "$PORT" PING >/dev/null 2>&1 && break; sleep 0.1; done

fail=0
expect() {  # expect <expected-output> <command...>
  local want="$1"; shift
  local got; got=$("$CLI" -p "$PORT" "$@" 2>&1)
  if [[ "$got" == "$want" ]]; then echo "ok   $* -> $got"
  else echo "FAIL $* -> got '$got', want '$want'"; fail=1; fi
}

expect "PONG"            PING
expect "OK"              SET greeting "hello world"
expect "hello world"     GET greeting
expect "1"               INCR visits
expect "11"              INCRBY visits 10
expect "OK"              SET temp 1 EX 100
expect "100"             TTL temp
expect "3"               RPUSH queue a b c
expect $'a\nb\nc'        LRANGE queue 0 -1
expect "a"               LPOP queue
expect "2"               HSET user:1 name Ido lang cpp
expect "cpp"             HGET user:1 lang
expect "1"               DEL greeting
expect "0"               EXISTS greeting
expect ""                GET greeting   # redis-cli prints nil as an empty line when piped

# Pipelining: 1000 commands in one connection.
got=$(for i in $(seq 1000); do echo "INCR piped"; done | "$CLI" -p "$PORT" | tail -1)
if [[ "$got" == "1000" ]]; then echo "ok   1000 pipelined INCRs -> $got"; else echo "FAIL pipelining -> $got"; fail=1; fi

# Persistence: restart the server and read the data back from the append-only file.
kill "$PID"; wait "$PID" 2>/dev/null || true
"$SERVER" --port "$PORT" --dir "$DIR" --appendonly yes >>"$DIR/server.log" 2>&1 &
PID=$!
for _ in $(seq 50); do "$CLI" -p "$PORT" PING >/dev/null 2>&1 && break; sleep 0.1; done
expect "11"              GET visits
expect "1000"            GET piped
expect "cpp"             HGET user:1 lang

exit $fail
