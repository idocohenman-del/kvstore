// RESP2 — the REdis Serialization Protocol.
//
// Clients send commands as an array of bulk strings:
//     *3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n
// or, for humans typing into telnet, as a plain "inline" line:
//     SET key value\r\n
//
// The server answers with one of five types:
//     +OK\r\n            simple string
//     -ERR message\r\n   error
//     :42\r\n            integer
//     $5\r\nhello\r\n    bulk string ($-1\r\n is "null")
//     *2\r\n...          array of any of the above (*-1\r\n is a null array)
//
// TCP is a byte stream, so a command can arrive split across many reads, or
// many commands can arrive in one read (pipelining). The parser therefore
// never assumes it has a whole message: it returns Incomplete and the caller
// simply waits for more bytes.
#pragma once

#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

namespace kv::resp {

enum class ParseStatus { Ok, Incomplete, Error };

struct ParseResult {
    ParseStatus status = ParseStatus::Incomplete;
    std::size_t consumed = 0;  // bytes used by the parsed message (when Ok)
    std::string error;         // protocol error text (when Error)
};

// Limits that protect the server from absurd or malicious input.
constexpr std::size_t kMaxInlineLength = 64 * 1024;
constexpr long long kMaxBulkLength = 512LL * 1024 * 1024;  // same as Redis
constexpr long long kMaxArrayLength = 1024 * 1024;

// Parse ONE client request from the start of `buf`. On Ok, `argv` holds the
// command and its arguments (it may be empty for a blank inline line).
ParseResult parse_request(std::string_view buf, std::vector<std::string>& argv);

// ---- encoders: append a reply to `out` -------------------------------------
void simple(std::string& out, std::string_view s);
void error(std::string& out, std::string_view s);
void integer(std::string& out, long long v);
void bulk(std::string& out, std::string_view s);
void null_bulk(std::string& out);
void array_header(std::string& out, std::size_t n);
void null_array(std::string& out);

// Encode a command (argv) as a RESP array of bulk strings. Used by clients,
// the benchmark, and the append-only file.
std::string encode_command(const std::vector<std::string>& argv);

// ---- reply parsing (clients, tests, benchmark) -----------------------------
struct Value {
    enum class Type { Simple, Error, Integer, Bulk, Null, Array, NullArray };
    Type type = Type::Null;
    std::string str;            // Simple, Error, Bulk
    long long integer = 0;      // Integer
    std::vector<Value> elems;   // Array
};

ParseResult parse_reply(std::string_view buf, Value& out);

// Strict decimal integer parsing ("12", "-7"); rejects "+1", " 1", "1x", "".
bool parse_int(std::string_view s, long long& out);

}  // namespace kv::resp
