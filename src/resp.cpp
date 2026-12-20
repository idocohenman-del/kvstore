#include "kv/resp.hpp"

#include <cctype>
#include <climits>

namespace kv::resp {

bool parse_int(std::string_view s, long long& out) {
    if (s.empty() || s.size() > 20) return false;
    std::size_t i = 0;
    bool neg = false;
    if (s[0] == '-') {
        neg = true;
        i = 1;
        if (s.size() == 1) return false;
    }
    unsigned long long v = 0;
    for (; i < s.size(); ++i) {
        const char c = s[i];
        if (c < '0' || c > '9') return false;
        const unsigned d = static_cast<unsigned>(c - '0');
        // Overflow check before multiplying.
        if (v > (static_cast<unsigned long long>(LLONG_MAX) + (neg ? 1ULL : 0ULL) - d) / 10ULL) return false;
        v = v * 10 + d;
    }
    if (neg) {
        out = (v == static_cast<unsigned long long>(LLONG_MAX) + 1ULL) ? LLONG_MIN : -static_cast<long long>(v);
    } else {
        out = static_cast<long long>(v);
    }
    return true;
}

namespace {

// Find "\r\n" starting at `from`. Returns npos if not found yet.
std::size_t find_crlf(std::string_view buf, std::size_t from) {
    for (std::size_t i = from; i + 1 < buf.size(); ++i) {
        if (buf[i] == '\r' && buf[i + 1] == '\n') return i;
    }
    return std::string_view::npos;
}

ParseResult make_error(std::string msg) {
    ParseResult r;
    r.status = ParseStatus::Error;
    r.error = std::move(msg);
    return r;
}

ParseResult make_ok(std::size_t consumed) {
    ParseResult r;
    r.status = ParseStatus::Ok;
    r.consumed = consumed;
    return r;
}

// Read "<prefix><integer>\r\n" at `pos`. Sets `value` and moves `pos` past CRLF.
ParseStatus read_length_line(std::string_view buf, std::size_t& pos, long long& value, std::string& err) {
    const std::size_t end = find_crlf(buf, pos + 1);
    if (end == std::string_view::npos) {
        if (buf.size() - pos > 64) {
            err = "length line too long";
            return ParseStatus::Error;
        }
        return ParseStatus::Incomplete;
    }
    if (!parse_int(buf.substr(pos + 1, end - pos - 1), value)) {
        err = "invalid length";
        return ParseStatus::Error;
    }
    pos = end + 2;
    return ParseStatus::Ok;
}

// Split an inline command on spaces, honouring simple "double quotes".
bool split_inline(std::string_view line, std::vector<std::string>& argv) {
    std::size_t i = 0;
    while (i < line.size()) {
        while (i < line.size() && (line[i] == ' ' || line[i] == '\t')) ++i;
        if (i >= line.size()) break;
        std::string arg;
        if (line[i] == '"') {
            ++i;
            bool closed = false;
            while (i < line.size()) {
                if (line[i] == '\\' && i + 1 < line.size()) {
                    arg.push_back(line[i + 1]);
                    i += 2;
                } else if (line[i] == '"') {
                    closed = true;
                    ++i;
                    break;
                } else {
                    arg.push_back(line[i++]);
                }
            }
            if (!closed) return false;
        } else {
            while (i < line.size() && line[i] != ' ' && line[i] != '\t') arg.push_back(line[i++]);
        }
        argv.push_back(std::move(arg));
    }
    return true;
}

}  // namespace

ParseResult parse_request(std::string_view buf, std::vector<std::string>& argv) {
    argv.clear();
    if (buf.empty()) return {};

    if (buf[0] != '*') {
        // Inline command: one line of text.
        const std::size_t nl = buf.find('\n');
        if (nl == std::string_view::npos) {
            if (buf.size() > kMaxInlineLength) return make_error("Protocol error: too big inline request");
            return {};
        }
        std::string_view line = buf.substr(0, nl);
        if (!line.empty() && line.back() == '\r') line.remove_suffix(1);
        if (!split_inline(line, argv)) return make_error("Protocol error: unbalanced quotes in request");
        return make_ok(nl + 1);
    }

    std::size_t pos = 0;
    long long count = 0;
    std::string err;
    ParseStatus st = read_length_line(buf, pos, count, err);
    if (st == ParseStatus::Incomplete) return {};
    if (st == ParseStatus::Error) return make_error("Protocol error: " + err);
    if (count > kMaxArrayLength) return make_error("Protocol error: invalid multibulk length");
    if (count <= 0) return make_ok(pos);  // "*0" or "*-1": empty request, ignored

    std::vector<std::string> args;
    args.reserve(static_cast<std::size_t>(count));
    for (long long i = 0; i < count; ++i) {
        if (pos >= buf.size()) return {};
        if (buf[pos] != '$') return make_error("Protocol error: expected '$', got '" + std::string(1, buf[pos]) + "'");
        long long len = 0;
        st = read_length_line(buf, pos, len, err);
        if (st == ParseStatus::Incomplete) return {};
        if (st == ParseStatus::Error) return make_error("Protocol error: " + err);
        if (len < 0 || len > kMaxBulkLength) return make_error("Protocol error: invalid bulk length");
        const std::size_t ulen = static_cast<std::size_t>(len);
        if (buf.size() < pos + ulen + 2) return {};  // payload not fully here yet
        if (buf[pos + ulen] != '\r' || buf[pos + ulen + 1] != '\n') {
            return make_error("Protocol error: bulk string not terminated by CRLF");
        }
        args.emplace_back(buf.substr(pos, ulen));
        pos += ulen + 2;
    }
    argv = std::move(args);
    return make_ok(pos);
}

// ---- encoders --------------------------------------------------------------

void simple(std::string& out, std::string_view s) {
    out.push_back('+');
    out.append(s);
    out.append("\r\n");
}

void error(std::string& out, std::string_view s) {
    out.push_back('-');
    out.append(s);
    out.append("\r\n");
}

void integer(std::string& out, long long v) {
    out.push_back(':');
    out.append(std::to_string(v));
    out.append("\r\n");
}

void bulk(std::string& out, std::string_view s) {
    out.push_back('$');
    out.append(std::to_string(s.size()));
    out.append("\r\n");
    out.append(s);
    out.append("\r\n");
}

void null_bulk(std::string& out) { out.append("$-1\r\n"); }

void array_header(std::string& out, std::size_t n) {
    out.push_back('*');
    out.append(std::to_string(n));
    out.append("\r\n");
}

void null_array(std::string& out) { out.append("*-1\r\n"); }

std::string encode_command(const std::vector<std::string>& argv) {
    std::string out;
    array_header(out, argv.size());
    for (const auto& a : argv) bulk(out, a);
    return out;
}

// ---- reply parsing ---------------------------------------------------------

namespace {

ParseResult parse_value(std::string_view buf, std::size_t pos, Value& out, int depth) {
    if (depth > 32) return make_error("reply nested too deeply");
    if (pos >= buf.size()) return {};
    const char type = buf[pos];
    const std::size_t end = find_crlf(buf, pos + 1);
    if (end == std::string_view::npos) return {};
    const std::string_view line = buf.substr(pos + 1, end - pos - 1);
    const std::size_t after = end + 2;

    switch (type) {
        case '+':
            out.type = Value::Type::Simple;
            out.str.assign(line);
            return make_ok(after);
        case '-':
            out.type = Value::Type::Error;
            out.str.assign(line);
            return make_ok(after);
        case ':': {
            out.type = Value::Type::Integer;
            if (!parse_int(line, out.integer)) return make_error("invalid integer reply");
            return make_ok(after);
        }
        case '$': {
            long long len = 0;
            if (!parse_int(line, len)) return make_error("invalid bulk length");
            if (len < 0) {
                out.type = Value::Type::Null;
                return make_ok(after);
            }
            const std::size_t ulen = static_cast<std::size_t>(len);
            if (buf.size() < after + ulen + 2) return {};
            out.type = Value::Type::Bulk;
            out.str.assign(buf.substr(after, ulen));
            return make_ok(after + ulen + 2);
        }
        case '*': {
            long long n = 0;
            if (!parse_int(line, n)) return make_error("invalid array length");
            if (n < 0) {
                out.type = Value::Type::NullArray;
                return make_ok(after);
            }
            out.type = Value::Type::Array;
            out.elems.clear();
            out.elems.resize(static_cast<std::size_t>(n));
            std::size_t p = after;
            for (auto& e : out.elems) {
                ParseResult r = parse_value(buf, p, e, depth + 1);
                if (r.status != ParseStatus::Ok) return r;
                p = r.consumed;
            }
            return make_ok(p);
        }
        default:
            return make_error(std::string("unknown reply type '") + type + "'");
    }
}

}  // namespace

ParseResult parse_reply(std::string_view buf, Value& out) {
    // parse_value returns an absolute position, which from offset 0 equals bytes consumed.
    return parse_value(buf, 0, out, 0);
}

}  // namespace kv::resp
