// Glob-style pattern matching for the KEYS command, with the same rules as Redis:
//   *       any sequence of characters (including none)
//   ?       exactly one character
//   [abc]   one of a, b, c      [^abc] none of them      [a-z] a range
//   \x      the literal character x
#pragma once

#include <string_view>

namespace kv {

inline bool glob_match(std::string_view pat, std::string_view str) {
    std::size_t p = 0, s = 0;
    // Remember the last '*' so we can backtrack: classic linear-time wildcard match.
    std::size_t star_p = std::string_view::npos, star_s = 0;

    while (s < str.size()) {
        if (p < pat.size()) {
            const char c = pat[p];
            if (c == '*') {
                star_p = p++;
                star_s = s;
                continue;
            }
            if (c == '?') {
                ++p;
                ++s;
                continue;
            }
            if (c == '[') {
                std::size_t q = p + 1;
                bool negate = false;
                if (q < pat.size() && pat[q] == '^') {
                    negate = true;
                    ++q;
                }
                bool matched = false;
                bool closed = false;
                while (q < pat.size()) {
                    if (pat[q] == ']') {
                        closed = true;
                        break;
                    }
                    if (pat[q] == '\\' && q + 1 < pat.size()) {
                        if (pat[q + 1] == str[s]) matched = true;
                        q += 2;
                    } else if (q + 2 < pat.size() && pat[q + 1] == '-' && pat[q + 2] != ']') {
                        char lo = pat[q], hi = pat[q + 2];
                        if (lo > hi) std::swap(lo, hi);
                        if (str[s] >= lo && str[s] <= hi) matched = true;
                        q += 3;
                    } else {
                        if (pat[q] == str[s]) matched = true;
                        ++q;
                    }
                }
                if (closed && matched != negate) {
                    p = q + 1;
                    ++s;
                    continue;
                }
                // fall through to backtracking
            } else {
                char lit = c;
                std::size_t adv = 1;
                if (c == '\\' && p + 1 < pat.size()) {
                    lit = pat[p + 1];
                    adv = 2;
                }
                if (lit == str[s]) {
                    p += adv;
                    ++s;
                    continue;
                }
            }
        }
        // Mismatch: let the last '*' swallow one more character, or fail.
        if (star_p == std::string_view::npos) return false;
        p = star_p + 1;
        s = ++star_s;
    }
    while (p < pat.size() && pat[p] == '*') ++p;
    return p == pat.size();
}

}  // namespace kv
