// A tiny unit-test framework (about 60 lines) so the project builds with no
// external dependencies. Usage mirrors GoogleTest:
//
//   TEST(addition_works) { CHECK_EQ(1 + 1, 2); }
//   int main() { return mini_test::run_all(); }
#pragma once

#include <cstdio>
#include <functional>
#include <sstream>
#include <string>
#include <vector>

namespace mini_test {

struct Case {
    const char* name;
    std::function<void()> fn;
};

inline std::vector<Case>& registry() {
    static std::vector<Case> cases;
    return cases;
}

inline int& failures() {
    static int n = 0;
    return n;
}

struct Registrar {
    Registrar(const char* name, std::function<void()> fn) { registry().push_back({name, std::move(fn)}); }
};

inline void report(const char* file, int line, const std::string& msg) {
    ++failures();
    std::printf("    %s:%d: %s\n", file, line, msg.c_str());
}

inline int run_all() {
    int failed_tests = 0;
    for (const auto& c : registry()) {
        const int before = failures();
        c.fn();
        const bool ok = failures() == before;
        if (!ok) ++failed_tests;
        std::printf("[ %s ] %s\n", ok ? "PASS" : "FAIL", c.name);
    }
    std::printf("\n%zu tests, %d failed\n", registry().size(), failed_tests);
    return failed_tests == 0 ? 0 : 1;
}

}  // namespace mini_test

#define TEST(name)                                                          \
    static void test_##name();                                              \
    static mini_test::Registrar registrar_##name(#name, test_##name);      \
    static void test_##name()

#define CHECK(cond)                                                                  \
    do {                                                                             \
        if (!(cond)) mini_test::report(__FILE__, __LINE__, "CHECK failed: " #cond);  \
    } while (0)

#define CHECK_EQ(a, b)                                                               \
    do {                                                                             \
        const auto va_ = (a);                                                        \
        const auto vb_ = (b);                                                        \
        if (!(va_ == vb_)) {                                                         \
            std::ostringstream os_;                                                  \
            os_ << "CHECK_EQ failed: " #a " == " #b " (" << va_ << " vs " << vb_ << ")"; \
            mini_test::report(__FILE__, __LINE__, os_.str());                        \
        }                                                                            \
    } while (0)
