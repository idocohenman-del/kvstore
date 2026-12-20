cmake_minimum_required(VERSION 3.16)
project(kvstore VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

option(KV_SANITIZE "Build with AddressSanitizer + UndefinedBehaviorSanitizer" OFF)

add_compile_options(-Wall -Wextra -Wpedantic)
if(KV_SANITIZE)
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
  add_link_options(-fsanitize=address,undefined)
endif()

find_package(Threads REQUIRED)

add_library(kvcore
  src/resp.cpp
  src/store.cpp
  src/persistence.cpp
  src/engine.cpp
  src/server.cpp)
target_include_directories(kvcore PUBLIC include)
target_link_libraries(kvcore PUBLIC Threads::Threads)

add_executable(kvstore-server apps/kvstore_server.cpp)
target_link_libraries(kvstore-server PRIVATE kvcore)

add_executable(kv-bench apps/kv_bench.cpp)
target_link_libraries(kv-bench PRIVATE kvcore)

enable_testing()
add_executable(unit_tests tests/test_all.cpp)
target_link_libraries(unit_tests PRIVATE kvcore)
add_test(NAME unit_tests COMMAND unit_tests)

# Talk to the server with the real redis-cli, if it is installed.
find_program(REDIS_CLI redis-cli)
if(REDIS_CLI)
  add_test(NAME redis_cli_compat
           COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/tests/redis_cli_compat.sh $<TARGET_FILE:kvstore-server> ${REDIS_CLI})
endif()
