# Google Benchmark 1.8.0, vendored under vendor/benchmark (Apache-2.0).
# Its own tests and install rules stay off; only benchmark::benchmark is used.
set(BENCHMARK_ENABLE_TESTING OFF CACHE BOOL "" FORCE)
set(BENCHMARK_ENABLE_GTEST_TESTS OFF CACHE BOOL "" FORCE)
set(BENCHMARK_ENABLE_INSTALL OFF CACHE BOOL "" FORCE)

add_subdirectory(
    "${PROJECT_SOURCE_DIR}/vendor/benchmark"
    "${PROJECT_BINARY_DIR}/vendor/benchmark"
    EXCLUDE_FROM_ALL
)
