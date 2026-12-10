# Google Benchmark 1.8.0, vendored under vendor/benchmark (Apache-2.0).
# Its own tests and install rules stay off; only benchmark::benchmark is used.
#
# These are normal variables, not cache entries: benchmark's
# cmake_minimum_required(VERSION 3.10...3.22) sets CMP0077 to NEW, so option()
# honours them without leaking third-party switches into the project cache.
set(BENCHMARK_ENABLE_TESTING OFF)
set(BENCHMARK_ENABLE_GTEST_TESTS OFF)
set(BENCHMARK_ENABLE_INSTALL OFF)

add_subdirectory(
    "${NEXUSFLOW_ROOT_DIR}/vendor/benchmark"
    "${PROJECT_BINARY_DIR}/vendor/benchmark"
    EXCLUDE_FROM_ALL
)
