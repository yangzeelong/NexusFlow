# Google Benchmark 1.8.0, vendored under vendor/benchmark (Apache-2.0).
# Its own tests and install rules stay off; only benchmark::benchmark is used.
#
# benchmark's cmake_minimum_required is 3.10, so CMP0077 would default to OLD
# inside its scope and option() would ignore normal variables. Setting the
# default policy keeps these switches as normal variables instead of forcing
# cache entries into the project.
set(CMAKE_POLICY_DEFAULT_CMP0077 NEW)
set(BENCHMARK_ENABLE_TESTING OFF)
set(BENCHMARK_ENABLE_GTEST_TESTS OFF)
set(BENCHMARK_ENABLE_INSTALL OFF)

add_subdirectory(
    "${PROJECT_SOURCE_DIR}/vendor/benchmark"
    "${PROJECT_BINARY_DIR}/vendor/benchmark"
    EXCLUDE_FROM_ALL
)
