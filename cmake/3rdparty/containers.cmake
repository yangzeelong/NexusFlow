# Containers (MIT, header-only, C++14): typed command-line parsing for the
# benchmark harness. Pinned by commit.
#
# The project's own CMake is run so its per-component targets exist; the harness
# links `Containers::cli` (the narrow target for `containers/cli/*.hpp`).
#
# Two of its options are unprefixed and would otherwise read NexusFlow's cache
# values: with WITH_TESTING/WITH_BENCHMARK ON it would add its own tests and
# benchmarks and pull googletest/googlebenchmark a second time. They are shadowed
# with normal variables for the duration of the call (CMP0077 makes option()
# honour them) and removed right after, so NexusFlow's own values are untouched.
include(FetchContent)

FetchContent_Declare(
    containers
    GIT_REPOSITORY https://github.com/yangzeelong/Containers.git
    GIT_TAG        27ddcd2
)

set(WITH_TESTING OFF)
set(WITH_BENCHMARK OFF)
FetchContent_GetProperties(containers)
if(NOT containers_POPULATED)
    FetchContent_Populate(containers)
endif()
add_subdirectory("${containers_SOURCE_DIR}" "${containers_BINARY_DIR}" EXCLUDE_FROM_ALL)
unset(WITH_TESTING)
unset(WITH_BENCHMARK)
