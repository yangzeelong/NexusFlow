# Unit tests are grouped by domain under tests/test/<area>/. The glob picks up a
# new *Test.cpp without touching this file.
file(GLOB_RECURSE CUR_TEST_SOURCES CONFIGURE_DEPENDS "**Test.cpp")

if(NOT CUR_TEST_SOURCES)
    message(WARNING "No test sources found in tests/test – will not build unit tests.")
    return()
endif()

add_executable(nexusflow_tests gtest_main.cpp ${CUR_TEST_SOURCES})
# Some tests exercise framework internals (src/...) and the comparison harness's
# pacing header through plain includes such as "base/Graph.hpp" or
# "PacingCore.hpp", so add both roots to the include path.
target_include_directories(nexusflow_tests PRIVATE
    ${PROJECT_SOURCE_DIR}/src
    ${PROJECT_SOURCE_DIR}/benchmarks/comparison)
nexusflow_enable_warnings(nexusflow_tests)

target_link_libraries(nexusflow_tests PRIVATE nexusflow GTest::gtest)

add_test(NAME nexusflow_tests COMMAND nexusflow_tests)

# CMake-side SemVer validation; shares cmake/ReleaseVersion.cmake with the
# configure step so the regex cannot drift from the one used at build time.
add_test(NAME release_version_validation
         COMMAND ${CMAKE_COMMAND} -DREPO_ROOT=${PROJECT_SOURCE_DIR}
                 -P ${PROJECT_SOURCE_DIR}/tools/test_release_version.cmake)
