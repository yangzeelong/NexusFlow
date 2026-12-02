# Every unit test lives directly in tests/test/ (see AGENTS.md). The glob picks
# up a new *Test.cpp without touching this file.
file(GLOB_RECURSE CUR_TEST_SOURCES CONFIGURE_DEPENDS "**Test.cpp")

if(NOT CUR_TEST_SOURCES)
    message(WARNING "No test sources found in tests/test – will not build unit tests.")
    return()
endif()

add_executable(csflow_tests gtest_main.cpp ${CUR_TEST_SOURCES})
# Some tests exercise framework internals (src/...) through plain includes such as
# "base/Graph.hpp", so add the src root to the include path.
target_include_directories(csflow_tests PRIVATE ${PROJECT_SOURCE_DIR}/src)
csflow_enable_warnings(csflow_tests)

target_link_libraries(csflow_tests PRIVATE csflow GTest::gtest)

add_test(NAME csflow_tests COMMAND csflow_tests)
