file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(nexusflow_basic_graph ${SRC_FILES})
target_link_libraries(nexusflow_basic_graph PRIVATE nexusflow)
nexusflow_enable_warnings(nexusflow_basic_graph)
