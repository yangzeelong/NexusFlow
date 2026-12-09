file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(nexusflow_stop_token ${SRC_FILES})
target_link_libraries(nexusflow_stop_token PRIVATE nexusflow)
nexusflow_enable_warnings(nexusflow_stop_token)
