file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(nexusflow_thread_pool ${SRC_FILES})
target_link_libraries(nexusflow_thread_pool PRIVATE nexusflow)
nexusflow_enable_warnings(nexusflow_thread_pool)
