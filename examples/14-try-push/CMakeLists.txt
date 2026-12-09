file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(nexusflow_try_push ${SRC_FILES})
target_link_libraries(nexusflow_try_push PRIVATE nexusflow)
nexusflow_enable_warnings(nexusflow_try_push)
