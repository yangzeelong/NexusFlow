file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(nexusflow_restart_semantics ${SRC_FILES})
target_link_libraries(nexusflow_restart_semantics PRIVATE nexusflow)
nexusflow_enable_warnings(nexusflow_restart_semantics)
