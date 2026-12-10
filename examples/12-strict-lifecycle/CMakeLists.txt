file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(nexusflow_strict_lifecycle ${SRC_FILES})
target_link_libraries(nexusflow_strict_lifecycle PRIVATE nexusflow)
nexusflow_enable_warnings(nexusflow_strict_lifecycle)
