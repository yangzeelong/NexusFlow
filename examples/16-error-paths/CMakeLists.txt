file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(nexusflow_error_paths ${SRC_FILES})
target_link_libraries(nexusflow_error_paths PRIVATE nexusflow)
nexusflow_enable_warnings(nexusflow_error_paths)
