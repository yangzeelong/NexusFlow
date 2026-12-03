file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(nexusflow_lifecycle_hooks ${SRC_FILES})
target_link_libraries(nexusflow_lifecycle_hooks PRIVATE nexusflow)
nexusflow_enable_warnings(nexusflow_lifecycle_hooks)
