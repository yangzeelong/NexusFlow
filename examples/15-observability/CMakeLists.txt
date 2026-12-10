file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(nexusflow_observability ${SRC_FILES})
target_link_libraries(nexusflow_observability PRIVATE nexusflow)
nexusflow_enable_warnings(nexusflow_observability)
