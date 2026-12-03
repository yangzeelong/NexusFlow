file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(nexusflow_passive_source_metrics ${SRC_FILES})
target_link_libraries(nexusflow_passive_source_metrics PRIVATE nexusflow)
nexusflow_enable_warnings(nexusflow_passive_source_metrics)
