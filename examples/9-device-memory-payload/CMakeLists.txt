file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(nexusflow_device_memory_payload ${SRC_FILES})
target_link_libraries(nexusflow_device_memory_payload PRIVATE nexusflow)
nexusflow_enable_warnings(nexusflow_device_memory_payload)
