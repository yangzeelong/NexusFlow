file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(nexusflow_payload_lifetime ${SRC_FILES})
target_link_libraries(nexusflow_payload_lifetime PRIVATE nexusflow)
nexusflow_enable_warnings(nexusflow_payload_lifetime)
