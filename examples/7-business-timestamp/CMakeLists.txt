file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(nexusflow_business_timestamp ${SRC_FILES})
target_link_libraries(nexusflow_business_timestamp PRIVATE nexusflow)
nexusflow_enable_warnings(nexusflow_business_timestamp)
