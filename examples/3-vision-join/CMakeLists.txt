file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(nexusflow_vision_join ${SRC_FILES})
target_link_libraries(nexusflow_vision_join PRIVATE nexusflow)
nexusflow_enable_warnings(nexusflow_vision_join)
