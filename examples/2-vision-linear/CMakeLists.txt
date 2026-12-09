file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(nexusflow_vision_linear ${SRC_FILES})
target_link_libraries(nexusflow_vision_linear PRIVATE nexusflow)
nexusflow_enable_warnings(nexusflow_vision_linear)
