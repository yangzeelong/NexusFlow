file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(csflow_joined_pipeline ${SRC_FILES})
target_link_libraries(csflow_joined_pipeline PRIVATE csflow)
csflow_enable_warnings(csflow_joined_pipeline)
