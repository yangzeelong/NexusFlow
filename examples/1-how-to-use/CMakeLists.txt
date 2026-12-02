file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS "**.cpp")
add_executable(csflow_how_to_use ${SRC_FILES})
target_link_libraries(csflow_how_to_use PRIVATE csflow)
csflow_enable_warnings(csflow_how_to_use)
