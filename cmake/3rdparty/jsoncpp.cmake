# JsonCpp 1.9.5, vendored under vendor/jsoncpp (MIT).
# NEXUSFLOW_ROOT_DIR comes from the top-level CMakeLists; PROJECT_SOURCE_DIR
# would point at the extension that includes this helper.
set(JSONCPP_WITH_TESTS OFF CACHE BOOL "" FORCE)
set(JSONCPP_WITH_POST_BUILD_UNITTEST OFF CACHE BOOL "" FORCE)
set(JSONCPP_WITH_EXAMPLE OFF CACHE BOOL "" FORCE)

add_subdirectory(
    "${NEXUSFLOW_ROOT_DIR}/vendor/jsoncpp"
    "${PROJECT_BINARY_DIR}/vendor/jsoncpp"
)

# JsonCpp 1.9.5 exposes the build target as jsoncpp_static. Keep the
# application-facing target name consistent with the namespaced targets used by
# the rest of the project.
if(TARGET jsoncpp_static AND NOT TARGET JsonCpp::JsonCpp)
    add_library(JsonCpp::JsonCpp ALIAS jsoncpp_static)
endif()
