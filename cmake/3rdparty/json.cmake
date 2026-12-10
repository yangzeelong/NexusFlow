# nlohmann/json 3.11.2, vendored under vendor/json (MIT).
# NEXUSFLOW_ROOT_DIR comes from the top-level CMakeLists; PROJECT_SOURCE_DIR
# would point at the extension that includes this helper.
add_subdirectory(
    "${NEXUSFLOW_ROOT_DIR}/vendor/json"
    "${PROJECT_BINARY_DIR}/vendor/json"
)
