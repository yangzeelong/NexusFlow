# yaml-cpp 0.8.0, vendored under vendor/yaml-cpp (MIT).
# Nested builds skip yaml-cpp's install rules, which would make the exported
# NexusFlow package reference a target nobody installs.
set(YAML_CPP_INSTALL ON CACHE BOOL "" FORCE)
# The parse/sandbox tools are not needed and their sources are not vendored.
set(YAML_CPP_BUILD_TOOLS OFF CACHE BOOL "" FORCE)

add_subdirectory(
    "${NEXUSFLOW_ROOT_DIR}/vendor/yaml-cpp"
    "${PROJECT_BINARY_DIR}/vendor/yaml-cpp"
)
