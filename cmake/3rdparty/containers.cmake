# Containers 27ddcd2 (MIT, header-only), vendored under vendor/containers.
# Only the CLI parser is used; keep the target name the benchmark already links.
if(NOT TARGET Containers::cli)
    add_library(nexusflow_containers_cli INTERFACE)
    add_library(Containers::cli ALIAS nexusflow_containers_cli)
    target_include_directories(
        nexusflow_containers_cli
        INTERFACE "${NEXUSFLOW_ROOT_DIR}/vendor/containers/include"
    )
endif()
