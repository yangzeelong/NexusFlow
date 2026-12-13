# bb-core (formerly Containers), header-only, vendored under vendor/bb-core.
#
# Only the CLI parser and the config headers are used; the target name is what
# the benchmarks link. The config backends that need third-party libraries are
# opt-in macros (BB_CONFIG_JSONCPP / BB_CONFIG_YAMLCPP); the INI backend is
# always available and needs nothing extra.
if(NOT TARGET BB::Core::cli)
    add_library(nexusflow_bb_core INTERFACE)
    add_library(BB::Core::cli ALIAS nexusflow_bb_core)
    target_include_directories(
        nexusflow_bb_core
        INTERFACE "${NEXUSFLOW_ROOT_DIR}/vendor/bb-core/include"
    )
endif()
