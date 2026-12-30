# bb-core (formerly Containers), header-only, vendored under vendor/bb-core.
#
# Exposed publicly as Nexusflow::bb_core (exported via nexusflowTargets for
# extensions and downstream find_package(Nexusflow) consumers) and aliased as
# BB::Core::cli for benchmarks. The config backends that need third-party
# libraries are opt-in macros (BB_CONFIG_JSONCPP / BB_CONFIG_YAMLCPP); the INI
# backend is always available and needs nothing extra.
include(GNUInstallDirs)

if(NOT TARGET nexusflow_bb_core)
    add_library(nexusflow_bb_core INTERFACE)
    set_target_properties(nexusflow_bb_core PROPERTIES EXPORT_NAME bb_core)
    add_library(Nexusflow::bb_core ALIAS nexusflow_bb_core)
    add_library(BB::Core::cli ALIAS nexusflow_bb_core)
    target_compile_features(nexusflow_bb_core INTERFACE cxx_std_14)
    target_include_directories(
        nexusflow_bb_core
        INTERFACE
            $<BUILD_INTERFACE:${NEXUSFLOW_ROOT_DIR}/vendor/bb-core/include>
            $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
    )
endif()
