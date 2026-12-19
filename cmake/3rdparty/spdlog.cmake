# spdlog 1.10.0, vendored under vendor/spdlog (MIT).
# spdlog turns its install rules off when nested (SPDLOG_MASTER_PROJECT is
# false), but the exported NexusFlow package references spdlog::spdlog. Keep
# spdlog installable into the same prefix so find_dependency(spdlog) resolves.
set(SPDLOG_INSTALL ON CACHE BOOL "" FORCE)

add_subdirectory(
    "${NEXUSFLOW_ROOT_DIR}/vendor/spdlog"
    "${PROJECT_BINARY_DIR}/vendor/spdlog"
)

# Build static libspdlog with PIC so nexusflow (which links spdlog PUBLIC) can
# be linked into shared libraries / language extensions on Linux.
if(TARGET spdlog)
    set_target_properties(spdlog PROPERTIES POSITION_INDEPENDENT_CODE ON)
endif()
