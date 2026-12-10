# GoogleTest 1.15.2, vendored under vendor/googletest (BSD-3-Clause).
# Build-time only: EXCLUDE_FROM_ALL keeps it out of the default build, and
# INSTALL_GTEST OFF keeps it out of the install/export tree.
#
# These are normal variables, not cache entries: CMP0077 (NEW for this project
# and for googletest's 3.13 minimum) makes option() honour them, so the
# third-party switches do not leak into the project cache.
set(gtest_force_shared_crt ON)
set(INSTALL_GTEST OFF)
set(BUILD_GMOCK OFF)

add_subdirectory(
    "${NEXUSFLOW_ROOT_DIR}/vendor/googletest"
    "${PROJECT_BINARY_DIR}/vendor/googletest"
    EXCLUDE_FROM_ALL
)
