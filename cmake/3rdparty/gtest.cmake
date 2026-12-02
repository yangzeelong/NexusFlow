# GoogleTest 1.15.2, vendored under vendor/googletest (BSD-3-Clause).
# Build-time only: EXCLUDE_FROM_ALL keeps it out of the default build, and
# INSTALL_GTEST OFF keeps it out of the install/export tree.
set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)

add_subdirectory(
    "${PROJECT_SOURCE_DIR}/vendor/googletest"
    "${PROJECT_BINARY_DIR}/vendor/googletest"
    EXCLUDE_FROM_ALL
)
