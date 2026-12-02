file(GLOB_RECURSE CSFLOW_ALL_FILES CONFIGURE_DEPENDS "**.cpp")

# Everything under src/ builds the library, and every unit test lives in
# tests/test/ (see AGENTS.md). The split stays as a guard: a file that ends in
# Test.cpp and still sits under src/ is dropped from the library instead of
# dragging gtest into it.
separate_files_by_suffix("Test.cpp" "${CSFLOW_ALL_FILES}" CSFLOW_SRC_FILES CSFLOW_TEST_FILES)
message(STATUS "CSFLOW_ALL_FILES : ${CSFLOW_ALL_FILES}")
message(STATUS "CSFLOW_SRC_FILES : ${CSFLOW_SRC_FILES}")


include(GNUInstallDirs)

# Header-only utilities live under include/csflow/common. They get their own
# INTERFACE target so consumers can link just those headers, and so the install
# and export rules have a single place to publish them.
add_library(csflow_common INTERFACE)
target_compile_features(csflow_common INTERFACE cxx_std_14)
target_include_directories(csflow_common INTERFACE
    $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)

add_library(csflow STATIC ${CSFLOW_SRC_FILES})
# Build-tree consumers (add_subdirectory) see the same names as installed ones.
add_library(CSFlow::CSFlow ALIAS csflow)
add_library(CSFlow::CSFlowCommon ALIAS csflow_common)
csflow_enable_warnings(csflow)
target_include_directories(csflow PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}
)
target_link_libraries(csflow PUBLIC
    csflow_common
    spdlog::spdlog
    yaml-cpp::yaml-cpp
)

# The build-tree targets stay lowercase (csflow, csflow_common) so internal
# references are unambiguous; the exported names are the public API:
# CSFlow::CSFlow and CSFlow::CSFlowCommon.
set_target_properties(csflow PROPERTIES EXPORT_NAME CSFlow)
set_target_properties(csflow_common PROPERTIES EXPORT_NAME CSFlowCommon)

install(TARGETS csflow csflow_common
    EXPORT CSFlowTargets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
    INCLUDES DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(DIRECTORY "${PROJECT_SOURCE_DIR}/include/csflow"
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})

install(EXPORT CSFlowTargets
    NAMESPACE CSFlow::
    FILE CSFlowTargets.cmake
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/CSFlow)

include(CMakePackageConfigHelpers)
configure_package_config_file(
    "${PROJECT_SOURCE_DIR}/cmake/CSFlowConfig.cmake.in"
    "${CMAKE_CURRENT_BINARY_DIR}/CSFlowConfig.cmake"
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/CSFlow)
write_basic_package_version_file(
    "${CMAKE_CURRENT_BINARY_DIR}/CSFlowConfigVersion.cmake"
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMajorVersion)
install(FILES
    "${CMAKE_CURRENT_BINARY_DIR}/CSFlowConfig.cmake"
    "${CMAKE_CURRENT_BINARY_DIR}/CSFlowConfigVersion.cmake"
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/CSFlow)
