cmake_minimum_required(VERSION 3.15 FATAL_ERROR)

project(Nexusflow VERSION 2.0.0 LANGUAGES CXX)

# yaml-cpp 0.8.0 still declares cmake_minimum_required(VERSION 3.4), which
# CMake 4.x rejects unless a compatibility floor is supplied. Set a default here
# so the documented offline configure command works without an extra -D flag.
if(CMAKE_VERSION VERSION_GREATER_EQUAL "4.0" AND NOT DEFINED CMAKE_POLICY_VERSION_MINIMUM)
  set(CMAKE_POLICY_VERSION_MINIMUM 3.5 CACHE STRING "Compatibility minimum for vendored projects declaring older CMake versions")
endif()

# Full release identity of this source tree. CMake's project VERSION accepts only
# numeric components, so a pre-release suffix lives here (and in the git tag):
# project VERSION is the numeric base, this variable is the version users see.
# The default below is the repository source of truth; an explicit -D override
# exists for packaging and for the preview/rc/final version matrix.
if(NOT DEFINED NEXUSFLOW_RELEASE_VERSION)
  set(NEXUSFLOW_RELEASE_VERSION "2.0.0-preview.1")
endif()

include("${CMAKE_CURRENT_SOURCE_DIR}/cmake/ReleaseVersion.cmake")

if(NEXUSFLOW_RELEASE_VERSION MATCHES "${NEXUSFLOW_RELEASE_VERSION_REGEX}")
  set(_nexusflow_release_base "${CMAKE_MATCH_1}.${CMAKE_MATCH_2}.${CMAKE_MATCH_3}")
else()
  message(FATAL_ERROR
    "NEXUSFLOW_RELEASE_VERSION '${NEXUSFLOW_RELEASE_VERSION}' is not a SemVer "
    "version like 2.0.0, 2.0.0-rc.1 or 2.0.0-preview.1")
endif()

if(NOT _nexusflow_release_base STREQUAL PROJECT_VERSION)
  message(FATAL_ERROR
    "NEXUSFLOW_RELEASE_VERSION '${NEXUSFLOW_RELEASE_VERSION}' must share its "
    "numeric base with project VERSION '${PROJECT_VERSION}'")
endif()

if(NEXUSFLOW_RELEASE_VERSION MATCHES "-")
  set(NEXUSFLOW_VERSION_IS_PRERELEASE 1)
else()
  set(NEXUSFLOW_VERSION_IS_PRERELEASE 0)
endif()

file(MAKE_DIRECTORY "${PROJECT_BINARY_DIR}/include/nexusflow")
configure_file(
  "${PROJECT_SOURCE_DIR}/cmake/Version.hpp.in"
  "${PROJECT_BINARY_DIR}/include/nexusflow/Version.hpp"
  @ONLY)

set(CMAKE_CXX_STANDARD 14)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS ON)

set(PROJECT_ROOT ${CMAKE_CURRENT_SOURCE_DIR})
# Repository root, inherited by every subdirectory and by the cmake/3rdparty
# helpers. Subdirectories use this instead of PROJECT_SOURCE_DIR, which points
# at whichever project() they declared.
set(NEXUSFLOW_ROOT_DIR ${CMAKE_CURRENT_SOURCE_DIR})

### Define options
option(WITH_TESTING "Enable testing" ON)
option(WITH_BENCHMARK "Enable benchmark" ON)
option(WITH_EXAMPLES "Enable examples" ON)

if(NOT DEFINED CMAKE_BUILD_TYPE)
  message(STATUS "No build type specified, defaulting to Release")
  set(CMAKE_BUILD_TYPE "Release")
endif()

### include custom cmake
# list(APPEND CMAKE_MODULE_PATH "${CMAKE_SOURCE_DIR}/cmake")
include("cmake/include.cmake")
include("cmake/Utils.cmake")


add_subdirectory(src)

if(WITH_TESTING)
  enable_testing()
  add_subdirectory(tests)
endif()

if(WITH_BENCHMARK)
  add_subdirectory(benchmarks)
endif()

if (WITH_EXAMPLES)
  add_subdirectory(examples)
endif()

### Extensions
# Opt-in, self-contained subprojects under extensions/<name>. Enable one or
# more with -DNEXUSFLOW_EXTENSIONS="foo;bar". The framework itself
# contains no extension-specific code; each extension ships its own
# CMakeLists.txt, sources, tools and documentation.
set(NEXUSFLOW_EXTENSIONS "" CACHE STRING
    "Semicolon-separated list of extensions to build from extensions/<name>")

foreach(ext IN LISTS NEXUSFLOW_EXTENSIONS)
  if(NOT EXISTS "${PROJECT_ROOT}/extensions/${ext}/CMakeLists.txt")
    message(FATAL_ERROR
      "NEXUSFLOW_EXTENSIONS entry '${ext}' is unknown: "
      "${PROJECT_ROOT}/extensions/${ext}/CMakeLists.txt does not exist")
  endif()
  message(STATUS "Enabling extension: ${ext}")
  add_subdirectory("extensions/${ext}" "extensions/${ext}")
endforeach()

# Printed last so the summary sees every option, including NEXUSFLOW_EXTENSIONS.
include("cmake/Summary.cmake")
