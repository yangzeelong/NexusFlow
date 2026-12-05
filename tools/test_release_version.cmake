if(NOT DEFINED REPO_ROOT)
  message(FATAL_ERROR "REPO_ROOT is required")
endif()

include("${REPO_ROOT}/cmake/ReleaseVersion.cmake")

set(valid_versions
    "2.0.0"
    "2.0.0-preview.1"
    "2.0.0-rc.1"
    "1.2.3-alpha.1")
foreach(version IN LISTS valid_versions)
  if(NOT "${version}" MATCHES "${NEXUSFLOW_RELEASE_VERSION_REGEX}")
    message(FATAL_ERROR "expected valid SemVer: ${version}")
  endif()
endforeach()

set(invalid_versions
    "2.0.0-"
    "2.0.0-.."
    "2.0.0-preview."
    "2.0.0-preview..1"
    "2.0.0-preview.01"
    "2.0.0-01"
    "v2.0.0"
    "2.0")
foreach(version IN LISTS invalid_versions)
  if("${version}" MATCHES "${NEXUSFLOW_RELEASE_VERSION_REGEX}")
    message(FATAL_ERROR "expected invalid SemVer: ${version}")
  endif()
endforeach()

message(STATUS "release version validation OK")
