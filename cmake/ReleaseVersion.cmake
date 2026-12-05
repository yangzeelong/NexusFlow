# Shared SemVer grammar for NEXUSFLOW_RELEASE_VERSION. Keep this pattern in
# sync with tools/check_release.py VERSION_PATTERN: a pre-release suffix is one
# or more non-empty dot-separated identifiers, so "2.0.0-", "2.0.0-.." and
# "2.0.0-preview." are rejected.
set(NEXUSFLOW_RELEASE_VERSION_REGEX
    "^([0-9]+)\\.([0-9]+)\\.([0-9]+)(-((0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)(\\.(0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*))*))?$")
