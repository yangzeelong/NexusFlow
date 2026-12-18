#!/usr/bin/env python3
"""Check release consistency, offline and dependency-free.

Scope is deterministic facts only:

  1. CMake release version and CHANGELOG version headings agree; headings use
     ``## [X.Y.Z[-suffix]] - YYYY-MM-DD`` with a valid date, unique and newest
     first (SemVer pre-release ordering).
  2. Every CHANGELOG version has a link definition whose URL points at that
     version (a compare link must name the previous version correctly).
  3. Every local ``vX.Y.Z[-suffix]`` tag is recorded in CHANGELOG. With no tags
     (shallow clone or source tarball) this check is skipped with a warning,
     never failed.
  4. ``NEXUSFLOW_RELEASE_VERSION`` (or the numeric project VERSION when absent)
     agrees with the newest CHANGELOG version. An untagged newest version is a
     warning (release pending), not an error.
  5. A version containing ``**breaking**`` must have a ``### Migration`` (or
     ``### 迁移``) section in the same version block.
  6. Every ``releases/tag/vX.Y.Z[-suffix]`` reference in README exists in
     CHANGELOG.
  7. Missing ``docs/releases/<version>.md`` is a warning, not an error.

No network and no GitHub token are used, so this runs in local checks and CI.
Prose quality and whether a release note is semantically sufficient stay with
human review (see docs/releases/README.md and HARNESS.md §6.5).

Exit code is 0 when no error is found, 1 otherwise. Warnings do not fail unless
``--strict`` is passed (release-time mode: warnings are treated as errors).
"""

import datetime
import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CMAKE_PATH = os.path.join(ROOT, "CMakeLists.txt")
CHANGELOG_PATH = os.path.join(ROOT, "CHANGELOG.md")
README_PATH = os.path.join(ROOT, "README.md")
RELEASES_DIR = os.path.join(ROOT, "docs", "releases")

VERSION_PATTERN = (
    r"\d+\.\d+\.\d+(?:-(?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*)"
    r"(?:\.(?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*))*)?"
)
VERSION_HEADING = re.compile(
    r"^## \[(" + VERSION_PATTERN + r")\] - (\d{4}-\d{2}-\d{2})\s*$", re.MULTILINE
)
VERSION_LINE = re.compile(r"^## \[(" + VERSION_PATTERN + r")\] - (\d{4}-\d{2}-\d{2})\s*$")
LINK_DEFINITION = re.compile(
    r"^\[(" + VERSION_PATTERN + r")\]:\s*(\S+)\s*$", re.MULTILINE
)
CMAKE_PROJECT = re.compile(
    r"^project\s*\(\s*Nexusflow\s+VERSION\s+(\d+\.\d+\.\d+)", re.MULTILINE | re.IGNORECASE
)
CMAKE_RELEASE = re.compile(
    r'set\(\s*NEXUSFLOW_RELEASE_VERSION\s+"(' + VERSION_PATTERN + r')"\s*\)'
)
TAG_REFERENCE = re.compile(r"releases/tag/v(" + VERSION_PATTERN + r")")
COMPARE_REFERENCE = re.compile(
    r"compare/v(" + VERSION_PATTERN + r")\.\.\.v(" + VERSION_PATTERN + r")"
)
MIGRATION_HEADING = re.compile(r"^###\s+(?:Migration|迁移)\s*$", re.MULTILINE | re.IGNORECASE)
BREAKING_MARK = re.compile(r"\*\*breaking\*\*", re.IGNORECASE)
TAG_NAME = re.compile(r"^v" + VERSION_PATTERN + r"$")

errors = []
warnings = []


def read(path):
    with open(path, encoding="utf-8") as handle:
        return handle.read()


def error(message):
    errors.append(message)


def warning(message):
    warnings.append(message)


def version_key(version):
    base, separator, prerelease = version.partition("-")
    key = [tuple(int(part) for part in base.split("."))]
    if not separator:
        key.extend((1, ()))
    else:
        identifiers = []
        for part in prerelease.split("."):
            if part.isdigit():
                identifiers.append((0, int(part)))
            else:
                identifiers.append((1, part))
        key.extend((0, tuple(identifiers)))
    return tuple(key)


def changelog_sections(text):
    """Return [(version, date, body)] in file order, plus malformed headings."""
    matches = list(VERSION_HEADING.finditer(text))
    sections = []
    for index, match in enumerate(matches):
        end = matches[index + 1].start() if index + 1 < len(matches) else len(text)
        sections.append((match.group(1), match.group(2), text[match.end():end]))

    malformed = []
    for line in text.splitlines():
        if not line.startswith("## ["):
            continue
        if line.startswith("## [Unreleased]"):
            warning("CHANGELOG.md: has an [Unreleased] section; clear it before tagging")
            continue
        if not VERSION_LINE.match(line):
            malformed.append(line)
    return sections, malformed


def check_changelog():
    text = read(CHANGELOG_PATH)
    sections, malformed = changelog_sections(text)

    for line in malformed:
        error(
            "CHANGELOG.md: malformed version heading {!r}; expected "
            "'## [X.Y.Z[-suffix]] - YYYY-MM-DD'".format(line)
        )
    if not sections:
        error("CHANGELOG.md: no '## [X.Y.Z[-suffix]] - YYYY-MM-DD' version heading found")
        return text, [], {}

    versions = [section[0] for section in sections]
    if len(versions) != len(set(versions)):
        seen = set()
        for version in versions:
            if version in seen:
                error("CHANGELOG.md: duplicate version heading {}".format(version))
            seen.add(version)

    for version, date_text, _ in sections:
        try:
            datetime.date(*[int(part) for part in date_text.split("-")])
        except ValueError:
            error("CHANGELOG.md: {} has an invalid date {}".format(version, date_text))

    unreleased = re.search(
        r"^## \[Unreleased\][^\n]*\n(.*?)(?=^## \[|\Z)", text, re.MULTILINE | re.DOTALL
    )
    if unreleased:
        body = unreleased.group(1)
        if BREAKING_MARK.search(body) and not MIGRATION_HEADING.search(body):
            error(
                "CHANGELOG.md: [Unreleased]: contains '**breaking**' but has no "
                "'### Migration' section"
            )

    if versions != sorted(versions, key=version_key, reverse=True):
        error(
            "CHANGELOG.md: versions are not newest-first: {}".format(", ".join(versions))
        )

    link_map = {}
    for match in LINK_DEFINITION.finditer(text):
        version, url = match.group(1), match.group(2)
        if version in link_map:
            error("CHANGELOG.md: duplicate link definition [{}]:".format(version))
        link_map[version] = url

    for version in versions:
        if version not in link_map:
            error("CHANGELOG.md: missing link definition [{}]:".format(version))
    for version in link_map:
        if version not in versions:
            error(
                "CHANGELOG.md: link definition [{}]: has no version heading".format(version)
            )

    for index, (version, _, body) in enumerate(sections):
        url = link_map.get(version)
        if url is None:
            continue
        older = versions[index + 1] if index + 1 < len(versions) else None
        compare = COMPARE_REFERENCE.search(url)
        tag = TAG_REFERENCE.search(url)
        if compare:
            previous, current = compare.group(1), compare.group(2)
            if current != version:
                error(
                    "CHANGELOG.md: [{}]: compare link ends at v{}, not v{}".format(
                        version, current, version
                    )
                )
            if older is None:
                error(
                    "CHANGELOG.md: [{}]: the oldest version should use a "
                    "releases/tag link, not a compare link".format(version)
                )
            elif previous != older:
                error(
                    "CHANGELOG.md: [{}]: compare link should start at v{}, not "
                    "v{}".format(version, older, previous)
                )
        elif tag:
            if tag.group(1) != version:
                error(
                    "CHANGELOG.md: [{}]: tag link points at v{}, not v{}".format(
                        version, tag.group(1), version
                    )
                )
        else:
            error(
                "CHANGELOG.md: [{}]: link is neither compare/vA...vB nor "
                "releases/tag/vX.Y.Z".format(version)
            )

        if BREAKING_MARK.search(body) and not MIGRATION_HEADING.search(body):
            error(
                "CHANGELOG.md: [{}]: contains '**breaking**' but has no "
                "'### Migration' section".format(version)
            )

    return text, sections, link_map


def check_cmake(changelog_versions):
    text = read(CMAKE_PATH)
    full_version = changelog_versions[0] if changelog_versions else None
    match = CMAKE_PROJECT.search(text)
    if not match:
        error("CMakeLists.txt: could not find project(Nexusflow VERSION X.Y.Z)")
        return full_version
    numeric = match.group(1)
    if full_version and numeric != full_version.split("-", 1)[0]:
        error(
            "CMakeLists.txt: project version {} does not match the numeric base "
            "of the newest CHANGELOG version {}".format(numeric, full_version)
        )
    release = CMAKE_RELEASE.search(text)
    if release:
        if full_version and release.group(1) != full_version:
            error(
                "CMakeLists.txt: NEXUSFLOW_RELEASE_VERSION {} does not match the "
                "newest CHANGELOG version {}".format(release.group(1), full_version)
            )
        return release.group(1)
    if full_version and "-" in full_version:
        warning(
            "CMakeLists.txt: newest version {} is a pre-release but "
            "NEXUSFLOW_RELEASE_VERSION is not set".format(full_version)
        )
    return full_version


def git_tags():
    try:
        result = subprocess.run(
            ["git", "tag", "--list"],
            cwd=ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,
            timeout=15,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0:
        return None
    return [line.strip() for line in result.stdout.splitlines() if TAG_NAME.match(line.strip())]


def check_tags(changelog_versions, cmake_version):
    tags = git_tags()
    if tags is None:
        warning("git tag check skipped (git unavailable or not a git checkout)")
        return
    if not tags:
        warning("git tag check skipped (no vX.Y.Z[-suffix] tags in this checkout)")
        return

    known = set(changelog_versions)
    for tag in tags:
        version = tag[1:]
        if version not in known:
            error("git tag {} is not recorded in CHANGELOG.md".format(tag))

    if cmake_version and cmake_version not in [tag[1:] for tag in tags]:
        warning(
            "v{} has no git tag yet (release pending); create it only after the "
            "release checks pass".format(cmake_version)
        )


def check_readme(changelog_versions, cmake_version):
    text = read(README_PATH)
    for match in TAG_REFERENCE.finditer(text):
        version = match.group(1)
        if version not in changelog_versions:
            error(
                "README.md: references releases/tag/v{}, which is not in "
                "CHANGELOG.md".format(version)
            )
    if cmake_version:
        versioned_notes = "docs/releases/{}.md".format(cmake_version)
        versioned_tag = "releases/tag/v{}".format(cmake_version)
        if versioned_notes not in text and versioned_tag not in text:
            error(
                "README.md: no Release entry points at the current version "
                "v{} (expected {} or {})".format(cmake_version, versioned_notes, versioned_tag)
            )


def check_release_notes(cmake_version, tags):
    if not cmake_version:
        return
    path = os.path.join(RELEASES_DIR, cmake_version + ".md")
    if not os.path.exists(path):
        warning(
            "docs/releases/{}.md is missing (recommended for the release "
            "notes draft)".format(cmake_version)
        )
        return
    text = read(path)
    if "草稿" in text or "Draft" in text:
        error(
            "docs/releases/{}.md still marks itself as a draft; finalize it before "
            "landing the current version".format(cmake_version)
        )


def main():
    strict = "--strict" in sys.argv[1:]
    if not os.path.exists(CHANGELOG_PATH):
        print("CHANGELOG.md: file is missing")
        return 1
    if not os.path.exists(CMAKE_PATH):
        print("CMakeLists.txt: file is missing")
        return 1

    _, sections, _ = check_changelog()
    versions = [section[0] for section in sections]
    cmake_version = check_cmake(versions)
    check_tags(versions, cmake_version)
    check_readme(versions, cmake_version)
    check_release_notes(cmake_version, git_tags())

    for message in warnings:
        print("warning: " + message)
    if errors:
        for message in errors:
            print("error: " + message)
        print("{} release consistency error(s)".format(len(errors)))
        return 1
    if strict and warnings:
        print(
            "{} release consistency warning(s) treated as errors in --strict mode".format(
                len(warnings)
            )
        )
        return 1

    print("release consistency OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
