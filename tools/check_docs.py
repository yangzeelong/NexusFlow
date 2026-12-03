#!/usr/bin/env python3
"""Check documentation consistency without hard-coding changeable facts.

Checks:
  1. Every example directory has an add_subdirectory() entry and is listed in
     examples/README.md; every add_subdirectory() target exists.
  2. Relative markdown links in the main documents point at existing paths.

Exit code is 0 when everything is consistent, 1 otherwise.
"""

import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXAMPLES_DIR = os.path.join(ROOT, "examples")
EXAMPLE_NAME = re.compile(r"^\d+-[a-z0-9-]+$")
ADD_SUBDIRECTORY = re.compile(r"^\s*add_subdirectory\(([^)\s]+)\)", re.MULTILINE)
LINK = re.compile(r"\[[^\]]*\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)")
DOCUMENTS = [
    "README.md",
    "AGENTS.md",
    "HARNESS.md",
    "examples/README.md",
    "benchmarks/README.md",
    "vendor/README.md",
]

errors = []


def read(path):
    with open(path, encoding="utf-8") as handle:
        return handle.read()


def example_directories():
    return sorted(
        name
        for name in os.listdir(EXAMPLES_DIR)
        if EXAMPLE_NAME.match(name) and os.path.isdir(os.path.join(EXAMPLES_DIR, name))
    )


def check_examples():
    directories = example_directories()
    cmake_text = read(os.path.join(EXAMPLES_DIR, "CMakeLists.txt"))
    targets = ADD_SUBDIRECTORY.findall(cmake_text)

    for name in directories:
        if name not in targets:
            errors.append(
                "examples/{}: missing add_subdirectory() in examples/CMakeLists.txt".format(name)
            )
    for target in targets:
        if not os.path.isdir(os.path.join(EXAMPLES_DIR, target)):
            errors.append(
                "examples/CMakeLists.txt: add_subdirectory({}) has no directory".format(target)
            )

    readme = read(os.path.join(EXAMPLES_DIR, "README.md"))
    for name in directories:
        if name not in readme:
            errors.append("examples/README.md: does not mention {}".format(name))


def check_links():
    for document in DOCUMENTS:
        path = os.path.join(ROOT, document)
        if not os.path.exists(path):
            continue
        for target in LINK.findall(read(path)):
            if target.startswith(("http://", "https://", "mailto:", "#")):
                continue
            clean = target.split("#", 1)[0]
            if not clean or any(char in clean for char in "<>%*"):
                continue
            resolved = os.path.normpath(os.path.join(os.path.dirname(path), clean))
            if not os.path.exists(resolved):
                errors.append("{}: link target does not exist: {}".format(document, target))


def main():
    check_examples()
    check_links()
    if errors:
        for error in errors:
            print(error)
        print("{} documentation consistency error(s)".format(len(errors)))
        return 1
    print("documentation consistency OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
