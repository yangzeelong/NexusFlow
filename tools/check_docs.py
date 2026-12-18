#!/usr/bin/env python3
"""Check deterministic documentation facts, without hard-coding counts.

Scope: only facts that can be verified mechanically. Prose quality and whether a
CHANGELOG/ADR update is semantically sufficient stay with the change-impact
review, not with this script. Keep it dependency-free.

Checks:
  1. Every example directory has an add_subdirectory() entry and is listed in
     examples/README.md; every add_subdirectory() target exists.
  2. Every required document exists.
  3. Relative markdown links in the required documents and in every markdown
     file under docs/ point at existing paths (fenced code is skipped).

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
REQUIRED_DOCUMENTS = [
    "README.md",
    "AGENTS.md",
    "HARNESS.md",
    "CHANGELOG.md",
    "TODO.md",
    "NEXT-VERSION.md",
    "examples/README.md",
    "benchmarks/README.md",
    "vendor/README.md",
    "docs/releases/README.md",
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


def all_documents():
    """Every project markdown file whose relative links must resolve.

    Starts from the required documents and walks the whole repository except
    vendored upstream trees and local build/temporary directories, so root
    documents, example READMEs, benchmark reports and docs/ are all checked.
    """
    documents = set(REQUIRED_DOCUMENTS)
    skipped = {
        "vendor", "build", "install", "tmp", "extensions",
        ".git", ".codebuddy", ".tmp_sessions", ".bak-snapshot", ".screenshots",
        ".vscode", ".claude",
    }
    for current, dirs, files in os.walk(ROOT):
        dirs[:] = sorted(d for d in dirs if d not in skipped and not d.startswith("."))
        for name in sorted(files):
            if name.endswith(".md"):
                rel = os.path.relpath(os.path.join(current, name), ROOT).replace(os.sep, "/")
                documents.add(rel)
    return sorted(documents)


def without_code_fences(text):
    """Drops fenced code blocks so examples are not parsed as links."""
    kept = []
    in_fence = False
    for line in text.splitlines():
        if line.lstrip().startswith("```"):
            in_fence = not in_fence
            continue
        if not in_fence:
            kept.append(line)
    return "\n".join(kept)


def check_links():
    for document in all_documents():
        path = os.path.join(ROOT, document)
        if not os.path.exists(path):
            errors.append("{}: required document is missing".format(document))
            continue
        for target in LINK.findall(without_code_fences(read(path))):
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
