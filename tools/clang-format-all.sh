#!/usr/bin/env bash
# Run clang-format over every tracked first-party C++ file.
#
#   tools/clang-format-all.sh          # rewrite in place
#   tools/clang-format-all.sh --check  # fail on any diff, for CI
#
# vendor/ is excluded: those trees keep their upstream formatting.
set -euo pipefail

cd "$(dirname "$0")/.."

files=$(git ls-files | grep -E '\.(cpp|hpp|h)$' | grep -v '^vendor/' || true)
if [ -z "$files" ]; then
    exit 0
fi

if [ "${1:-}" = "--check" ]; then
    echo "$files" | xargs clang-format --dry-run --Werror
else
    echo "$files" | xargs clang-format -i
fi
