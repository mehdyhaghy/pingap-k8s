#!/usr/bin/env bash
# Prints the CHANGELOG.md section of a version, without its heading: the release notes
# of the GitHub Release. Fails when CHANGELOG.md has no section for the version.
#
#   scripts/release-notes.sh 0.17.0
set -euo pipefail

version="${1:?usage: scripts/release-notes.sh <version>}"
changelog="$(dirname "$0")/../CHANGELOG.md"

notes=$(awk -v v="$version" '
  /^## / { if (found) exit; if ($2 == v) { found = 1; next } }
  found { print }
  END { if (!found) exit 1 }
' "$changelog") || { echo "CHANGELOG.md has no section for $version" >&2; exit 1; }

# Trim leading and trailing blank lines.
printf '%s\n' "$notes" | sed -e '/./,$!d' | sed -e ':a' -e '/^\n*$/{$d;N;ba' -e '}'
printf '\nFull changelog: [CHANGELOG.md](https://github.com/mehdyhaghy/pingap-k8s/blob/v%s/CHANGELOG.md)\n' "$version"
