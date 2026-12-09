#!/usr/bin/env bash
# Fail unless CHANGELOG.md has a non-empty `## [<version>]` section (production-
# readiness G-2). Keep a Changelog headings: `## [1.2.3] - 2026-01-02` (the date
# suffix is optional). `<version>` is the bare Cargo version without the `v`
# (release.yml passes the verified workspace version). Pre-release versions
# (`0.1.0-rc.1`) are NOT exempt: each tag needs its own exact section, because
# a pre-release is a published artifact people install. `Unreleased` never
# satisfies the check.
#
#   scripts/check-changelog-entry.sh <version> [CHANGELOG.md]
#   scripts/check-changelog-entry.sh --self-test
set -euo pipefail

check() {
  local version="$1" file="$2"
  [ -n "$version" ] || { echo "usage: $0 <version> [file]" >&2; return 2; }
  [ -f "$file" ] || { echo "changelog not found: $file" >&2; return 2; }
  case "$version" in
    [Uu]nreleased) echo "error: 'Unreleased' is not a release version" >&2; return 1 ;;
  esac
  # Fixed-string match (versions contain dots and '+'), no regex.
  awk -v want="## [${version}]" '
    BEGIN { found = 0; body = 0 }
    /^## / {
      if (found) exit
      h = $0
      if (substr(h, 1, length(want)) == want) {
        rest = substr(h, length(want) + 1)
        if (rest == "" || rest ~ /^[ \t]+-/ || rest ~ /^[ \t]*$/) found = 1
      }
      next
    }
    found && $0 ~ /[^[:space:]]/ { body = 1 }
    END { if (!found) exit 3; if (!body) exit 4 }
  ' "$file" && { echo "ok: ${file} has a section for ${version}"; return 0; } || {
    rc=$?
    case "$rc" in
      3) echo "error: ${file} has no '## [${version}]' section; add one before tagging (docs/release.md, \"Changelog\")" >&2 ;;
      4) echo "error: the '## [${version}]' section in ${file} is empty" >&2 ;;
      *) echo "error: awk failed ($rc)" >&2 ;;
    esac
    return 1
  }
}

self_test() {
  local d; d="$(mktemp -d)"; trap 'rm -rf "$d"' RETURN
  cat > "$d/c.md" <<'MD'
# Changelog

## [Unreleased]

### Added

- something

## [0.2.0-rc.1] - 2026-01-02

### Fixed

- a thing

## [0.1.0]

## [0.0.9] - 2025-01-01

- old
MD
  local fail=0
  expect() { # expected-rc version
    local want="$1" v="$2" got=0
    check "$v" "$d/c.md" >/dev/null 2>&1 || got=$?
    if [ "$want" = ok ] && [ "$got" != 0 ]; then echo "FAIL: $v should pass"; fail=1
    elif [ "$want" = bad ] && [ "$got" = 0 ]; then echo "FAIL: $v should fail"; fail=1; fi
  }
  expect ok 0.2.0-rc.1        # pre-release with its own dated section
  expect ok 0.0.9
  expect bad 0.1.0            # heading present, body empty
  expect bad 0.2.0            # prefix of 0.2.0-rc.1 must not match
  expect bad 0.2.0-rc         # prefix of a real heading must not match
  expect bad 0.2.0-rc.10
  expect bad Unreleased       # Unreleased never satisfies a tag
  expect bad 9.9.9
  expect bad 0.2.0-rc.1x
  if [ "$fail" = 0 ]; then echo "self-test passed"; else return 1; fi
}

if [ "${1:-}" = "--self-test" ]; then self_test; else check "${1:-}" "${2:-CHANGELOG.md}"; fi
