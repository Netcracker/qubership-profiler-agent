#!/usr/bin/env bash
# Fails when the Go modules on disk differ from GO_MODULES, or when a nested
# module is missing from codecov.yml, AGENTS.md, or docs/design/WORKFLOW.md.
# Usage: scripts/go-modules-check.sh <module dir>...
set -euo pipefail
cd "$(dirname "$0")/.."

listed=$(printf '%s\n' "$@" | sort)
# POSIX find and sed, so the check runs on macOS too; the root module stays ".".
found=$(find . -name go.mod ! -path './apps/agent/*' ! -path '*/node_modules/*' |
  sed -e 's#/go\.mod$##' -e 's#^\./##' | sort)
status=0
if [ "$listed" != "$found" ]; then
  echo "GO_MODULES does not match the go.mod files on disk:"
  diff <(echo "$listed") <(echo "$found") || true
  status=1
fi
for m in "$@"; do
  [ "$m" = . ] && continue
  for f in codecov.yml AGENTS.md docs/design/WORKFLOW.md; do
    if ! grep -q "$m" "$f"; then
      echo "$f does not name the Go module $m"
      status=1
    fi
  done
done
exit $status
