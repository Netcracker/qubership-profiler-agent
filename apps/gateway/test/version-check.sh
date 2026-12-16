#!/usr/bin/env bash
# Fails when adding the gateway to the qubership-otec distribution at the given
# ref would add, raise, lower, or remove a module in the distribution's module
# graph, or change the go or toolchain line of its generated go.mod.
# Usage: version-check.sh <qubership-otec ref>
set -euo pipefail
ref=$1
# The distribution's builder and go line may need a newer Go than the
# gateway's; go fetches that toolchain instead of failing on a local one.
export GOTOOLCHAIN=auto
repo=$(cd "$(dirname "$0")/../../.." && pwd)
gateway=github.com/Netcracker/qubership-profiler-agent/apps/gateway
wire=github.com/Netcracker/qubership-profiler-agent/libs/wire

# The distribution is generated outside the repository, so no go.mod of it
# lands in the tree that go-modules-check scans.
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
otec=$work/otec
mod=$otec/collector
# A fetch, not clone --branch, so the ref may also be a commit.
git init -q "$otec"
git -C "$otec" fetch -q --depth 1 https://github.com/Netcracker/qubership-open-telemetry-collector "$ref"
git -C "$otec" -c advice.detachedHead=false checkout -q FETCH_HEAD

# The distribution pins the ocb version it builds with: v1.4.0 in an ARG of
# its Dockerfile, later releases in tools/go.mod.
ocb_version=$(sed -n 's/^ARG OTEL_VERSION=//p' "$otec/Dockerfile")
if [ -z "$ocb_version" ]; then
  ocb_version=$(sed -n 's|^.*go.opentelemetry.io/collector/cmd/builder v\([^ ]*\).*$|\1|p' "$otec/tools/go.mod" | head -n 1)
fi
[ -n "$ocb_version" ] || { echo "no ocb version in qubership-otec $ref" >&2; exit 2; }
GOBIN=$work/bin go install "go.opentelemetry.io/collector/cmd/builder@v$ocb_version"
(cd "$otec" && "$work/bin/builder" --config=builder-config.yaml --skip-compilation >/dev/null)

# The gateway and libs/wire themselves are left out: a release may pin a
# commit of them, and the check compares everything else.
modules() {
  (cd "$mod" && go list -mod=mod -m -f '{{.Path}} {{.Version}}' all) | sort | grep -v -e "^$gateway " -e "^$wire " || true
}
go_lines() { grep -E '^(go|toolchain) ' "$mod/go.mod" || true; }

# The gateway's extension packages, as builder-config.yaml imports them.
extensions="profilerdumps profilertcp"

# add_gateway drops the gateway and libs/wire entries a release already pins,
# adds an entry per extension to the distribution's builder-config.yaml,
# replaces the gateway and libs/wire with the working tree, and regenerates
# the module.
add_gateway() {
  local config=$otec/builder-config.yaml ext entries=""
  for ext in $extensions; do
    entries="$entries  - gomod: $gateway v0.0.0
    import: $gateway/extension/$ext
"
  done
  # POSIX awk and a temporary file, because BSD sed has no GNU one-line append.
  ENTRIES=$entries REPLACES="  - $gateway => $repo/apps/gateway
  - $wire => $repo/libs/wire
" awk -v gw="$gateway" -v wire="$wire" '
    index($0, "gomod: " gw " ") || index($0, "import: " gw "/") { next }
    /^  - / && (index($0, gw " ") || index($0, wire " ")) && index($0, "=>") { next }
    { print } /^extensions:/ { printf "%s", ENVIRON["ENTRIES"] } /^replaces:/ { printf "%s", ENVIRON["REPLACES"] }' \
    "$config" >"$config.new"
  mv "$config.new" "$config"
  (cd "$otec" && "$work/bin/builder" --config=builder-config.yaml --skip-compilation >/dev/null)
}

modules >"$work/before"
go_lines >"$work/before-go"
add_gateway
modules >"$work/after"
go_lines >"$work/after-go"

status=0
if ! diff -u "$work/before-go" "$work/after-go"; then
  echo "The gateway changes the go or toolchain line of qubership-otec $ref."
  status=1
fi
if ! diff -u "$work/before" "$work/after"; then
  echo "The gateway adds, raises, lowers, or removes the modules above in qubership-otec $ref."
  status=1
fi
[ $status -eq 0 ] && echo "The gateway leaves the module graph of qubership-otec $ref (ocb v$ocb_version) unchanged."
exit $status
