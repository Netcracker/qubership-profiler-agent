#!/usr/bin/env bash
# Fails when adding the gateway to the qubership-otec distribution at the given
# ref would add, raise, lower, or remove a module in the distribution's module
# graph, or change the go or toolchain line of its generated go.mod.
# Usage: version-check.sh <qubership-otec ref>
set -euo pipefail
ref=$1
repo=$(cd "$(dirname "$0")/../../.." && pwd)
gateway=github.com/Netcracker/qubership-profiler-agent/apps/gateway
wire=github.com/Netcracker/qubership-profiler-agent/libs/wire

# The distribution is generated outside the repository, so no go.mod of it
# lands in the tree that go-modules-check scans.
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
otec=$work/otec
mod=$otec/collector
git -c advice.detachedHead=false clone -q --depth 1 --branch "$ref" https://github.com/Netcracker/qubership-open-telemetry-collector "$otec"

# The distribution's Dockerfile pins the ocb version it builds with.
ocb_version=$(sed -n 's/^ARG OTEL_VERSION=//p' "$otec/Dockerfile")
GOBIN=$work/bin go install "go.opentelemetry.io/collector/cmd/builder@v$ocb_version"
(cd "$otec" && "$work/bin/builder" --config=builder-config.yaml --skip-compilation >/dev/null)

modules() { (cd "$mod" && go list -mod=mod -m -f '{{.Path}} {{.Version}}' all) | sort; }
go_lines() { grep -E '^(go|toolchain) ' "$mod/go.mod" || true; }

# The gateway's extension packages, as builder-config.yaml imports them.
extensions="profilerdumps profilertcp"

# add_gateway adds an entry per extension to the distribution's
# builder-config.yaml, replaces the gateway and libs/wire with the working
# tree, and regenerates the module.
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
" awk '{ print } /^extensions:/ { printf "%s", ENVIRON["ENTRIES"] } /^replaces:/ { printf "%s", ENVIRON["REPLACES"] }' \
    "$config" >"$config.new"
  mv "$config.new" "$config"
  (cd "$otec" && "$work/bin/builder" --config=builder-config.yaml --skip-compilation >/dev/null)
}

modules >"$work/before"
go_lines >"$work/before-go"
add_gateway
modules | grep -v -e "^$gateway " -e "^$wire " >"$work/after"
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
