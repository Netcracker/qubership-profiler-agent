#!/usr/bin/env bash
# Checks that version-check.sh fails when it has to. Each case runs the script
# on a copy of apps/gateway and libs/wire.
# Usage: version-check-test.sh
set -euo pipefail
# A qubership-otec commit whose builder-config.yaml replaces libs/wire v0.0.0
# with a published version. The first case needs that replacement, so this ref
# does not follow OTEC_REF.
ref=8cf0ab26ada8cbfcd2d0d39cc53fc5afab142e64
repo=$(cd "$(dirname "$0")/../../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
status=0

copy_tree() {
  mkdir -p "$1/apps" "$1/libs"
  cp -R "$repo/apps/gateway" "$1/apps/gateway"
  cp -R "$repo/libs/wire" "$1/libs/wire"
}

# expect_failure runs version-check.sh of the given tree and requires a nonzero
# exit code and a line that equals the expected one.
expect_failure() {
  local name=$1 tree=$2 line=$3 code=0
  bash "$tree/apps/gateway/test/version-check.sh" "$ref" >"$tree/log" 2>&1 || code=$?
  if [ "$code" -ne 0 ] && grep -qxF -e "$line" "$tree/log"; then
    echo "ok: $name"
    return
  fi
  echo "FAILED: $name: exit code $code, want nonzero and the line '$line'. Output:"
  cat "$tree/log"
  status=1
}

# If the replacement in builder-config.yaml stayed in effect, the requirement
# added to the working tree would not reach the module graph.
copy_tree "$work/wire"
(cd "$work/wire/libs/wire" && go mod edit -require=rsc.io/quote@v1.5.2)
expect_failure "a module that libs/wire adds is reported" "$work/wire" "+rsc.io/quote v1.5.2"

# Only the module listing of version-check.sh fails; the builder still works.
# The listing prints a module first, so grep and sort succeed and only pipefail
# reports the failure.
copy_tree "$work/list"
mkdir "$work/list/bin"
cat >"$work/list/bin/go" <<EOF
#!/usr/bin/env bash
if [ "\$1 \$2" = "list -mod=mod" ]; then
  echo "example.com/partial v1.0.0"
  echo "go list is broken" >&2
  exit 42
fi
exec "$(command -v go)" "\$@"
EOF
chmod +x "$work/list/bin/go"
PATH=$work/list/bin:$PATH expect_failure "a failed go list fails the check" "$work/list" "go list is broken"

exit $status
