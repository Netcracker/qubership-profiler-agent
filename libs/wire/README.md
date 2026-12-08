# libs/wire

`libs/wire` is the nested Go module `github.com/Netcracker/qubership-profiler-agent/libs/wire`. It holds the profiler
wire protocol: framing primitives (`io`), command and stream constants (`protocol`), the collector-side server
(`server`), logging (`log`), shared helpers (`common`), and the agent emulator (`emulator`).

## What belongs here

A package belongs in `libs/wire` only when a consumer outside the root module needs it. The OpenTelemetry Collector
extensions in `apps/gateway` are that consumer. Everything else stays in the root module.

`libs/wire` imports nothing from the root module, tests included. It requires only `testify` and `golang.org/x/sys`,
and its `go` line and every requirement stay at or below the Collector distribution's at `OTEC_REF`
(`apps/gateway/Makefile`), because the distribution build resolves this module together with its own requirements and
any higher version would raise the distribution's.

## How the root module builds against it

The root `go.mod` requires `libs/wire v0.0.0` and replaces it with `./libs/wire`. The root module is never consumed from
outside, so the backend always builds against the tree, and a protocol change lands in one commit with its backend
callers.

A root `go test ./...` stops at this module's boundary. Run `cd libs/wire && go test ./...`, or `make test-go` from the
root for every module in `GO_MODULES`.

## Dockerfiles

A Dockerfile that copies `libs/` whole picks up `libs/wire/go.mod`. A Dockerfile that copies selectively must copy
`libs/wire/go.mod` and `libs/wire/go.sum` before `go mod download`, because the root `replace` points at that directory.

## Release order

`apps/gateway/go.mod` requires a tagged `libs/wire`. A gateway change that needs a `libs/wire` change therefore waits
for a `libs/wire` tag:

1. Merge the `libs/wire` change and tag `libs/wire/vX.Y.Z` on `main`. Go requires the directory prefix in the tag.
2. Verify the tag from an empty directory:
   `go list -m github.com/Netcracker/qubership-profiler-agent/libs/wire@vX.Y.Z`.
3. Require that version in `apps/gateway/go.mod` in the gateway pull request.
4. Merge the gateway change and tag `apps/gateway/vX.Y.Z`. Verify it the same way.
5. In `qubership-open-telemetry-collector`, add or bump both extension entries in `builder-config.yaml`:

   ```yaml
   extensions:
     - gomod: github.com/Netcracker/qubership-profiler-agent/apps/gateway vX.Y.Z
       import: github.com/Netcracker/qubership-profiler-agent/apps/gateway/extension/profilerdumps
     - gomod: github.com/Netcracker/qubership-profiler-agent/apps/gateway vX.Y.Z
       import: github.com/Netcracker/qubership-profiler-agent/apps/gateway/extension/profilertcp
   ```

6. Release the `qubership-otec` image and pin it in `deploy/charts/gateway` by tag or digest.

Tags are pushed by hand, and no workflow in this repository runs on a tag push, so step 2 is the only check. The Go
module proxy keeps a tag once it has seen it. Fix a bad tag with a new patch tag; never move or delete the old one.
