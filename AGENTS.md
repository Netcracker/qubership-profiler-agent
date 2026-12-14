# Qubership Profiler

Two builds share this root: the Gradle build for the Java agent and its plugins, and the Go module for
the backend. Everything below concerns the backend — the Go apps (`apps/dumps-collector`,
`apps/profiler-backend`), the React UI (`apps/ui`), `libs/`, and `tools/`.

## Mandatory reading before any backend work

- `docs/design/01-09` — contracts; the source of truth, including design decisions and their rationale.
- `docs/design/profiler-plan.md` — the overall project plan.
- `docs/design/deferred.md` — ideas explicitly out of scope.

For implementation work (any change under `apps/dumps-collector`, `apps/profiler-backend`, `apps/ui`,
or `libs/`), also read `docs/design/WORKFLOW.md` — branches, commits, PRs, tests, when to update which doc.

## Gotchas

**The word "chunk" means three different things.** Do not conflate them — the confusion produced a wrong recovery
algorithm in the first Stage 0 draft:

- **`COMMAND_RCV_DATA` payload** — up to `DATA_BUFFER_SIZE` = 1 KB of one stream's bytes
  (`apps/agent/proto-definition/.../transport/ProtocolConst.java`). The agent chops every logical write at 1 KB
  (`apps/agent/dumper/.../client/DefaultCollectorClient.java`). The collector concatenates payloads per stream before
  anything else.
- **Logical trace chunk** — `[threadId, startTime]` (16 bytes) + events + `EVENT_FINISH_RECORD`, `LocalBuffer`-sized
  (tens of KB). One logical chunk spans many `RCV_DATA` payloads. It has no length prefix, so its boundary is found only
  by parsing events to `EVENT_FINISH_RECORD` (see `libs/parser/pipe/traces.go`).
- **Go `Chunk` type** (`libs/wire/protocol`) — a rolling-stream handle, unrelated to either of the above.

**Channel gzip is optional and off by default.** `ProtocolConst.ZIPPING_ENABLED = false`. When on, the *whole*
multiplexed channel is one GZIP stream, so the collector must gunzip before it can demux `RCV_DATA`. The existing Go
parser has no gunzip layer — it assumes an uncompressed dump.

**`libs/wire` and `apps/gateway` are nested Go modules.** A root `go test ./...` stops at their boundaries. `make
test-go` runs every module in `GO_MODULES` (root `Makefile`); `cd libs/wire && go test ./...` or `cd apps/gateway && go
test ./...` runs one. `apps/gateway` stays at or below the module versions of the `qubership-otec` distribution:
`make -C apps/gateway gateway-version-check` checks it.
