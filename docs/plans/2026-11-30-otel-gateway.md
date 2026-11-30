# Diagnostic gateway on the OpenTelemetry Collector: rewrite plan

> Status: **maintained**. Written November 30, 2026, and revised the same day after two independent reviews of the
> plan. This plan supersedes `docs/plans/2026-10-09-otel-gateway.md` and the implementation in PR #1075 (branch
> `feat/otel-proxy-extention`). The rewrite starts from `main` in new pull requests (§15), and an implementer needs
> nothing from PR #1075's threads or code.
>
> Facts are checked against this repository at commit `eb76965a`, and against `main` where the rewrite starts from it:
> `apps/agent/dumper`, `apps/agent/proto-definition`, `apps/agent/diagtools`, `apps/dumps-collector/src/nginx`,
> `libs/wire`, `apps/gateway`, `deploy/charts`, and the Go 1.26 standard library that `apps/gateway/go.mod` selects.
> Facts that live in other repositories (`qubership-diag-proxy`, `qubership-open-telemetry-collector`, Collector PR
> #233) or in the upstream Collector cannot be checked here. They are marked "unverified, confirm in G0/G6", and no
> decision treats them as settled.
>
> The plan holds decisions and their rationale. When a slice lands, its pull request replaces the operator tables it
> implemented (settings, metrics, rule keys, session ends) with a link to the matching section of
> `apps/gateway/README.md`, so each table has one copy (§13). A change to a decision updates this plan in the same pull
> request as the code.

## 1. Decisions

The PR author accepted every decision below on November 30, 2026, as written, and the rest of the plan follows them.
To change one later, edit this table and the sections it names in the same pull request as the code that depends on
it. D1 to D12 were open questions from the PR #1075 review, D13 to D15 were review recommendations, and D16 to D23
come from the reviews of this plan.

A decision marked **client-visible** changes what an existing client of diag-proxy observes after the G6 cutover: a
status, a stored or deleted file, a refused connection, a removed path. G6 announces every client-visible decision to
the owners of the affected clients.

| # | Question | Decision | Reason | Client-visible | Sections, slice |
|---|---|---|---|---|---|
| D1 | Does the gateway serve `GET /api/v1/diagnostic/**` on 8080? | Yes. `GET` and `HEAD` under `static_path_prefixes` (default `[/api/v1/]`) go to the dumps upstream through a separate route with its own outcome table. Every other path outside `path_prefix` gets 404, which includes `/health` and `/probes/*` on 8080 and the dumps collector's `/esc` and `/cdt`. Without an upstream the static route answers 404. | `diag-bootstrap.sh` downloads tools and the dev-mode agent from `http://<host>:8080/api/v1/diagnostic/...`. Without the route a same-name cutover breaks those downloads. | yes: paths other than `/diagnostic/**` and the static prefixes now get 404 | §7.6, P6 |
| D2 | Keep `/probes/live` and `/health` on 8888, or retire them? | Retire them. Both Kubernetes probes use `/probes/ready` on 8888. G6 looks for external callers. | `qubership-otec` ships a health check extension that serves one path per port (unverified, confirm in G0/G6). Keeping three paths needs a distribution change for URLs no probe of the new chart uses. | yes | §9.4, §16 |
| D3 | An upstream 2xx that arrives before the request body ends: pass it through, or answer 502? | 502, outcome `upstream_error`. "Before the body ends" is decided by ordering: the response headers arrived before the transport read the end of the request body (§7.5). | diagtools deletes its file on a 2xx. A 2xx after a partial body would let it delete a dump the store holds only in part. In a cluster check against the real dumps collector in PV mode, every 2xx came after the last body byte, so the guard costs nothing there. | yes, in principle; no store observed in practice answers this way | §7.5 |
| D4 | Report upstream health through `componentstatus`? | No. Upstream failures show in `profiler_gateway_upstream_errors_total` and in warn logs only. | A flapping upstream would flap the whole Collector's health and, under OpAMP, mark every gateway unhealthy for a backend outage the gateway handles by design. | no | §12 |
| D5 | How do the gateway's dependencies stay at or below the distribution's? | A CI check builds the distribution's `ocb` manifest at the pinned `qubership-otec` ref with and without the two extensions and fails on any difference in `go list -m all`, or in the generated module's `go` and `toolchain` lines. Renovate opens no Go module updates for `apps/gateway/go.mod` and `libs/wire/go.mod`. | Minimal version selection raises any shared module, not only `go.opentelemetry.io/collector/*`: the gateway also requires `otel`, `otel/sdk/metric`, `zap`, `fsnotify`, and `yaml`. Its `go 1.26.0` line raises the distribution's minimum Go version the same way. | no | §4.6, P5 |
| D6 | Where do gateway decisions live? | This plan, maintained. Operator tables move to `apps/gateway/README.md` as each slice lands. `docs/design/06-wire-protocol-server.md` keeps the wire contract. | One source per fact. | no | §13 |
| D7 | Run stage G0, or adopt its defaults? | Adopt them: drain before every answer to an admitted upload, drop port 14267, no `upstream_tls`, streaming with no 1 MB check. The facts G0 would have checked move into the G6 checklist, marked "unverified, confirm in G0/G6". | G0 never ran, and every default it would have tested held through four review rounds. | yes: port 14267 is gone | §3, §16 |
| D8 | Validate `max_body_size` against the upstream's 10G nginx limit, or document it? | Document it. The default equals the limit. Per-type caps above it stay allowed. | The gateway cannot know the upstream's limit, and a discard-mode gateway has no upstream. | yes: a dump over 10 GiB gets 204 and is deleted, where nginx answered 413 and diagtools retried it forever | §7.4, §10.1 |
| D9 | What happens to an upload that finds every `max_concurrent_uploads` slot taken? | It waits up to `slot_wait_timeout` (30 s) for a slot without reading its body. If none frees, an `hprof` upload gets 503 before any body byte is read, and diagtools keeps the file and retries with backoff. Any other type is drained and gets 204. The outcome is `over_concurrency` either way. | diag-proxy had no cap, so any discard under a burst is new loss. A heap dump is rare, large, and expensive to recreate; a thread dump or GC log is periodic. A wait well below the 5-minute client timeout absorbs short bursts. | yes: a burst past 16 uploads now discards thread dumps and GC logs and delays heap dumps | §7.1, §7.3, §11 |
| D10 | Should the TCP discard sink honor the Collector's log level? | Yes. `libs/wire` takes a logger interface whose level the host owns, with the context passed through. | PR #1075 dropped every debug record before it reached the Collector (B-F89). | no | §5.4 |
| D11 | Expose every extension setting as a chart value, or keep the rest behind `config:`? | Keep the value set in §10.4. Everything else goes through `config:`. Render-time guards read the merged config. | Each new value is a second name for the same setting. | no | §9.6, §10.4 |
| D12 | Is the Collector smoke test a merge gate? | Yes. A traces-only `otelcol validate` from P4 on, and the full smoke job from P12 on, both reported through one always-run required check. | Every Collector-level check in PR #1075 was manual. | no | §4.7, §14.6, P4, P12 |
| D13 | Do rules run before the concurrency slot? | Yes. A rule-discarded or declared-over-cap upload never takes or waits for a slot. | Otherwise rule-discarded uploads can push passthrough uploads into `over_concurrency` (N4). | no | §7.1 |
| D14 | Does the gateway read the upstream response body before it commits the status? | Yes, up to 64 KiB. A longer body is cut at 64 KiB. A body that stalls after the status keeps the status and is cut. | The client's outcome must not depend on buffering. The dumps collector's bodies are empty or a short nginx page, and diagtools reads only the status (`sender.go`, `checkStatus`). | no | §7.3, §7.5 |
| D15 | Which TCP budgets does `profiler_tcp` apply, and how are session ends counted? | One watchdog owns every budget: `handshake_timeout` 10s, `connect_timeout` 5s, `upstream_reply_timeout` 30s, `idle_timeout` 60s, `upstream_write_timeout` 10m, `half_close_timeout` 30s. One counter, `profiler_gateway_connections_closed_total{reason, state}`, counts every end. | Every budget lets a healthy peer finish, and no budget races the collector's 40 s read timeout. One counter with one vocabulary replaces three counters whose labels differed from the state names. | yes: a session whose upstream stopped reading for 10 minutes is reset, where diag-proxy's limit is unknown | §8.3, §8.4, §11 |
| D16 | How do uploads reach the upstream? | A direct `http.Transport.RoundTrip` with `DisableKeepAlives`, fed by a pump goroutine through an `io.Pipe`. `decide()` and `finish()` write every answer. The static route keeps `httputil.ReverseProxy`. | `ReverseProxy` writes the status itself after `ModifyResponse` and forwards 1xx responses, so it cannot let `decide()` be the only writer. A body that cannot be replayed must not go over a pooled connection that nginx may close at the same moment. | no | §7.3, §7.4, §7.5 |
| D17 | Does a `DELETE` take a slot? | No. A passthrough `DELETE` always reaches the store. | A `DELETE` carries no body. With an HTTP store behind the dumps collector, a skipped `DELETE` leaves an old GC log snapshot behind while diagtools forgets its URL (TH101). | yes: under saturation a `DELETE` now reaches the store instead of getting 204 | §7.1 |
| D18 | What happens when a rule selects `passthrough` on a surface without an upstream? | The request or session is discarded, with a warn log at load time and `profiler_gateway_passthrough_without_upstream_total{surface}`. A shared rules file is never rejected for it. Only the extension's own `mode: passthrough` requires an upstream. | A shared file must be accepted or rejected the same way by both surfaces (N3), and a discard-only dumps surface is the scale-to-zero goal. | no | §6.2, §7.1, §8.3 |
| D19 | Does the gateway forward OTLP metrics and logs? | No. The `otlp` receiver feeds trace pipelines only. A metrics or logs export to 4317 or 4318 fails. An operator can add pipelines through `config:`. | diag-proxy forwarded 4317 and 4318 at L4, so any signal passed (unverified, confirm in G0/G6). The plan's goal is a trace switch, and G6 finds out whether any client sends other signals. | yes | §9.2, §16 |
| D20 | What is the default `connect_timeout`? | 5 s on both surfaces. It covers DNS, TCP, and TLS. | Go resolves the upstream name on every dial, and one lost DNS packet costs the resolver's 5 s attempt timeout. nginx resolves a static upstream name once, at load. | no | §7.3, §8.4 |
| D21 | Is a dumps serve failure after bind fatal? | No. It reports a permanent error status and logs at error. | A fatal status stops the whole Collector, trace pipelines included, the same reason the TCP accept loop is never fatal (V-F1). | no | §7.7, §12 |
| D22 | Who is blamed when the upstream ends a relaying session? | The agent, when the agent leg had sent nothing for at least 30 s: reason `agent_silent`, no upstream error. The upstream otherwise. | An agent that hit a mid-session failure abandons its socket without closing it, and the collector's 40 s read timeout then ends the session. Counting that as an upstream error makes `upstream_errors_total` track agent failures. | no | §8.5 |
| D23 | Does profiler-backend keep main's handling of a first command that is not a handshake and of a second handshake? | No. A non-handshake first command closes the connection with no reply, where main answers `ACK_ERROR_MAGIC`. A second handshake closes the connection, where main registers the pod again. | One handshake decoder serves both the collector and the gateway (§5.5), and a pod registered twice corrupts per-pod state. The real agent sends exactly one handshake, first. | yes, for clients other than the Java agent | §5.3, §5.5, P2 |

## 2. Goals, scope, and client facts

### 2.1 Goal

Replace the nginx-based diag-proxy with one image that carries three traffic classes and gives each a drop switch: stop
delivering a signal without touching the services that emit it, so the backend can scale to zero. The switch is per
trace protocol, and per source for dumps and profiler TCP (rules on namespace, service, pod, and dump type).

| Traffic | Today (diag-proxy, nginx; unverified, confirm in G0/G6) | In the gateway |
|---|---|---|
| OTLP 4317, 4318 | `stream` L4 forward, any signal | `otlp` receiver into trace pipelines only (D19) |
| Jaeger 14250, 14268 | `stream` L4 forward | `jaeger` receiver |
| Jaeger 14267 (TChannel) | `stream` L4 forward | none (§3, D7) |
| Zipkin 9411 | `stream` L4 forward | `zipkin` receiver |
| Dump upload, HTTP 8080 `/diagnostic/**` | `http` L7 proxy | `profiler_dumps` extension |
| Static downloads, HTTP 8080 `/api/v1/**` | `http` L7 proxy | `profiler_dumps` static route (D1) |
| Other HTTP paths on 8080 | forwarded, whether every path is forwarded is unverified | 404 (D1) |
| Profiler TCP 1715 | `stream` L4 forward | `profiler_tcp` extension |
| Probes 8888 | `/probes/live`, `/probes/ready`, `/health` | `health_check` extension, `/probes/ready` only (D2) |

### 2.2 Non-goals

- Listener TLS on any port, and upstream TLS settings or mTLS on the two profiler surfaces (`upstream_tls`). An `https`
  dumps upstream works only when its certificate chains to a root in the image's trust store. The dumps collector can
  serve TLS on 8080 with the `cloud-profiler-tls` certificates (`entrypoint.sh`, `nginx-https.conf`), whose CA the image
  does not trust. The trigger to add `upstream_tls` is a named installation that needs either case.
- A `reject` mode for TCP. `BLACK_LISTED_RESP` sets `isBlacklistedNS` (`Dumper.java:488`), and only a new `Dumper`
  clears it, which needs a JVM restart or a stop and start from the profiler UI.
- Byte-rate throttling of TCP. Backpressure stalls the agent's synchronous ack drain, and past 30 s the agent reconnects
  and resends its dictionary, so throttling costs more traffic than it saves.
- Per-stream drop on TCP (for example `trace` off, `calls` on). It needs protocol termination on both sides.
- Central topology, per-namespace caps, and `k8sattributesprocessor` (old plan §10.2, unchanged).
- The profiles signal, and OTLP metrics and logs (D19).
- A size check against diag-proxy's 1 MB request limit. The gateway streams.

### 2.3 What the new pull requests deliver, and what stays in G0, G5, and G6

The slices in §15 deliver `libs/wire` as a nested module, the two extensions, the chart with trace pipelines, committed
Collector checks, and the release of a `qubership-otec` image that contains both extensions.

| Stage | Owner of the work | Status in this plan |
|---|---|---|
| G0 stand checks | none | Not run. Defaults adopted (D7); the facts it would check are G6 items. |
| G1 traces, G2 dumps, G3 TCP passthrough, G4 TCP discard and rules | slices P1 to P13 | Delivered by this plan. |
| G5 OpAMP, dashboards, alerts | a later plan | Out of scope. Needs the P13 image. |
| G6 trace recipes and cutover | a later plan | Out of scope. §16 is its checklist and its entry condition. |

The cutover boundary: nothing in P1 to P13 takes over the `nc-diagnostic-agent` Service or changes an installation. The
chart installs under its own Service name. G6 owns the takeover.

### 2.4 Client facts the design depends on

Every row was verified in this repository unless the source column says otherwise. Section numbers name where the plan
relies on the fact.

| Fact | Source | Used in |
|---|---|---|
| diagtools treats 200, 201, and 204 as upload success. Any other status keeps the file and fails the scan tick. It reads only the status, never the response body. | `apps/agent/diagtools/utils/sender.go`, `checkStatus` | §7.5, D14 |
| diagtools treats 200, 204, 404, and 405 as `DELETE` success. It sends `DELETE` to remove an old remote GC log snapshot. | `sender.go`, `DeleteRemoteFile`; `actions/gclogdump.go:209` | §7.1, D17 |
| A failed scan upload backs off: the delay starts at one scan interval and doubles up to 32 scan intervals. A success resets it. | `diagtools/handlers/handlers.go:157-230` | §7.1, §16 |
| One failed upload ends the whole scan tick, so one file the upstream always rejects blocks every file behind it and keeps the backoff at its maximum. | `handlers.go`, `UploadFiles` returns the first error | §7.1, §7.4 |
| Pending files are pruned by age, `DIAGNOSTIC_UPLOAD_MAX_AGE` (48 h), and by total size, `DIAGNOSTIC_PENDING_MAX_BYTES`. The size default is 10 GiB (`10*1024*1024*1024`). An operator value accepts `K`, `M`, `G`, `T` as powers of 1000 and `Ki`, `Mi`, `Gi`, `Ti` as powers of 1024. | `diagtools/constants/constants.go:23`, `helpers.go:392-455` | Appendix B |
| A thread dump sent straight from memory has no file. A non-success answer loses it. It is sent from a `bytes.Reader`, so it declares a length. | `actions/action.go:166` | §7.5 |
| File bodies go through `io.Pipe`, so they are sent chunked with no `Content-Length`. | `sender.go:19,82` | §7.1 |
| The upload client's whole-request timeout is `DIAGNOSTIC_UPLOAD_TIMEOUT`, 5 minutes by default. An operator can raise it; values such as `30m` and `1h` are accepted. | `constants/helpers.go:378`, `helpers_test.go:495-509` | §7.3 |
| With `TLS_ENABLED=true`, diagtools uploads to `https://<host>:8443`, and `diag-bootstrap.sh` downloads over `https` on port 8080. | `constants/constants.go:32`, `scripts/diag-bootstrap.sh:38-44` | §16 |
| `diag-bootstrap.sh` downloads tools, and the agent in dev mode, from `http://<REMOTE_STATIC_HOST>:8080/api/v1/diagnostic/...`. | `diag-bootstrap.sh:4,44` | D1, §7.6 |
| `diag-bootstrap.sh` rewrites `esc-static-service` to `esc-collector-service` in its host unconditionally. The agent does it only as a fallback after a `ConnectException`. | `diag-bootstrap.sh:139`; `DefaultCollectorClient.java:205-212` | §9.6, §16 |
| diagtools takes the namespace from `CLOUD_NAMESPACE`, then `NAMESPACE`, then the service-account namespace file, else `unknown`. It puts the `_<start timestamp>` pod name in the URL when the pod name is known, else the host name. | `diagtools/constants/helpers.go:120-135` | §6.4 |
| The dumps collector's nginx serves `/diagnostic` from `DIAG_PV_MOUNT_PATH` with `dav_methods PUT` (PV mode), proxies it to `DIAG_HTTP_STORAGE_HOST` (HTTP storage mode), or answers 403 (no storage). `limit_except PUT {}` has an empty block and restricts nothing. `DELETE` gets 405 only in PV mode; in HTTP storage mode the store behind nginx decides. | `apps/dumps-collector/src/nginx/nginx.conf:45-50`, `entrypoint.sh:13-28` | §7.1, D3, D17 |
| The same nginx caps bodies at `client_max_body_size 10G`, uses `keepalive_timeout 65`, serves `/api/v1/profiler/agent/updates`, `/api/v1/diagnostic/agent/updates`, `/api/v1/profiler/tools`, and the docroot (which holds `/api/v1/diagnostic/...`), and answers `/health`, `/probes/live`, and `/probes/ready` on 8080. In PV mode it also proxies `/esc` and `/cdt`. With `TLS_CERT_DIR` set it serves TLS on 8080. | `nginx.conf`, `nginx-https.conf`, `entrypoint.sh:7-11,22` | §2.2, §7.4, §7.6 |
| A multipart `POST` from `heapdump.go` reaches a store that accepts only `PUT` in PV mode, gets 404 or 405, and diagtools retries it. | `entrypoint.sh:18` | §7.1 |
| The Java agent opens its socket and sends `GET_PROTOCOL_VERSION_V2` inside the `DefaultCollectorClient` constructor. If the version read throws, the constructor throws and the socket is never closed. The next attempt builds a new client and a new socket. | `DefaultCollectorClient.java:83-87,108-160` | §8.4 |
| Any mid-session failure (an ack timeout, a write or flush error) sets `needsReconnect`. `close()` then returns early without closing the socket, and `Dumper.close()` drops the client. Every such failure leaves an open, silent socket behind. | `DefaultCollectorClient.java:242-246,266,320,461`; `Dumper.java:438-441` | §8.4, §8.5, D22 |
| The agent socket read timeout is 30 s (`PLAIN_SOCKET_READ_TIMEOUT = 30000`; the comment beside it says 10 seconds and is wrong). The agent sets no write timeout, so a write to a peer that stopped reading blocks. | `ProtocolConst.java:10`, `DefaultCollectorClient.java:234` | §8.4 |
| `EndlessSocketInputStream` treats EOF as "no data yet", so a FIN makes the agent wait out its 30 s read timeout. A reset fails the read at once. | `EndlessSocketInputStream.java:59` | §8.5 |
| After a failure the dumper sleeps `DUMPER_RESTART_INTERVAL`, 10 s by default, drops its buffers, logs one warning until the next successful connect, and reconnects with a full dictionary resend. | `DumperThread.java:19,63` | §8.5, §16 |
| The agent sends exactly one handshake per socket, first, and never half-closes its socket (no `shutdownOutput` in `apps/agent`). | grep of `apps/agent` | §5.3, §8.5 |
| The agent uses TLS when an SSL port is configured (`ProtocolConst.SSL_SOCKET_PORT` is 1717), and plain TCP to 1715 otherwise. | `Dumper.java:332-348`, `ProtocolConst.java:6-7` | §16 |
| The agent takes the namespace from the `CLOUD_NAMESPACE` JVM property or env var, then `NAMESPACE`, then a file, else `unknown`. The service comes from `MICROSERVICE_NAME`, then `SERVICE_NAME`, then a name derived from the server name, else `unknown`. A JVM property can make the agent's namespace differ from diagtools' for the same pod. | `VariableFinder.java:20-55`, `DefaultCollectorClient.java:78-80` | §6.4 |
| The collector (`libs/wire/server`) applies a 40 s deadline to each read and a 2 s deadline to each write. `ConnectTimeout` (10 s) is used only by the emulator's dial. | `libs/wire/server/common.go:37-40`, `server_connection.go:433,447`; `emulator/connection.go:63` | §8.4 |
| On `main`, the collector dispatches any first command and answers an unknown command byte with `ACK_ERROR_MAGIC`. A second handshake registers the pod again. | `git show origin/main:libs/server/server_connection.go`, lines 125-215 | D23, §5.3 |
| `http.Transport` handles 100 Continue itself, drops other non-terminal 1xx responses unless a `Got1xxResponse` trace hook is set, and returns 101 as a final response. `httputil.ReverseProxy` installs that hook and forwards 1xx responses to the client. | Go 1.26 `net/http/transport.go`, `httputil/reverseproxy.go` | D16, §7.5 |
| `RoundTrip` may close the request body in another goroutine after it returns. | Go 1.26 `net/http/client.go`, `RoundTripper` doc | §7.3 |
| The running diag-proxy serves `/probes/live`, `/probes/ready`, and `/health` on 8888, forwards trace ports at L4, has no listener TLS, uses a 1 s upstream connect timeout, and originates mTLS to its upstream with `ESC_SSL_ENABLED=true`. | `qubership-diag-proxy`, checked during the PR #1075 review; unverified, confirm in G0/G6 | D2, D19, §2.2, §16 |
| Whether diag-proxy's nginx ends a failed upstream dial on 1715 with a FIN or a reset, and which `proxy_timeout` its `stream` blocks use (nginx defaults to 10 minutes). | unverified, confirm in G0/G6 | §8.4, §8.5 do not rely on it |

## 3. Decision record

The decisions below hold for the whole rewrite. The "Since" column names the old plan section or the finding the
decision comes from.

| Area | Decision | Reason | Since |
|---|---|---|---|
| Packaging | Ship in the existing `qubership-otec` distribution. No second distribution. | It already carries the trace receivers, `batch`, the OTLP exporter, `health_check`, image CI, and Renovate (unverified, confirm in G0/G6). | old §1 |
| Code location | `apps/gateway` in this repository, a nested Go module that the distribution pins by tag. | The extensions live with the protocol code they wrap. | old §1 |
| Component types | Two extension types, `profiler_dumps` and `profiler_tcp`, sharing one rules package. | A component type cannot contain a slash, and one union type needs fields documented as ignored on the other surface. | old §3.3 |
| Why extensions | Extensions, not receivers or exporters. | A pipeline would decode the profiler protocol into `pdata` and ack before the backend accepted the data. | old §3.1 |
| Topology | Per-namespace drop-in for diag-proxy. Central mode stays deferred. | Matches today's deployment. | old §10 |
| TCP modes | `passthrough` and `discard`. | §2.2 for `reject`. | old §5.2 |
| Gateway-initiated TCP end | Every end the gateway causes is a TCP reset, except the end of an established discard session. | A FIN makes the agent wait out its 30 s read timeout; a reset makes it retry after its 10 s restart interval. | `a1883908`, `d1b9224d` |
| Passthrough close | The agent leg gets a FIN only when the agent finished first and both copies ended cleanly. Every other end resets it. | §8.5 | `d1b9224d`, V-F2 |
| Upstream ends a session | When the upstream leg ends, the gateway resets the agent leg. | Nothing can answer the agent any more, and an agent that hit a failure leaves its old socket open. | `6777865c` |
| One owner per timeout | Each surface has one watchdog that owns every budget of an exchange or session. Transport and dialer timeouts stay unset; the watchdog cancels the context they run under. `http.Server` owns only the header and keep-alive timeouts before an exchange starts. | Two owners of one timeout fire in a race, and the loser's metric or log is wrong. | §7.3, §8.4 |
| TCP deadlines | Every state has a budget a healthy peer never reaches, and no budget equals a peer's timeout. | The Java agent leaks a socket per timed-out version read and per mid-session failure, so a frozen upstream would hold one slot per agent attempt (K-T3). | §8.4 |
| Dump deadlines | Each leg of an exchange has its own phase and budget, and an expiry aborts only the leg that stalled. | A stalled leg holds a slot (V-F3, K-T2), and an abort of both legs makes a 502 unwritable. | §7.3 |
| No listener connection limit on dumps | No `LimitListener` or listener-wide budget. | Every socket already has a phase budget, and `LimitListener` queues connections in the kernel backlog instead of refusing them (TH42). | TH42 |
| No whole-request ceiling on dumps | No timeout covers a whole exchange. | diagtools' `DIAGNOSTIC_UPLOAD_TIMEOUT` is the ceiling. A gateway ceiling would cut a slow, moving 10 GB upload (B-F75). | B-F75 |
| Dump answers | 204 for every upload the gateway chooses not to forward; the upstream status unchanged in passthrough, except an early 2xx; 502 on an upstream fault before a status; 503 for an `hprof` upload that found no slot (D9); no status at all when the client fails. | §7.5 | old §4.2, D3, D9 |
| Shedding | Never answer 413 or 429 to shed load. The only shed status is 503 for an `hprof` upload that waited out `slot_wait_timeout`, sent before any body byte is read. | A non-2xx keeps the file and blocks the scan tick. For a heap dump that is the intended effect (D9). | old §4.2, D9 |
| Drain before answering | Every admitted upload is read to its end before the gateway answers it. Answers sent before the exchange reads the body (400, 404, 405, and the 503 of D9) go through the reject path. | Answering mid-body could surface as a broken pipe and a retry of a file the gateway accepted. G0 never tested the alternative (D7). | old §4.2 |
| `DELETE` | Never takes a slot; a passthrough `DELETE` always reaches the store (D17). | It has no body, and skipping it loses a cleanup in HTTP storage mode (TH101). | TH101 |
| Redirects | A 3xx from the upstream passes through and counts as `upstream_rejected`. | diagtools does not treat it as success (TH116). | TH116 |
| Second handshake | A second `GET_PROTOCOL_VERSION_V2` on one connection closes it with no reply, in `libs/wire/server`. The passthrough path does not police it. | The gateway routed the connection by the first handshake. In passthrough, the upstream collector applies the same rule (TH41). | `608f1f57`, TH41, D23 |
| Rules files | A separate mounted file, watched with `fsnotify` on its directory. A mode change closes the affected TCP sessions. | A Collector config change restarts every component and drops every agent connection. A rule that applied only to new connections would never take effect on a pod-lifetime connection. | old §8.2 |
| Sizes | Plain bytes or IEC suffixes only (`KiB`, `MiB`, `GiB`, `TiB`). | profiler-backend reads `MB` as a power of 1024 and diagtools reads `M` as a power of 1000. | `ef17dd3b`, V-F14 |
| Metric names | Counters carry `_total` in the name and set no OpenTelemetry unit. | The Collector's Prometheus endpoint adds no suffix (unverified, confirm in G0/G6; the P12 exposition check confirms it). | PR #1075 |
| No `service` label | No metric carries `service`. | Unbounded cardinality in central mode (TH88). | TH88 |
| No `upstream_tls` | Not in v1 on either surface. | §2.2. | D7 |
| Port 14267 | Dropped. | The `jaeger` receiver has no TChannel protocol. G6 checks for clients. | old §6.3, D7 |
| Discard sink deadlines | The TCP discard sink uses the collector's `DefaultAgentTimeout` and `DefaultRequiredRotationSize`. | A discarded agent sees the same peer behavior as a real one (V-F33). | `f199fe4d` |
| Checksum annotation | The pod's config checksum covers the Collector config only, not the rules. | A rules change must not roll the pods. | `d2b66af8` |
| Accept and serve errors | Retry any TCP accept error with backoff; never report a fatal status from either extension after `Start`. | A fatal status stops the whole Collector, trace pipelines included (V-F1, D21). | `d5e01c8d` |
| Upstream URL logging | Log the upstream only through `URL.Redacted()`, and reject userinfo at validation. | Credentials in a URL would reach the logs (TH74). | TH74 |
| Rules before bind | The first rules load completes before an extension binds its listener. | The first request or session must see the file's rules, not only the inline ones. | §6.5 |

### 3.1 Rejected alternatives that still hold

| Alternative | Why not | Finding |
|---|---|---|
| A listener-wide connection limit on `profiler_dumps` | See the decision record. | TH42 |
| A whole-request timeout on uploads | See the decision record. | B-F75 |
| Detecting a second handshake in passthrough | The upstream applies the rule itself, and parsing past the handshake breaks "no parsing in passthrough". | TH41 |
| A status pass-through with exceptions beyond §7.5 | The outcome table is the complete list of exceptions. | TH83 |
| Combining an upstream base path with a query string | A base path is allowed and prefixed; a query or fragment in `upstream` is a validation error. | TH86 |
| Rewriting the legacy dependency guides | P1 updates only their paths. The nested-module workflow lives in `libs/wire/README.md` (§4.3). | TH89 |
| A nil logger meaning "no logging" | A nil `ConnectionOpts.Logger` means the existing stdout logger, so profiler-backend keeps its behavior. | TH93 |
| Deduplicating loads across a failure | A failed load forgets the last good content, so restoring it reloads. | TH94 |
| Calling `t.Fatal` from a fixture goroutine | Helpers report through channels (§14.1). | TH99 |
| Copying discard payloads into a cheaper path | The discard sink reads through `libs/wire/server` so the agent sees the real protocol. | TH115 |
| Counting one TCP close twice | One close claim per session (§8.3). | TH117 |
| A fatal callback on either surface | Neither extension reports a fatal status after `Start` (§7.7, §8.1). | TH57, TH119 |
| Optional watcher callbacks | Every callback is required and checked at construction (§6.5). | TH120 |
| OR semantics between rule keys | Keys combine with AND; the README states it. | TH122 |
| Reserved Helm label keys | The chart uses the standard `app.kubernetes.io/*` keys only. | TH107 |
| The `replaces` fallback for the module path | Untested, and it drags the root module's requirements into the distribution's version selection. | old §3.2 |
| A standalone binary plus a stock Collector sidecar | The `internal/` packages run under a plain `main.go` if the gateway ever leaves the distribution. | old §13 |
| Shipping the chart in `docker-transfer` before an image can run it | G6 adds it. | V-F23 |
| `httputil.ReverseProxy` for uploads | It writes the status itself and forwards 1xx responses (D16). | plan review |
| A pooled upstream connection for uploads | A body read from a pipe cannot be replayed after a race with nginx's keep-alive close (D16). | plan review |
| A chart value for OTLP metrics and logs pipelines | `config:` already adds pipelines (D19, D11). | plan review |

## 4. Architecture and module layout

### 4.1 Repository layout

```text
qubership-profiler-agent/
  libs/wire/                     nested module github.com/Netcracker/qubership-profiler-agent/libs/wire
    common/ io/ log/ protocol/ server/
    emulator/ emulator/wire/ emulator/emutest/
  libs/emulator/vdumper/         stays in the root module; its tests import libs/parser
  apps/gateway/                  nested module github.com/Netcracker/qubership-profiler-agent/apps/gateway
    internal/units/              IEC ByteSize
    internal/rules/              model, Load, For, Eval, watcher; no Collector imports
    internal/ruleswatch/         watcher to componentstatus and metrics wiring; imports the Collector
    internal/telemetry/          metric families both surfaces share
    internal/dumps/              HTTP listener, upload pump, exchange watchdog, outcome, static route
    internal/tcp/                TCP listener, session state machine; no Collector imports
    internal/testkit/            shared test helpers and fault-injecting fixtures (§14)
    extension/profilerdumps/     factory, config, Validate, lifecycle
    extension/profilertcp/       factory, config, Validate, lifecycle
    test/otelcol-builder.yaml    ocb manifest for the smoke test (P12)
  deploy/charts/gateway/         Helm chart running the qubership-otec image
    ci/otelcol-traces.yaml       ocb manifest for the traces-only validation (P4)

qubership-open-telemetry-collector/
  builder-config.yaml            gains nop, memory_limiter (Collector PR #233), then the two extensions (P13)
```

Import rules, checked by `depguard` in the gateway's golangci-lint config:

- Only `extension/*` and `internal/ruleswatch` import `go.opentelemetry.io/collector/*`.
- The extension packages import `component`, `componentstatus`, and `extension`. `confmap` appears in tests only.
- `internal/*` imports nothing from the root module. `libs/wire` imports nothing from the root module, tests included.

### 4.2 Why `libs/wire` is a nested module

The root module is named `github.com/Netcracker/qubership-profiler-backend`. A separate repository with that name holds
a stale copy of `libs/`, and Go ignores `replace` directives in dependencies. An extension that imported the root module
would make the distribution build fetch the stale repository with no error. The root also carries `v4.x` tags without a
`/v4` suffix, which Go cannot use as versions.

`libs/wire` gets a correct module path and a small dependency graph: `testify` and `golang.org/x/sys` (the emulator's
readability probes), at or below the distribution's versions (§4.6). It uses the standard `errors` package, because the
distribution does not require `github.com/pkg/errors`. The distribution build never sees parquet, PostgreSQL, S3, or
Kubernetes requirements. `libs/wire/README.md` states the membership rule: a package belongs there only if an outside
consumer needs it.

The root `go.mod` requires `libs/wire v0.0.0` and replaces it with `./libs/wire`. The root module is never consumed from
outside, so the backend always builds against the tree, and a protocol change lands in one commit with its backend
callers. `golang.org/x/sys` drops to indirect in the root `go.mod`.

Dockerfiles that copy `libs/` whole pick up `libs/wire/go.mod`. A Dockerfile that copies selectively must copy
`libs/wire/go.mod` and `go.sum` before `go mod download`; `libs/wire/README.md` says so, and P1 builds the
`dumps-collector` and `profiler-backend` builder stages to prove it.

### 4.3 Release order

`apps/gateway/go.mod` requires a tagged `libs/wire` with no `replace`. A gateway change that needs a `libs/wire` change
therefore waits for a `libs/wire` tag. `libs/wire/README.md` carries this procedure.

1. Merge the `libs/wire` change and tag `libs/wire/vX.Y.Z` on `main`. Go requires the directory prefix in the tag.
2. Verify from an empty directory: `go list -m github.com/Netcracker/qubership-profiler-agent/libs/wire@vX.Y.Z`.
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

Tags are pushed by hand. No workflow in this repository triggers on a tag push, so step 2 is the only check. A tag is
immutable once the Go module proxy has seen it: a bad tag is fixed by a new patch tag, never by moving or deleting the
old one.

The rewrite lands as one pull request (§15), so no `libs/wire` tag exists while the gateway code that needs it is
written. Until that first tag, `apps/gateway/go.mod` requires `libs/wire v0.0.0` and replaces it with
`../../libs/wire`, the way the root module does. Go ignores the `replace` when the distribution imports the gateway
module, so a distribution build needs the tag: after the merge, P3 tags `libs/wire/v0.1.0`, and P13 removes the
`replace` and requires that tag before it tags the gateway.

Collector PR #233 (`Netcracker/qubership-open-telemetry-collector#233`) supplies `nopexporter` and
`memorylimiterprocessor` (unverified, confirm in G0/G6). The trace-only chart (P4) needs both. The extension entries in
step 5 are a separate distribution change that can start only after step 4. If PR #233 is not released when P13 starts,
P13's distribution pull request adds those two entries as well. The gateway maintainers own that coordination with the
distribution team.

An incident fix takes two releases, one per repository. The plan accepts that cost (§17).

### 4.4 Shared vocabulary

| Term | Meaning |
|---|---|
| surface | One of the two profiler listeners: `dumps` (`profiler_dumps`) or `tcp` (`profiler_tcp`). |
| exchange | One HTTP request on `profiler_dumps` that passed the path and method checks, from its first body byte to the answer. |
| session | One agent connection on `profiler_tcp`, from accept to close. |
| leg | One of the two connections an exchange or session uses: the client or agent leg, and the upstream leg. |
| phase | What a leg of an exchange is waiting for, which selects its budget (§7.3). |
| state | The position of a session in the state machine (§8.3). Metric labels use the state names. |
| budget | The longest time a phase or state may go without progress, or in total where the table says absolute. |
| watchdog | The per-exchange or per-session owner of every budget. |
| slot | One of `max_concurrent_uploads` or `max_connections`. |
| identity | The `{namespace, service, pod}` triple a listener matches rules against. A key may be absent. |

### 4.5 Thin adapters

The `internal/` packages depend on nothing from the Collector, so the same code runs under a short `main.go` if the
gateway ever leaves the distribution. The extensions ship in every `qubership-otec` image, including installations that
never configure them. Their factories open no socket and start no goroutine until `Start`; `New` may allocate the
server and transport structures. The old claim "allocate nothing until started" was false (TH128).

### 4.6 Version policy (D5)

- `apps/gateway/Makefile` records `OTEC_REF`, the `qubership-otec` tag whose `builder-config.yaml` is the baseline.
- The CI target `gateway-version-check` checks out that ref, builds its `ocb` manifest as is and with the two extension
  entries added (a local `replace` to the working tree), and compares the two builds: `go list -m all`, and the `go` and
  `toolchain` lines of the generated `go.mod`. Any added, raised, or removed module fails the check. The check runs on
  every pull request that touches `apps/gateway/**` or `libs/wire/**`.
- The `go` directive of `apps/gateway` and `libs/wire` stays at or below the distribution's. The check above catches a
  higher one. The branch's `go 1.26.0` is replaced in P1 and P5 by the distribution's line at `OTEC_REF`.
- The gateway's CI jobs read their Go version from `apps/gateway/go.mod` (`go-version-file`), never from the root or
  `apps/agent/diagtools`.
- A distribution bump updates `OTEC_REF` and the gateway's requirements in one gateway pull request, then follows §4.3.
- `renovate.json` gains a `packageRules` entry that disables the `gomod` manager for `apps/gateway/go.mod` and
  `libs/wire/go.mod`, with a description naming this section. Their requirements move only with `OTEC_REF`. A security
  fix in one of them is a manual pull request that the version check still gates.
- The distribution repository groups the gateway module with its Collector bump in Renovate. That change belongs to P13
  and needs the distribution team's agreement.

### 4.7 One module list for build and CI

The root `Makefile` defines `GO_MODULES := . libs/wire apps/gateway`. `apps/agent/diagtools` is built by Gradle and
stays out of the list. Every tool reads the list or is checked against it:

- `make test-go` runs `go test ./...` in each module; `make test-go-race` adds `-race`, which needs cgo, so only CI runs
  it.
- CI runs one test step per module with coverage and uploads every profile; `setup-go` caches every `go.sum`.
- golangci-lint runs once per module with the repository config, because `VALIDATE_GO_MODULES` is off in super-linter.
- `codecov.yml` has one path fix per module (three modules share the `qubership-profiler-agent` prefix, so a bare-prefix
  rule maps `libs/wire` under `apps/agent/`).
- `AGENTS.md` and `WORKFLOW.md` name the nested modules and their test commands.
- `go vet` runs with `-tags smoke,smoke_realagent,smoke_realagent_v313,adversarial,integration` in the root module, so
  build-tagged tests under `libs/tests` keep compiling.

The CI target `go-modules-check` fails when `find . -name go.mod` (outside `apps/agent`) differs from `GO_MODULES`, or
when `codecov.yml`, `AGENTS.md`, or `WORKFLOW.md` does not name a listed module.

Required checks: a workflow filtered by `paths` never reports on an unrelated pull request, so a required check of that
kind blocks it. The gateway's merge gates therefore run in one workflow without a `paths` filter. Its first job computes
which paths changed; the gate jobs run when their paths changed and are skipped otherwise; a final aggregate job, the
only required check, succeeds when every gate job succeeded or was skipped. `backend-kind-smoke.yaml` keeps its filter
and is not required.

## 5. `libs/wire` changes

### 5.1 Packages that move

`common`, `io`, `log`, `protocol`, `server`, and the agent emulator (`emulator`, `emulator/wire`, `emulator/emutest`)
move from `libs/` into `libs/wire`. About 200 files across `apps/dumps-collector`, `apps/profiler-backend`, `libs/*`,
and `tools/*` get mechanical import rewrites. `docs/design/01`, `03`, `06`, `profiler-plan.md`, `virtual-dumper.md`, the
load-testing docs, and the paths in `docs/dev/how-to-update-dependencies.md` are updated. Comments that name the old
paths, such as the one in `libs/tests/helpers/wire/traces.go`, are updated too (V-F12). The move changes no behavior.

`server.DefaultAgentTimeout` (connect 10 s, session 60 s, read 40 s, write 2 s) moves from
`apps/profiler-backend/cmd/collect.go` into `libs/wire/server`, next to `DefaultRequiredRotationSize`, so the gateway's
discard sink and the collector share one definition of each (V-F33).

### 5.2 Service lifecycle

`Start` and the new `ServeConn` share one private `serve(c)`:

1. Under the service lock: if `stopped` is set, close `c` and return. Otherwise register the handler in `active` and
   call `conns.Add(1)`.
2. Run the handler.
3. In one deferred block: remove the handler from `active` under the lock, then `conns.Done()`.

`Start` calls `serve` for each accepted connection in its own goroutine; `ServeConn` calls it on the caller's goroutine.
PR #1075 copied the registration into `ServeConn` instead, and `Start` added to the wait group outside the lock without
re-checking `stopped` after `Accept` (`services.go:60-67`), so `Stop` could miss a connection accepted just before it
(B-F64).

`ConnectionHandler.Close` runs its body once through `sync.Once` and then closes a `closed` channel. Every caller
returns only after the socket is closed. PR #1075 guarded it with an atomic swap, so a second caller could return before
the first had closed the socket (B-F67). An already-closed socket (`net.ErrClosed`) is logged at debug, not error,
because the gateway closes a discard connection under the handler on reload or shutdown.

| Caller action | Server behavior |
|---|---|
| `Start` | Binds, accepts, and serves each connection through `serve`. |
| `ServeConn(ctx, c)` | Serves one connection accepted elsewhere, through `serve`. Needs `PrepareServer` only, not `Start`. `c` must deliver the agent's stream from its first byte. Returns when the connection ends. |
| Caller closes `c` | The handler's read fails, the handler exits, `PodDisconnected` runs, `Close` logs at debug. |
| `Stop()` | Sets `stopped`, closes the TCP listener if `Start` ran, closes every registered handler, and waits for all of them, `PodDisconnected` included. |
| `ServeConn` after `Stop` | Closes `c` and returns at once. |
| Concurrent `Close` calls | Every caller returns after the socket is closed. |
| The `ctx` passed to `ServeConn` | Carries logging fields and is passed to listener callbacks and to the host logger. Canceling it does not interrupt socket I/O; to end a session, close `c` or call `Stop` (B-F82). |
| `ConnectedPod.RestartTimeMs` | Taken when `serve` starts, that is at hand-off. For a gateway connection that is after the handshake read, at most `handshake_timeout` after the TCP accept (B-F79). |

`ServeConn` owns `c` and closes it before it returns (TH62). The package doc and
`docs/design/06-wire-protocol-server.md` §6 state this table once; Go comments do not cite callers or plan sections.

### 5.3 Second handshake and the first command

A second `GET_PROTOCOL_VERSION_V2` on one connection closes it with no reply and registers no second pod. A first
command other than `GET_PROTOCOL_VERSION_V2` closes the connection with no reply (§5.5). Both are changes from `main`
(D23): `main` registers the pod again on a second handshake and answers an unknown first byte with `ACK_ERROR_MAGIC`.
P2 adds both rules to the teardown table in `06-wire-protocol-server.md` §6 and lists them in its description.

### 5.4 Logger owned by the host

`ConnectionOpts.Logger` is an interface with two methods: `Enabled(ctx, level) bool` and `Log(ctx, level, msg string)`.
The server calls `Enabled` before formatting a record and `Log` after. The context carries the connection's logging
fields (pod, service, namespace), and the adapter adds them to the record. A nil `Logger` selects the existing stdout
logger with the context level, so profiler-backend is unchanged.

The gateway's adapter maps `Enabled` to the zap core's `Enabled` and `Log` to the matching zap method (`ERROR` to Error,
`WARNING` to Warn, `INFO` to Info, everything else to Debug). The Collector's log level therefore decides which wire
records appear (D10). This replaces PR #1075's `log.WithSink`, which carried the sink in the context while the level
filter stayed on the wire side and dropped every debug record (B-F89). The adapter must be safe for concurrent use; zap
is.

The exported logging functions in `libs/wire/log` keep their printf signatures. Route formatting through a non-exported
function that takes the format as a variable, so `go vet` does not classify the exported functions as printf wrappers
and start failing existing callers that pass a non-constant format. One comment at that function states the reason.

### 5.5 One handshake decoder

`libs/wire/protocol` exports `ReadHandshake(r)`, which reads command `0x14` (`GET_PROTOCOL_VERSION_V2`), the client
version, and the `pod`, `service`, and `namespace` strings through `libs/wire/io.TcpReader`, and returns them with an
error. Any other first byte, including the legacy `0x08`, is an error. Both `libs/wire/server` and `profiler_tcp` use
it, so the two cannot disagree on framing (TH92). `TcpReader` caps each string at `DataBufferSize` (1 KB), so a hostile
length cannot allocate much. The gateway ignores the client version (TH126).

### 5.6 What `docs/design/06-wire-protocol-server.md` gains

- §1: "stamps `restartTime` at accept time" gains the hand-off case from §5.2.
- §6: the teardown table gains the second-handshake and non-handshake-first rows (§5.3) and a short subsection with the
  §5.2 lifecycle table. The `ErrClosed` log level moves from error to debug.
- The status line names `libs/wire/server` as conforming, with `ServeConn` and the logger interface.

## 6. Rules

### 6.1 Syntax

```yaml
rules:
  - match:
      service: "chatty-*"           # glob (path.Match); evaluated by profiler_tcp only
    mode: discard
  - match:
      namespace: "load-test-*"
      dump_type: [hprof]            # evaluated by profiler_dumps only
    mode: discard
  - match: { namespace: "billing" }
    mode: passthrough               # both surfaces evaluate this rule
```

- Keys: `namespace`, `service`, `pod` (globs in `path.Match` syntax), and `dump_type` (a list of `hprof`, `td`, `gc`,
  `other`). An omitted key matches anything. Keys combine with AND.
- `mode`: `passthrough` or `discard`.
- The file has one YAML document with one top-level key, `rules`. Unknown keys are errors.
- The old plan's example combined `service` and `dump_type` in one rule. No surface evaluates both keys, so that rule
  applied nowhere (K-T5). The example above replaces it.

### 6.2 Validation: whole file first, then per surface

`rules.Load(data)` validates every rule without reference to a surface, so a shared file is accepted or rejected the
same way by both extensions (N3). Errors name the rule by its 1-based position. `Load` fails when:

- the file has a second YAML document (`22586bc1`), or a key no surface knows;
- a rule's `mode` is not `passthrough` or `discard`;
- a glob is invalid (`path.Match(p, "")` returns an error);
- `dump_type` is an explicit empty list (it would otherwise match every type, TH103), or names an unknown type;
- no single surface evaluates all of the rule's keys (`service` together with `dump_type`, K-T5).

An omitted `dump_type` is normalized to "any" at load. Evaluation then never meets an empty list, and the "empty means
any" meaning exists in one place (B-F83). An empty file means no rules.

`File.For(surface)` then keeps the rules whose keys the surface evaluates and counts the rest as skipped. It has no
error path: nothing about a surface can make a valid file invalid. The result is immutable; a reload swaps a pointer to
a new one (TH64).

A kept `passthrough` rule on a surface without an upstream resolves to `discard` (D18). The load that applies such a
file logs one warn naming the rules, and every request or session that a rule sends to `discard` this way adds
`profiler_gateway_passthrough_without_upstream_total{surface}`. PR #1075 rejected the file for that surface instead
(TH59), which made the same shared file valid for TCP and invalid for a discard-only dumps surface.

| Surface | Keys it evaluates |
|---|---|
| `dumps` | `namespace`, `pod`, `dump_type` |
| `tcp` | `namespace`, `service`, `pod` |

Inline `rules` in an extension's config go through `Load` and then `For` for that extension's surface, and every inline
rule must be kept: an inline rule with a key of the other surface is a validation error, because inline rules are never
shared.

### 6.3 Evaluation

`Policy.Eval(identity)` returns the first matching file rule, else the first matching inline rule, else the default
`mode`. A rule that names a key the identity lacks never matches, whatever its glob, so `namespace: "*"` does not match
a path without a namespace (§6.4). File rules sit behind an atomic pointer; inline rules and the default are fixed after
`Start`.

### 6.4 Identity: where each listener gets its keys

Each listener builds `Identity{Namespace, Service, Pod}` in one adapter. Each field is a value plus a presence flag; an
absent field is not the empty string, because `path.Match("*", "")` is true. The README carries this table.

| Key | `profiler_tcp` | `profiler_dumps` |
|---|---|---|
| `namespace` | The handshake's namespace string: the agent's `CLOUD_NAMESPACE` JVM property or env var, then `NAMESPACE`, then the namespace file, else `unknown`. Always present. | URL segment 1 after the prefix, which diagtools builds from `CLOUD_NAMESPACE`, then `NAMESPACE`, then the service-account file, else `unknown`. Absent when the path does not have nine segments (§7.2). |
| `service` | The handshake's service string: `MICROSERVICE_NAME`, then `SERVICE_NAME`, then a name derived from the server name, else `unknown`. It is not necessarily the Kubernetes Service name. Always present. | Absent. Rules with `service` are TCP-only. |
| `pod` | The handshake's pod string cut at the first `_`. Always present. | URL segment 8 cut at the first `_`. Absent when the path does not have nine segments. |
| `dump_type` | Absent. | From the last path segment (§7.2). Always present. |

The pod cut exists because both clients append `_<start timestamp>` when they know the pod name, and a Kubernetes pod
name cannot contain `_`. diagtools falls back to the host name without a suffix; the cut leaves that unchanged. The
upstream still receives the full name.

A JVM property can make the agent's namespace differ from diagtools' namespace for the same pod. A shared exact
`namespace` rule can then route that pod's profiler traffic and its dumps differently (B-F78). The README states this
next to the table; the plan does not try to reconcile the two sources.

### 6.5 Watcher

One `ruleswatch.Start(opts)` serves both extensions. Its callbacks (`OnLoad`, `OnError`) are required and checked when
it is constructed, which returns an error for a nil callback (TH120).

| Behavior | Rule |
|---|---|
| What is watched | The file's directory, with `fsnotify`. Kubernetes updates a ConfigMap mount by swapping a `..data` symlink, and a `subPath` mount is never updated. |
| Debounce | Max-wait, 200 ms. The first event after a load schedules one re-read 200 ms later; events before it fires join that re-read and do not postpone it (B-F87). |
| Watch error | Reported through `OnError` and schedules a re-read, because events may have been lost (`ErrEventOverflow`, V-F25). |
| Change detection | Load only when the bytes differ from the last successful load. A failed read or parse forgets the last good bytes, so restoring them counts as a change. |
| Failure | `OnError` runs; the previous rules stay active. |
| First load | Runs inside the extension's `Start`, before the listener binds. A failed first load does not fail `Start`. Until the first success, only inline rules and the default mode apply, and the status is `RecoverableError` (TH90). |
| Order within a successful load | Apply the rules, then record the reload metric, then report the status. A test that waits for the status therefore sees the rules applied (TH110). |
| Close | Idempotent; waits for the loop goroutine. A callback must not call it. |

`OnLoad` for `profiler_tcp` runs `Reevaluate` (§8.8) after applying the rules.

Kubelet takes up to about a minute to update a mounted ConfigMap. The README states this as the expected delay between a
`kubectl apply` and a reload.

### 6.6 Status and metric wiring

`internal/ruleswatch` is the only internal package that imports the Collector. On a successful load it applies the
rules, adds `profiler_gateway_rules_reload_total{result="success"}`, logs at info with the kept and skipped counts and
the count of passthrough rules that resolve to discard (D18), and reports `StatusOK` if the previous status was an
error. On a failure it adds `result="failure"`, logs at warn, and reports a recoverable error.

Whether the distribution's health check extension reflects component status is unverified (confirm in G0/G6). If it
does not, a broken rules file is visible only in the warn log and in `rules_reload_total{result="failure"}`, and the
README gives the alert: any increase of that series over 10 minutes.

## 7. `profiler_dumps`

### 7.1 Request flow

1. Headers: `http.Server.ReadHeaderTimeout` = `read_header_timeout`.
2. A non-canonical path gets 400. Canonical means `RawPath` is empty and `path.Clean(p)` equals `p`, or `p` without a
   trailing slash. The gateway forwards the request URI unchanged, and nginx would normalize such a path to a namespace,
   pod, or location the rules never saw. diagtools never builds one.
3. Static route: a `GET` or `HEAD` under one of `static_path_prefixes` goes to §7.6.
4. A path outside `path_prefix` gets 404. The prefix matches as the prefix itself or `prefix/...`.
5. A method outside `allowed_methods` gets 405 with an `Allow` header.
6. Steps 2, 4, and 5 answer through the reject path: set a read deadline of `read_header_timeout` on the connection,
   add `Connection: close`, and write the status. net/http reads an unread body after the handler returns, and the
   server has no body deadline of its own (TH102). These answers precede the body and are never success statuses.
7. The exchange starts: a record (§7.5) and a watchdog (§7.3).
8. Identity and dump type from the path (§7.2), then `Policy.Eval`. A `discard` result, including a passthrough rule on
   a surface without an upstream (D18), drains the body and answers 204, outcome `discarded`. No slot is taken (D13).
9. A passthrough `DELETE` goes to the upstream at once, with no slot and no cap (D17).
10. Size cap for the dump type: `max_body_size_per_type[type]` if set, else `max_body_size`. A declared
    `Content-Length` over the cap drains and answers 204, outcome `over_cap`, without a slot and without dialing.
11. Slot: wait up to `slot_wait_timeout` for one of `max_concurrent_uploads`, reading nothing from the client (D9). If a
    slot frees, continue. If none does, the outcome is `over_concurrency`: an `hprof` upload gets 503 through the
    reject path, before any body byte is read; any other type is drained and gets 204.
12. Passthrough: the pump and the direct round trip of §7.3 and §7.4.

A multipart `POST` is forwarded raw with its `Content-Type`, never parsed (`ParseMultipartForm` would buffer parts and
spill to temp files). The PV-mode store answers 404 or 405 and diagtools retries; that is an upstream gap the gateway
does not paper over.

Over-concurrency and rule-discard drains run outside the slot, and nothing bounds how many run at once. Each is bounded
by the no-progress budget of the drain phase and, for a slow client that keeps sending, by the client's own
`DIAGNOSTIC_UPLOAD_TIMEOUT`. diag-proxy forwarded the same uploads with no bound at all (TH42, N5).

### 7.2 Path parsing and dump type

After the prefix, a dump path has exactly nine segments:
`{namespace}/{yyyy}/{MM}/{dd}/{HH}/{mm}/{ss}/{pod}/{file}`. A path with another segment count has no namespace and no
pod in its identity, so a rule that names either key never matches it, not even with `*` (§6.3, V-F10).

The dump type comes from the last segment, whatever the segment count:

| File name | `dump_type` |
|---|---|
| contains `.hprof` | `hprof` |
| ends with `.td.txt` | `td` |
| is `gc.log` or starts with `gc.log.` | `gc` |
| anything else, including core files and `hs_err` logs | `other` |

### 7.3 Upload pump and exchange watchdog

**The pump.** One goroutine per passthrough upload, the pump, is the only reader of the client body. It reads into a
pooled 32 KiB buffer, counts bytes received, checks the cap, and writes to an `io.Pipe` whose reader is the request body
the transport consumes. `io.PipeWriter.Write` returns only when the transport has read the bytes, so the bytes the
transport read are the bytes forwarded, counted at the pipe reader. The transport never touches the client socket, so
no two goroutines ever read the client body, including after `RoundTrip` returns.

When forwarding stops early (an upstream fault, an early answer, the cap reached), the gateway closes the pipe reader
with that reason. The transport's next read fails at once and it abandons the request. The pump's pending write fails,
and the pump switches to draining: it keeps reading the client to EOF and discards the bytes.

**The watchdog** keeps one timer per leg and one mutex. Every record field (§7.5) is written under that mutex.

- A leg's timer runs only while the exchange waits on that leg. While the pump is blocked in a client read, the client
  timer runs. While it is blocked writing to the pipe, the upstream timer runs. Either blocked state is visible to the
  watchdog, which is how an expiry knows which side stalled.
- A completed read or write on a leg re-arms that leg's timer with its phase budget. An absolute budget is not re-armed.
- `finish()` marks the watchdog finished under the mutex and stops both timers. A timer that fires after that takes the
  mutex, sees the finished state, and does nothing.

| Leg | Phase | Budget key | Default | Runs while | Progress | On expiry |
|---|---|---|---|---|---|---|
| client | request headers | `read_header_timeout` (`http.Server`, before the exchange) | 10s | headers arrive | none (absolute) | `http.Server` closes the connection |
| client | keep-alive idle between requests | `idle_timeout` (`http.Server.IdleTimeout`) | 60s | no request in progress | none | `http.Server` closes the connection |
| client | rejected request (400, 404, 405, 503) | `read_header_timeout` read deadline, then `Connection: close` | 10s | net/http discards the unread body | none (absolute) | connection closed |
| none | `slot_wait` | `slot_wait_timeout` | 30s | waiting for a slot | none (absolute) | over-concurrency answer (§7.1 step 11) |
| upstream | `dial` (DNS, TCP, TLS) | `connect_timeout` | 5s | the transport dials | none (absolute) | upstream fault |
| client | `request_body` | `idle_timeout` | 60s | the pump reads the client | a client read | client fault |
| upstream | `request_body` | `idle_timeout` | 60s | the pump waits for the transport to read the pipe | a pipe read | upstream fault |
| upstream | `response_headers` | `response_header_timeout` | 10m | from the transport's read of the body's EOF to the response headers | none (absolute) | upstream fault |
| upstream | `response_body` | `idle_timeout` | 60s | the gateway reads up to 64 KiB of the response body (D14) | an upstream read | upstream fault, status kept |
| client | `drain` | `idle_timeout` | 60s | the pump discards the rest of the body | a client read | client fault |
| client | `respond` | `idle_timeout` | 60s | the answer is written | a client write | client fault |

Expiry on the upstream leg cancels the upstream request context, which aborts the dial, the TLS handshake, the body
write, the header wait, and the response body read inside the transport. It closes the pipe reader, records an upstream
fault with the phase, and leaves the client leg alone: if the body is incomplete, the pump drains it, and the answer
follows the drain. If a status had already arrived, the record keeps it.

Expiry on the client leg records a client fault, sets the client connection's read and write deadlines to now through
`http.ResponseController`, which unblocks a pending pump read or answer write, and cancels the upstream request context
so an incomplete body never reaches the store as a complete one. The exchange then ends with no answer.

**Answer received while the request body is still flowing.** When the response headers arrive before the transport has
read the body's EOF from the pipe, the record marks the answer early (D3). The upstream leg enters `response_body` and
reads up to 64 KiB, while the client leg stays in `request_body`, blocked behind the pipe. The gateway then cancels the
upstream request and closes the pipe reader; the client leg moves to `drain`. This is the only time both legs have an
active phase at once, and each is bounded by its own timer.

The slot is released in the same deferred block whether the exchange ends normally or by expiry. That block runs when
the forward ends, before `finish()` writes the answer, so the `respond` phase holds no slot. The `slot_wait` budget has
no leg: a local timer in the slot wait owns it.

Invariants:

- Each leg is in exactly one phase at a time, and every phase has a finite budget.
- No phase is added without a row here, a row in the README's settings table, and a row in the stall matrix (§14.3).
- `idle_timeout` matches nginx's defaults for `client_body_timeout` and `proxy_send_timeout` (60 s).
- `response_header_timeout` exceeds diagtools' default 5-minute whole-request timeout, so with that default the client
  gives up first. An operator can raise `DIAGNOSTIC_UPLOAD_TIMEOUT` past 10 minutes. After the last byte the store may
  still copy the file (PV mode across filesystems, unverified) or re-send the whole body (HTTP storage mode, with
  nginx's `proxy_read_timeout 120`). The README states that `response_header_timeout` must exceed the longest of these.

### 7.4 Upstream transports

Uploads and static downloads use two `http.Transport` values with the settings below.

| Setting | Uploads | Static route | Reason |
|---|---|---|---|
| URL rewrite | The request URI is kept and a base path in `upstream` is prefixed; `Host` becomes the upstream's. | same | Same as nginx `proxy_pass`. Rules always read the incoming path. |
| Request headers | Hop-by-hop headers (`Connection`, `Keep-Alive`, `Proxy-*`, `TE`, `Trailer`, `Transfer-Encoding`, `Upgrade`) and `Expect` removed; `Content-Length` and `Content-Type` kept. No `X-Forwarded-*`. | `ReverseProxy` defaults with `Rewrite` and no `SetXForwarded` | nginx `proxy_pass` adds none either. A declared length stays declared; a chunked body stays chunked. |
| `Proxy` | `nil` | `nil` | An environment proxy must never apply to the upstream. |
| `DialContext` | a `net.Dialer` with no timeout, TCP keepalive 30 s | same | The watchdog owns the dial budget through the context. |
| `TLSHandshakeTimeout`, `ResponseHeaderTimeout` | unset | unset | The watchdog owns both. |
| `DisableKeepAlives` | true | false | An upload body read from a pipe cannot be replayed if nginx closes a pooled connection (its `keepalive_timeout 65`) as the transport reuses it. diagtools opens a new connection per file anyway (B-F81). |
| `MaxIdleConnsPerHost` | n/a | 4 | Downloads are rare. |
| `DisableCompression` | true | true | The gateway forwards bytes; it never decodes. |
| Whole-request timeout | none | none | §3. |
| Shutdown | n/a | `CloseIdleConnections` after the drain finishes | A stopped extension must not keep pooled sockets (TH96). |

`http.Server` sets `ReadHeaderTimeout` and `IdleTimeout` only, never `ReadTimeout`, which would cover the body.

The dumps collector's nginx caps bodies at 10G (`client_max_body_size 10G`). A dump over it gets 413 from the store,
which diagtools retries forever, blocking its scan tick. With the default `max_body_size` of 10 GiB the gateway discards
such a dump with 204 instead (D8). A per-type cap above 10 GiB is allowed, and the README says the store rejects
anything over its own limit (B-F85).

### 7.5 Outcome: one record, one decision, one finish

The pump, the round trip, and the watchdog only fill in a request-scoped record. They never write an answer, count a
metric, or log. With a direct `RoundTrip` (D16), nothing else can write to the client: the transport drops non-terminal
1xx responses because no `Got1xxResponse` hook is set.

| Field | Filled by |
|---|---|
| method, dump type, identity | request flow |
| local drop reason: `rule`, `no_upstream`, `cap_declared`, `concurrency`, or none | request flow |
| bytes received from the client | pump |
| bytes forwarded (read by the transport from the pipe) | pipe reader |
| body complete (client EOF reached) | pump |
| body handed over (the transport read EOF from the pipe) | pipe reader |
| over cap (the full size passed the cap) | pump |
| client fault (read error, client-leg expiry, write error on the answer) | pump, watchdog, `finish()` |
| upstream fault and its phase (dial, TLS, write error, upstream-leg expiry, transport error) | round trip, watchdog |
| upstream status and whether it was early | round trip |
| up to 64 KiB of the upstream response body, and whether it was cut | round trip |

An error the gateway caused itself (the pipe closed for the cap or for a client fault, the upstream context canceled
because the client left) is never an upstream fault.

When the client leg has finished its drain or failed, and the upstream leg has finished or failed, the pure function
`decide(record)` returns a verdict: the answer (a status with headers and body, or abort with no status), the outcome,
whether to add to `upstream_errors_total`, and the log level and message. `finish()` applies the verdict once: it writes
the answer, then records `upload_bytes_total`, the byte counters, and at most one log record. A failed answer write
turns the outcome into `client_aborted` before anything is recorded.

`decide` evaluates the rows in order; the first match wins. The 503 for an `hprof` upload that found no slot is sent
through the reject path before any body byte is read, so row 1 does not apply to it.

| # | Condition | Answer | Outcome | `upstream_errors_total` | Log |
|---|---|---|---|---|---|
| 1 | Body incomplete, or a client fault | abort, no status | `client_aborted` | +1 only if the record also has an upstream fault | info |
| 2 | Local drop reason `rule` or `no_upstream` | 204 | `discarded` | no | debug |
| 3 | Local drop reason `concurrency` | 503 for `hprof`, else 204 | `over_concurrency` | no | warn, names `max_concurrent_uploads` and `slot_wait_timeout` |
| 4 | Over cap (declared or streamed) | 204 | `over_cap` | +1 if the record also has an upstream fault (B-F88) | warn, names the setting and the dump type (V-F35) |
| 5 | Upstream fault before any status, or a final 1xx status | 502 | `upstream_error` | +1 | warn, names the phase |
| 6 | Early 2xx (D3) | 502 | `upstream_error` | +1 | warn |
| 7 | Upstream status S | S, with the captured response body | `forwarded` if diagtools accepts S for the method, else `upstream_rejected` | +1 if the response body stalled or failed | debug for `forwarded`, warn otherwise |

Row 7 copies the response headers minus hop-by-hop headers. When the captured body is shorter than the upstream's
(stalled, failed, or over 64 KiB), the answer drops `Content-Length` and carries the captured bytes; the status stands.
A stall after a 2xx to a complete, handed-over body therefore stays `forwarded`: the store holds the file, and diagtools
reads only the status.

diagtools accepts 200, 201, and 204 for `PUT` and `POST`, and 200, 204, 404, and 405 for `DELETE`. A 3xx is
`upstream_rejected` (TH116).

Invariants:

1. The client gets an answer to an admitted upload only after its last body byte has been read. Otherwise it gets no
   answer at all, because any status, even the implicit 200 net/http writes, could make diagtools delete a file never
   stored (B-F93).
2. A 2xx reaches the client only when the upstream answered after the body was handed over in full, or when the gateway
   chose to drop the upload and the drain completed.
3. `upstream_errors_total` counts every upstream fault, whatever the drain shows, and never counts an end that the
   client or the cap caused (TH50, B-F88).
4. Each request records exactly one `upload_bytes_total` sample and at most one log record, both after the drain
   (B-F91).
5. The outcome set is closed: `forwarded`, `upstream_rejected`, `upstream_error`, `discarded`, `over_cap`,
   `over_concurrency`, `client_aborted`.

Byte accounting, applied by `finish()` for every outcome:

| Counter | Adds |
|---|---|
| `upload_bytes_total{dump_type, outcome}` | bytes received from the client |
| `bytes_forwarded_total{surface="dumps"}` | bytes forwarded (B-F92) |
| `bytes_discarded_total{surface="dumps"}` | bytes received minus bytes forwarded, which includes bytes drained after an upstream fault or an early answer |

Why 502 and not 204 on an upstream fault: the client keeps a queued file and retries it, while a discard would lose a
dump the operator asked to keep. The price is a lost thread dump sent from memory, logged at warn.

Why an over-cap upload or a non-`hprof` over-concurrency upload gets 204: the gateway chose not to deliver it, and any
other status blocks the client's scan tick.

### 7.6 Static downloads (D1)

`GET` and `HEAD` under each of `static_path_prefixes` go to the dumps upstream through `httputil.ReverseProxy` with the
static transport (§7.4). The route takes no slot, runs no rules, applies no cap, reads no response body ahead (D14 does
not apply; downloads are tens of MB), and records no `upload_bytes_total` sample. `Range`, conditional headers, and
`HEAD` pass through unchanged, so a 206 or 304 from nginx reaches the client. The canonical-path check (§7.1 step 2)
applies first. Without an upstream the route answers 404. Prefixes must not overlap `path_prefix`; `Validate` rejects an
overlap.

The static route has its own watchdog, with the same per-leg rule:

| Leg | Phase | Budget | Progress | On expiry |
|---|---|---|---|---|
| upstream | `dial` | `connect_timeout` | none (absolute) | upstream fault |
| upstream | `response_headers` | `idle_timeout` | none (absolute) | upstream fault |
| upstream | `response_body`, while the copy waits on an upstream read | `idle_timeout` | an upstream read | upstream fault |
| client | `respond`, while the copy waits on a client write | `idle_timeout` | a client write | client fault |

`nginx` serves these paths from local files, so a 60 s wait for headers is generous. Its outcomes:

| Condition | Answer | `upstream_errors_total{surface="dumps"}` | Log |
|---|---|---|---|
| Upstream status S | S, body streamed | no | debug |
| Upstream fault before the headers | 502 | +1 | warn |
| Upstream fault after the headers were sent | abort: `ReverseProxy` panics with `http.ErrAbortHandler`, so the client sees a cut response, never a complete one | +1 | warn |
| Client fault | abort | no | debug |

The route has no metric of its own. A 1xx from the upstream reaches the client through `ReverseProxy`, which is harmless
for a download.

### 7.7 Lifecycle

- `Start` loads the rules file (§6.5), then binds, then serves in a goroutine. A bind failure returns from `Start`.
- A serve error after bind logs at error and reports `StatusPermanentError`, which leaves the rest of the Collector
  running (D21). `http.Server.Serve` already retries temporary accept errors such as `EMFILE`.
- `Shutdown` runs `http.Server.Shutdown` under `drain_timeout`, then `Close` when the drain does not finish, waits for
  the serve goroutine, and closes idle static connections. It returns the joined error of the graceful shutdown (the
  context error or the drain timeout) and of `Close` (TH121).
- The pod's `terminationGracePeriodSeconds` must cover the Collector's pipeline shutdown plus `drain_timeout`. The chart
  enforces it (§9.6).

### 7.8 Memory

Memory per upload is bounded by buffers, never by file size: the pump's 32 KiB buffer, the transport's write buffer, and
the server's read buffer. PR #1075 measured about 90 KB of RSS per concurrent upload with a different copy path; the
acceptance bound stays 128 KiB (§14.5).

## 8. `profiler_tcp`

### 8.1 Accept loop and admission

- The extension owns its listener (`net.Listen("tcp", endpoint)`) because it reads the handshake before it decides where
  the connection goes. It binds after the first rules load (§6.5).
- The accept loop retries every error until the listener is closed, with backoff from 5 ms doubling to 1 s. The first
  failure logs a warning; later failures log at most one warning per minute with the count; the first success after a
  failure logs "accept recovered" at info with the count (B-F90). No error from this loop is fatal (V-F1, TH57).
- `max_connections` is a non-blocking semaphore, the `admission` state. Over the cap the connection is reset
  (`SetLinger(0)` then close), counted with reason `refused`, and logged at debug. The agent marks its dumper dead and
  retries after 10 s.
- Every admitted session is tracked in a map for reload and shutdown.
- Both legs use Go's default TCP keepalive for accepted and dialed connections (15 s).

### 8.2 Handshake and replay

The handshake state reads through an `io.TeeReader` into a replay buffer, using `protocol.ReadHandshake` (§5.5). The
buffer holds every byte read from the socket, `bufio` read-ahead included (up to 4 KB), so replaying it and then the
socket reproduces the agent's stream byte for byte. That is why the gateway tees the socket instead of re-encoding the
parsed fields.

A bad or missing handshake resets the agent. A connection that sent zero bytes, such as a TCP connect check, logs at
debug. Any other bad handshake logs at info, at most once per minute with the count since the last record.

### 8.3 Session state machine

The state names are the values of the `state` label (§11). Every session ends through one close claim: under the session
lock, the first caller that finds the session open marks it closed, records the reason and the state, and performs the
close from §8.5. Later callers return. Counters and the log record come from the winner only, so one close is never
counted twice (TH117).

The mode decision runs under the session lock as the transition out of `handshake`: identity, `Policy.Eval`, and the
state change happen together. A concurrent reload therefore either sees the session decided or has already swapped the
rules that the decision reads. A passthrough decision without an upstream becomes `discard` (D18).

The table is total: each state lists what each event does. "Reset" ends the session with a reset of the agent leg and a
close of the upstream leg, with the reason given. Reload and shutdown are omitted from the event columns; in every
state they reset with reason `reload` or `shutdown` (§8.8, §8.9).

| State | Entered when | Budget (§8.4) | Agent EOF | Agent error | Upstream EOF | Upstream error | First upstream byte | Expiry |
|---|---|---|---|---|---|---|---|---|
| `admission` | accept | none | n/a | n/a | n/a | n/a | n/a | n/a |
| `handshake` | a slot was free | `handshake_timeout` | reset, `bad_handshake` | reset, `agent_error` | n/a | n/a | n/a | reset, `expired` |
| `dial` | passthrough decided | `connect_timeout` | not observed; nothing reads the agent until the dial ends | not observed | n/a | reset, `dial_failed` | n/a | reset, `expired` |
| `upstream_reply` | handshake replayed | `upstream_reply_timeout` | `CloseWrite` upstream, go to `half_close` | reset, `agent_error` | reset, `upstream_closed` | reset, `upstream_error` | go to `relay` | reset, `expired` |
| `relay` | first upstream byte | `idle_timeout` or `upstream_write_timeout` | `CloseWrite` upstream, go to `half_close` | reset, `agent_error` | reset, `upstream_closed` or `agent_silent` (D22) | reset, `upstream_error` or `agent_silent` (D22) | n/a | reset, `expired` |
| `half_close` | agent EOF | `half_close_timeout` | n/a | reset, `agent_error` | FIN to the agent, `agent_closed` | reset, `upstream_error` | n/a | reset, `expired` |
| `discard` | discard decided; `libs/wire/server` serves the session | none in the gateway | FIN, `discard_ended` | FIN, `discard_ended` | n/a | n/a | n/a | n/a |

A dial that finishes after the close is closed and never sees the replay. In `discard`, `libs/wire/server` applies its
own read and write deadlines and ends the session itself.

### 8.4 Session watchdog and budgets

Each session has one watchdog and one timer. Both copy loops record a completed read or write as progress, and each
marks whether it is blocked in a write. The dial runs under the session context with no dialer timeout of its own, so a
close or an expiry cancels a pending dial (TH49). On expiry the watchdog claims the close with reason `expired` and the
current state, which resets the agent leg and closes the upstream leg. That unblocks every pending read and write on
both legs, including a write to an agent that stopped reading (K-T4) and a blocked relay write (TH77).

| State | Budget key | Default | Kind | Why a healthy peer never reaches it |
|---|---|---|---|---|
| `handshake` | `handshake_timeout` | 10s | absolute | The agent writes the handshake in its constructor right after the connect. The collector would wait one 40 s read deadline; 10 s still leaves a healthy agent orders of magnitude of margin. |
| `dial` | `connect_timeout` | 5s | absolute | Covers DNS, which Go resolves on every dial, with one 5 s resolver attempt to spare (D20). |
| `upstream_reply` | `upstream_reply_timeout` | 30s | absolute | The agent's version read times out at 30 s, after which the agent abandons the socket (K-T3). |
| `relay`, the agent-to-upstream copy blocked writing to the upstream | `upstream_write_timeout` | 10m | no progress | The collector stopped reading, for example under overload. Neither peer has a write timeout, so only the gateway bounds this. 10 minutes is nginx's default `proxy_timeout`; whether diag-proxy overrides it is unverified. |
| `relay`, otherwise | `idle_timeout` | 60s | no progress | With both copies blocked in reads, a live Go collector ends a silent agent at its 40 s read deadline first. Past 60 s the collector is frozen or lacks that deadline. With the upstream-to-agent copy blocked writing, the agent stopped reading, and its own 30 s read timeout has long passed. |
| `half_close` | `half_close_timeout` | 30s | absolute | The agent never half-closes (§2.4); a peer that does waits for the collector's answer within its own read timeout. Renames PR #1075's `finalAnswerTimeout` (TH124). |
| `discard` | none | n/a | n/a | `libs/wire/server` applies `DefaultAgentTimeout`. |

Attribution on expiry: `upstream_errors_total{surface="tcp"}` gains one for an expiry in `dial`, `upstream_reply`, and
`half_close`, for `relay` with an upstream write pending, and for `relay` with both copies blocked in reads. It gains
nothing for `handshake` or for `relay` with the agent write pending.

Why `upstream_reply` needs its own budget: the agent's constructor throws on a version-read timeout and never closes its
socket, then reconnects on a new one. Without this budget a frozen upstream holds one session and one slot per agent
attempt until the JVM collects the socket. In a cluster check with `max_connections=2`, both slots stayed held for more
than 16 minutes and 94 later connections were refused (K-T3). The same leak follows any mid-session failure (§2.4): a
frozen collector mid-session makes each agent abandon one silent session per reconnect cycle, and `idle_timeout` frees
each within 60 s.

### 8.5 Passthrough copy and session ends

The agent-to-upstream goroutine writes the replay buffer and then copies; on a clean agent EOF it half-closes the
upstream leg with `CloseWrite`. The upstream-to-agent goroutine copies.

Both copies use `io.CopyBuffer` with a pooled buffer of `copy_buffer_size`, with the connections' `WriterTo` and
`ReaderFrom` hidden. Without that, `net.TCPConn` would take its own splice path, and `copy_buffer_size` would bound
nothing. Forwarded bytes are counted per write, so the rate is visible while a pod-lifetime connection is open.

**Agent silence (D22).** When the upstream ends a session in `relay`, by EOF or by an error, and the agent leg had sent
no byte for at least 30 s (the agent's read timeout), the reason is `agent_silent`: the agent abandoned the socket after
a failure, and the collector's read deadline ended the session. It adds no upstream error and logs at debug. Otherwise
the reason is `upstream_closed` or `upstream_error`, which add one.

The close runs once, through the close claim. The README carries this table.

| Reason | When | Agent leg | Upstream leg | `upstream_errors_total{surface="tcp"}` | Log |
|---|---|---|---|---|---|
| `refused` | over `max_connections` | reset | none | no | debug |
| `bad_handshake` | bad or missing handshake | reset | none | no | debug for zero bytes, else info, rate-limited |
| `expired` | a budget expired (§8.4) | reset | close | §8.4 attribution | warn when it adds an upstream error, else info |
| `dial_failed` | dial error | reset | none | +1 | warn |
| `upstream_closed` | upstream EOF in `upstream_reply` or `relay`, agent not silent | reset | close | +1 | warn |
| `upstream_error` | upstream read or write error | reset | close | +1 | warn |
| `agent_silent` | upstream ended `relay` after 30 s of agent silence | reset | close | no | debug |
| `agent_error` | agent read or write error | reset | close | no | debug |
| `agent_closed` | agent EOF, then the upstream ended cleanly within `half_close_timeout` | FIN | close | no | debug |
| `reload` | a rules change altered the mode | reset | close, if any | no | info |
| `shutdown` | extension shutdown | reset | close, if any | no | debug |
| `discard_ended` | a discard session ended on its own: read timeout, protocol error, `COMMAND_CLOSE`, agent EOF | FIN | none | no | debug |

Every row adds `profiler_gateway_connections_closed_total{reason, state}`, with the state the session was in.

### 8.6 Discard

- One `server.Service` built in `New` with `DefaultAgentTimeout`, `RotationPeriod` from `discard.rotation_period`,
  `RequiredRotationSize` from `discard.required_rotation_size` (default `server.DefaultRequiredRotationSize`), and a
  listener that stores nothing and counts every byte read as `bytes_discarded_total{surface="tcp"}`, the replayed
  handshake included.
- `ServeConn(ctx, replay(conn))` with the gateway's logger in `ConnectionOpts.Logger` (§5.4).
- The agent gets the real `PROTOCOL_VERSION_V2` reply, non-nil stream handles, and every ack, so it logs nothing and its
  dumper stays alive.
- The cost: the ack byte is also the command channel (`DefaultCollectorClient.java:419`), so a discarded agent cannot be
  asked for a heap or thread dump from the UI. The agent still instruments and sends; `discard` relieves the backend and
  the network, not the profiled service. Nothing is spooled locally, because an agent with a remote host configured
  writes nothing locally.

### 8.7 Mode table for operators

| Mode | Backend load | Agent log | Dumper status | UI commands | Reversible |
|---|---|---|---|---|---|
| `passthrough` | full | quiet | alive | work | n/a |
| `discard` | none | quiet | alive | lost | yes, on reconnect after a rules change |
| refused or reset by the gateway | none | one warning until the next connect | dead, retries after 10 s | lost | yes, after the restart interval |

### 8.8 Reload

`Reevaluate()` runs after the rules are applied. For each tracked session past `handshake` whose new effective mode
differs, it claims the close with reason `reload` and logs at info. That includes sessions in `dial` and
`upstream_reply`, whose decided mode is `passthrough`. Sessions in `handshake` are skipped; they read the new rules when
they decide. Leaving `discard` is possible only this way, because the upstream never saw that connection's handshake.
Each moved agent reconnects into the new mode after its 10 s restart interval and resends its dictionary.

### 8.9 Shutdown

Mark closed, close the listener, claim the close of every session with reason `shutdown`, and call `Stop` on the
discard service in a goroutine. Wait for the session goroutines and for `Stop`, or for the context. `Stop` is not
bounded by the context on its own, so the wait covers it. `Shutdown` returns the listener close error joined with the
context error when the wait outlasts the context. There is no `drain_timeout`: a connection carries no resumable state,
and waiting only delays the agent's reconnect.

### 8.10 Memory and latency

An idle passthrough session holds two goroutines, two descriptors, and two `copy_buffer_size` buffers while both copies
block in a read: about 64 KiB of buffers at the default plus goroutine stacks. A discard session holds one descriptor
and the `libs/wire/server` handler. The benchmark in P9 measures both and the README states the measured figures,
replacing the 40 KB figure PR #1075 reported (TH95). PR #1075 reported about 21 microseconds added per hop for a 1 KiB
echo; the P9 benchmark measures it again. The budget is milliseconds, because `load-testing-report.md` §9 measured a 40x
ingest collapse at 2 s of added path latency. Keep `max_connections` below half the pod's `nofile` limit.

## 9. Traces and the chart

### 9.1 Pipelines and switches

One Collector config is rendered into a ConfigMap (`otel.yaml`), and the Deployment runs `--config=/conf/otel.yaml`.
Each trace protocol has its own receiver and pipeline `traces/<name>`, so the switch is per protocol.

| Mode | Processors | Exporter |
|---|---|---|
| `passthrough` | `memory_limiter`, `batch` | `otlp_grpc/upstream` from `traces.upstream` (endpoint and `tls`) |
| `discard` | `memory_limiter` | `nop` (no `batch`: batching on the way to `nop` only holds memory) |
| `enabled: false` | none | none; the receiver, pipeline, container ports, and Service ports are removed, and clients get connection refused |

- `nop` and `otlp_grpc/upstream` are declared only when a pipeline uses them, so an unused exporter never fails
  validation or dials an upstream.
- The exporter type is `otlp_grpc`, with `otlp` as a deprecated alias since Collector v0.158; P4's `otelcol validate`
  confirmed both names at v0.163.0. The distribution at `OTEC_REF` (`v1.4.0`) is on v0.147.0, which predates the new
  name and lacks `nop` and `memory_limiter`, so `ci/otelcol-traces.yaml` follows the distribution's `main` (v0.163.0)
  instead. P13 aligns `OTEC_REF` and that manifest with the image the chart pins.
- `memory_limiter` uses `check_interval` 1s, `limit_percentage` 80, `spike_limit_percentage` 20. It works in percentages
  of the container limit, so `resources.limits.memory` must be set (§9.6).
- `config:` is merged last with `mergeOverwrite` (maps merge key by key, lists replace whole) for anything the values do
  not model, such as a `filter` processor or a metrics pipeline (D19). The README shows a filter example for each
  protocol (TH84).
- A trace mode change alters the config checksum and rolls the pods. TCP sessions drop and reconnect, and in-flight
  uploads drain within the grace period.
- Tail sampling needs all spans of a trace on one instance. With `replicas` above 1 behind a plain Service it is wrong
  without `loadbalancingexporter` in front (TH85). The chart ships no tail sampling.

### 9.2 Trace response semantics

Clients now get their answer from the Collector receiver, not from the trace backend:

- In `passthrough`, `batch` answers success before export, so an export failure no longer reaches the client.
- Under memory pressure, `memory_limiter` refuses spans with a retryable error.
- In `discard`, the receiver answers success.
- A protocol version or payload the receiver rejects fails at the gateway, and the receiver's message-size limits apply
  where L4 forwarding had none.
- OTLP metrics and logs sent to 4317 or 4318 fail, because the `otlp` receiver feeds trace pipelines only (D19).
- The exporter's queue and retry hide a short upstream outage from clients, so the exporter's queue and failure metrics
  belong on the G5 dashboard.

### 9.3 Service and ports

| Port name | Number | Present when |
|---|---|---|
| `otel-grpc` | 4317 | `traces.otlp.enabled` |
| `otel-http` | 4318 | `traces.otlp.enabled` |
| `jaeger-grpc` | 14250 | `traces.jaeger.enabled` |
| `jaeger-thrift` | 14268 | `traces.jaeger.enabled` |
| `zipkin` | 9411 | `traces.zipkin.enabled` |
| `cdt-http` | 8080 | `dumps.enabled` |
| `cdt-tcp` | 1715 | `tcp.enabled` |
| `agent-probes` | 8888 | always |
| `metrics` | 8889 | always |

Names and numbers are diag-proxy's (unverified, confirm in G0/G6). The Service is `ClusterIP`; its name is
`serviceName`, else the release full name. Selector labels are the standard `app.kubernetes.io/name` and
`app.kubernetes.io/instance`, and every manifest also carries `app.kubernetes.io/component: gateway`.

### 9.4 Probes and Collector metrics

`health_check` listens on `0.0.0.0:8888` with path `/probes/ready`. The liveness probe uses it with
`initialDelaySeconds` 5, `timeoutSeconds` 3, and `failureThreshold` 30; the readiness probe with 1, 1, and 30 (D2).
Collector telemetry moves to a Prometheus pull reader on `0.0.0.0:8889`, because 8888 belongs to the probes. An opt-in
`ServiceMonitor` (`metrics.serviceMonitor.enabled`, `interval`, `additionalLabels`) scrapes the `metrics` port at
`/metrics`. The README states that prometheus-operator discovers it only when `additionalLabels` match the operator's
`serviceMonitorSelector` and the namespace matches its `serviceMonitorNamespaceSelector` (B-F77).

### 9.5 Rules ConfigMap

`rules:` renders into a separate ConfigMap `<fullname>-rules` as `rules.yaml`, only when an extension is enabled. It is
mounted as a directory at `/etc/gateway/rules`, and both extensions get `rules_file: /etc/gateway/rules/rules.yaml`. The
pod's `checksum/config` annotation covers the Collector config only (§3).

### 9.6 Render-time guards

Every constraint between values is computed or enforced when the chart renders; none is left to prose. Each guard fails
the render with a message that names the key and the accepted forms.

| Guard | Fails when | Finding |
|---|---|---|
| Image | neither `image.tag` nor `image.digest` is set. There is no default tag. A digest renders as `repository@sha256:...`. | B-F72, TH58, V-F21 |
| Grace period | `dumps.enabled` and `terminationGracePeriodSeconds` < effective `drain_timeout` + 15 s, where the effective value is read from the merged config. The chart accepts a duration as an integer followed by `s`, `m`, or `h`, and fails on any other form, because Sprig cannot parse Go durations such as `1m30s`. | V-F24, B-F86 |
| Modes | a trace, `dumps.mode`, or `tcp.mode` value is not `passthrough` or `discard`. | |
| At least one pipeline | every trace protocol is disabled; the Collector rejects a config with no pipeline. Use `mode: discard` to stop all traces. | TH60 |
| Service name | `serviceName` contains `esc-static-service`, which `diag-bootstrap.sh` rewrites to `esc-collector-service` unconditionally. `esc-collector-service` is allowed. | plan review |
| Upstreams | `dumps.enabled` with `dumps.mode: passthrough` and no `dumps.upstream`, or the same for `tcp`. | |
| Memory limit | `resources.limits.memory` is unset, which `memory_limiter` needs. | |
| Static prefixes | a `static_path_prefixes` entry overlaps `path_prefix` in the merged config. | |
| Ports | the port of `profiler_dumps.endpoint` or `profiler_tcp.endpoint` in the merged config differs from 8080 or 1715, which the container and Service ports use. | plan review |
| Sizes | a size value is not a string. The templates render sizes quoted, so a plain integer never turns into `1.073741824e+10`, which the size parser rejects. | plan review |

**Upstream Service names.** The default TCP upstream, `profiler-profiler-backend-collector-agent.profiler.svc:1715`,
assumes the profiler-backend chart installed as release `profiler` in namespace `profiler`. The dumps default,
`http://cloud-profiler-dumps-collector.profiler.svc:8080`, assumes the dumps-collector chart's default
`dumpsCollector.service.name` in the same namespace. helm-unittest renders one chart per suite, so the check is three
tests (TH47):

- `deploy/charts/profiler-backend/tests/` gains a suite that renders `collector-agent-service.yaml` as release
  `profiler` and asserts the Service name; its comment names the gateway default that depends on it.
- `deploy/charts/dumps-collector/tests/` gains the same for its Service.
- The gateway chart's suite asserts its two defaults literally.

A rename in either chart fails its own suite, and the comment sends the author to the gateway default. The namespace
`profiler` is an assumption the README states.

### 9.7 Defaults

- `terminationGracePeriodSeconds: 60` for the default 30 s `drain_timeout`.
- Resources: request `cpu: 100m`, `memory: 64Mi` from an idle RSS of about 49 MB that PR #1075 reported; limit
  `cpu: 500m`, `memory: 500Mi`. The P12 smoke job records idle RSS, and G6 measures loaded RSS and adjusts.
- Restricted security context: non-root, `RuntimeDefault` seccomp, read-only root filesystem, all capabilities dropped.
- `image.repository: ghcr.io/netcracker/qubership-open-telemetry-collector`, no default tag (§9.6). `appVersion` names
  the image release pinned in P13.
- `revisionHistoryLimit: 3`.

## 10. Configuration reference

The README mirrors these tables until each slice replaces them here with a link (§13). Durations use the Collector's
`time.Duration` decoding. Sizes use `internal/units` (§10.3).

### 10.1 `profiler_dumps`

| Key | Default | Unit | Phase or peer timeout | Validation |
|---|---|---|---|---|
| `endpoint` | `0.0.0.0:8080` | host:port | | non-empty |
| `upstream` | none | URL | | `http` or `https` with a host; no userinfo, query, or fragment (TH74, TH86); required when `mode` is `passthrough` |
| `mode` | `passthrough` | | | `passthrough` or `discard` |
| `path_prefix` | `/diagnostic` | path | | starts with `/`, canonical by the §7.1 rule, no trailing slash (TH81) |
| `allowed_methods` | `[PUT, POST, DELETE]` | | | non-empty subset of `PUT`, `POST`, `DELETE` |
| `static_path_prefixes` | `[/api/v1/]` | paths | | each starts and ends with `/`, canonical, does not overlap `path_prefix`; an empty list disables the route |
| `connect_timeout` | `5s` | duration | `dial`: DNS, TCP, and TLS (D20) | > 0 |
| `read_header_timeout` | `10s` | duration | request headers; rejected requests | > 0 |
| `idle_timeout` | `60s` | duration | `request_body`, `response_body`, `drain`, `respond`, static headers, keep-alive idle; nginx `client_body_timeout` and `proxy_send_timeout` defaults (60 s) | > 0 |
| `response_header_timeout` | `10m` | duration | `response_headers`; must exceed `DIAGNOSTIC_UPLOAD_TIMEOUT` (5 min by default) and the store's time after the last byte | > 0 |
| `slot_wait_timeout` | `30s` | duration | `slot_wait` (D9) | ≥ 0; 0 means no wait |
| `drain_timeout` | `30s` | duration | shutdown; the chart requires grace ≥ this + 15 s | > 0 |
| `max_body_size` | `10GiB` | bytes | the dumps collector's `client_max_body_size 10G` (D8) | > 0 |
| `max_body_size_per_type` | `{}` | bytes per type | replaces `max_body_size` for its type and may exceed it | keys `hprof`, `td`, `gc`, `other`; values > 0 |
| `max_concurrent_uploads` | `16` | count | | > 0 |
| `rules` | `[]` | | | `Load`, then `For(dumps)` keeps every rule |
| `rules_file` | none | path | | absolute |

Validation joins every error into one message.

### 10.2 `profiler_tcp`

| Key | Default | Unit | State or peer timeout | Validation |
|---|---|---|---|---|
| `endpoint` | `0.0.0.0:1715` | host:port | | non-empty |
| `upstream` | none | host:port | | valid `host:port`; required when `mode` is `passthrough` |
| `mode` | `passthrough` | | | `passthrough` or `discard` |
| `connect_timeout` | `5s` | duration | `dial` (D20) | > 0 |
| `handshake_timeout` | `10s` | duration | `handshake` | > 0 |
| `upstream_reply_timeout` | `30s` | duration | `upstream_reply`; the agent's 30 s read timeout | > 0 |
| `idle_timeout` | `60s` | duration | `relay` without a pending upstream write; above the collector's 40 s read deadline | > 0 |
| `upstream_write_timeout` | `10m` | duration | `relay` with a pending upstream write; nginx's default `proxy_timeout` | > 0 |
| `half_close_timeout` | `30s` | duration | `half_close`; the agent's 30 s read timeout | > 0 |
| `max_connections` | `256` | count | | > 0 |
| `copy_buffer_size` | `32KiB` | bytes | | ≥ 1KiB |
| `discard.rotation_period` | `0` | duration | sent to the agent in the `INIT_STREAM_V2` reply | ≥ 0, whole milliseconds (TH91) |
| `discard.required_rotation_size` | `server.DefaultRequiredRotationSize` (4 MiB) | bytes | sent in the `INIT_STREAM_V2` reply | > 0 |
| `rules` | `[]` | | | `Load`, then `For(tcp)` keeps every rule |
| `rules_file` | none | path | | absolute |

### 10.3 Sizes and shared validation rules

- A size is a non-negative decimal integer, optionally followed by `B`, `KiB`, `MiB`, `GiB`, or `TiB` in exact case;
  surrounding spaces are trimmed; overflow of int64 is an error. `K`, `M`, `G`, `T`, `KB`, `MB`, `GB`, and `TB` in any
  case fail with "ambiguous: write 64MiB"; a miscased IEC form fails with "write 64MiB". A number in exponent form
  fails. `String()` prints the largest exact binary unit.
- Extension configs embed `_ struct{}` to forbid unkeyed literals; unknown keys fail through `confmap`.
- The upstream URL appears in logs only through `URL.Redacted()`.

### 10.4 Chart values

| Value | Default | Maps to |
|---|---|---|
| `image.repository`, `image.tag`, `image.digest`, `image.pullPolicy` | qubership-otec repository, none, none, `IfNotPresent` | container image (§9.6) |
| `imagePullSecrets` | `[]` | pod spec |
| `nameOverride`, `fullnameOverride` | `""` | resource names |
| `serviceName` | release full name | Service name |
| `replicas` | `1` | Deployment replicas |
| `traces.upstream.endpoint`, `traces.upstream.tls` | `jaeger-collector.jaeger.svc:4317`, `insecure: true` | `otlp_grpc/upstream` |
| `traces.{otlp,jaeger,zipkin}.enabled`, `.mode` | `true`, `passthrough` | §9.1 |
| `dumps.enabled`, `.upstream`, `.mode`, `.maxBodySize`, `.maxBodySizePerType`, `.maxConcurrentUploads`, `.idleTimeout` | `false`, dumps collector URL, `passthrough`, `"10GiB"`, `{}`, `16`, `60s` | `profiler_dumps` keys |
| `tcp.enabled`, `.upstream`, `.mode`, `.maxConnections` | `false`, backend agent Service, `passthrough`, `256` | `profiler_tcp` keys |
| `rules` | `[]` | rules ConfigMap |
| `memoryLimiter.checkInterval`, `.limitPercentage`, `.spikeLimitPercentage` | `1s`, `80`, `20` | `memory_limiter` |
| `ports.probes`, `ports.metrics` | `8888`, `8889` | §9.3 |
| `metrics.serviceMonitor.enabled`, `.interval`, `.additionalLabels` | `false`, `30s`, `{}` | §9.4 |
| `terminationGracePeriodSeconds` | `60` | §9.6 |
| `resources` | §9.7 | container resources |
| `podSecurityContext`, `securityContext` | §9.7 | pod and container security context |
| `priorityClassName`, `podAnnotations`, `podLabels`, `nodeSelector`, `tolerations`, `affinity` | `""`, `{}`, `{}`, `{}`, `[]`, `{}` | pod spec |
| `config` | `{}` | merged last into the Collector config |

Every other extension key, such as `slot_wait_timeout` or the TCP budgets, is set through `config:` (D11).

## 11. Metrics reference

Instruments come from the `MeterProvider` the Collector passes in `extension.Settings`, with the extension's import path
as the scope name. Counters carry `_total` in their names and set no unit. Attribute sets that a hot path uses are built
once (V-F39). The README mirrors this table, and a test checks both against the code (§14.4).

| Name | Instrument | Help text | Labels and values |
|---|---|---|---|
| `profiler_gateway_bytes_forwarded_total` | counter | Bytes handed to the upstream: request bodies on dumps, agent-to-collector bytes on tcp. | `surface` = `dumps`, `tcp` |
| `profiler_gateway_bytes_discarded_total` | counter | Bytes received and not handed to the upstream: discarded by mode or rule, over the size cap, over the concurrency cap, or drained after an upstream fault or an early answer. | `surface` = `dumps`, `tcp` |
| `profiler_gateway_upstream_errors_total` | counter | Upstream failures: dial, TLS, timeouts, transport errors, an early 2xx on dumps, and an upstream that ends an agent session on tcp. | `surface` = `dumps`, `tcp` |
| `profiler_gateway_rules_reload_total` | counter | Rules file loads, by result. | `surface` = `dumps`, `tcp`; `result` = `success`, `failure` |
| `profiler_gateway_passthrough_without_upstream_total` | counter | Requests or sessions a passthrough rule selected and the gateway discarded because the surface has no upstream. | `surface` = `dumps`, `tcp` |
| `profiler_gateway_uploads_in_flight` | up-down counter | Uploads that hold one of the `max_concurrent_uploads` slots now. | none |
| `profiler_gateway_upload_bytes_total` | counter | Bytes of dump uploads received from clients, by dump type and outcome. | `dump_type` = `hprof`, `td`, `gc`, `other`; `outcome` = `forwarded`, `upstream_rejected`, `upstream_error`, `discarded`, `over_cap`, `over_concurrency`, `client_aborted` |
| `profiler_gateway_connections_active` | up-down counter | Agent sessions open now, by mode. | `mode` = `passthrough`, `discard` |
| `profiler_gateway_connections_total` | counter | Agent sessions started, by mode. A discard session starts after a valid handshake, a passthrough session after a successful dial. | `mode` = `passthrough`, `discard` |
| `profiler_gateway_connections_closed_total` | counter | Agent connections ended, by reason and by the state they ended in. | `reason` = `refused`, `bad_handshake`, `expired`, `dial_failed`, `upstream_closed`, `upstream_error`, `agent_silent`, `agent_error`, `agent_closed`, `reload`, `shutdown`, `discard_ended`; `state` = `admission`, `handshake`, `dial`, `upstream_reply`, `relay`, `half_close`, `discard` |

Notes for operators:

- `bytes_discarded_total{surface="dumps"}` also grows on over-cap and over-concurrency discards and on drains after an
  upstream fault, so an alert meant to catch a forgotten switch also fires under load. `upload_bytes_total` by
  `outcome` tells them apart.
- `bytes_forwarded_total{surface="dumps"}` counts bytes handed to the transport, not bytes the store confirmed.
- `connections_closed_total{reason="reload", state="discard"}` replaces PR #1075's
  `connections_closed_by_reload_total{mode="discard"}`; any other state with `reason="reload"` was a passthrough
  session.
- `connections_closed_total{reason="agent_silent"}` counts sessions the agent abandoned after a failure (D22).

## 12. Logging and status

Every record goes through the Collector's zap logger. Upstream URLs appear only through `URL.Redacted()`.

| Event | Level | Fields | `componentstatus` |
|---|---|---|---|
| extension started, "Serving" | info | endpoint, mode, redacted upstream, rules file | none |
| bind failure in `Start` | returned as an error | | `Start` fails |
| dumps serve failure after bind | error | error | permanent error (D21) |
| rules load success | info | surface, kept, skipped, passthrough rules without upstream | OK after an error |
| rules load failure (first or later) | warn | surface, error | recoverable error |
| passthrough rules without an upstream, per load | warn | surface, rule positions | none |
| dumps request decided | debug for `forwarded` and `discarded`, warn for the others, info for `client_aborted` | method, dump type, namespace, pod, outcome, phase, bytes | none |
| static request | debug, warn on an upstream fault | path, status | none |
| agent connected | debug | namespace, service, pod, mode | none |
| session ended | §8.5 | reason, state, namespace, service, pod, bytes | none |
| bad handshake | debug for zero bytes, else info, at most once per minute with a count | remote address | none |
| TCP accept failures | warn, at most once per minute with a count, then info on recovery | error | none |
| discard session `libs/wire` records | the record's own level, through the host logger | connection fields from the context | none |

## 13. Where each fact lives

- This plan: decisions and rationale. Updated in the pull request that changes a decision.
- `apps/gateway/README.md`: the operator reference. A slice that implements one of the plan's operator tables (settings
  §10.1 and §10.2, metrics §11, identity §6.4, session ends §8.5, the dumps phase and outcome tables §7.3 and §7.5)
  moves that table into the README and replaces it here with a link, keeping the rationale. A doc consistency test
  checks the README tables against the code (§14.4).
- `deploy/charts/gateway/README.md`: chart values (§10.4) and guards (§9.6); it links to the gateway README for
  everything else.
- `libs/wire/README.md`: the membership rule, the Dockerfile rule, and the release order (§4.3).
  `docs/design/06-wire-protocol-server.md`: the wire contract and the `ServeConn` lifecycle.
- Go comments state contracts. They do not cite callers, plan section numbers, or reviewer finding IDs (V-F28).
- Pull request descriptions link to this plan and the README instead of restating facts (N6, S9).

README content checklist. Beyond the tables, the gateway README and the chart README must carry these statements. The
doc consistency test checks the strings marked "checked".

| Statement | README | Finding |
|---|---|---|
| An install example that sets `image.tag` or `image.digest`, with a placeholder tag and the image prerequisite | chart | B-F72 |
| Only OTLP, Jaeger, and Zipkin go to `traces.upstream.endpoint`; dumps go to `dumps.upstream`, profiler TCP to `tcp.upstream`; OTLP metrics and logs are not forwarded (checked) | chart | B-F35, TH106, D19 |
| TLS limits: no listener TLS, no `upstream_tls`, the CA trust of an `https` dumps upstream, next to the Service takeover note | chart | B-F76, §2.2 |
| ServiceMonitor discovery needs matching selectors | chart | B-F77 |
| 10 GiB beside both `max_body_size` and `max_body_size_per_type`, with what happens above it (checked) | gateway | B-F85, D8 |
| `response_header_timeout` must exceed `DIAGNOSTIC_UPLOAD_TIMEOUT` and the store's time after the last byte | gateway | B-F75 |
| `idle_timeout` on dumps also bounds keep-alive idle | gateway | B-F81 |
| Grace period versus `drain_timeout`, and the duration forms the chart accepts | chart | B-F86 |
| Keys combine with AND; a rule never matches an absent key; a passthrough rule without upstream discards | gateway | TH122, D18 |
| The kubelet delay for a rules change (about a minute) | gateway | §6.5 |
| The alert for a broken rules file when the health check ignores component status | gateway | §6.6 |
| A trailing-dot FQDN for upstreams avoids search-domain lookups within `connect_timeout` | gateway | plan review |

## 14. Testing strategy

All tests use real sockets on `127.0.0.1:0`, never mocks of `net/http` or `net`. Test names state behavior
(`TestStalledUpstreamResponseBodyFreesTheSlot`).

### 14.1 Shared helpers (`apps/gateway/internal/testkit`, and a small copy in `libs/wire/server` tests)

| Helper | Contract |
|---|---|
| `RequireEnd(t, conn, EOF or RST, deadline)` | Sets a read deadline, reads until the end, and fails unless the end is exactly the expected one before the deadline. Every close assertion uses it (B-F70, V-F5). |
| `Do(...)` | Runs a client action in a goroutine and reports its result through a channel. Fixture and client goroutines never call `t.Fatal` (TH99). |
| `RequireMetric(t, reader, name, labels, value)` | Collects from an SDK `ManualReader` and checks the full label set and the value, failing on a sample with extra or missing labels (TH97). |
| Boundary helpers | Build bodies at exactly the cap and one byte over, declared and chunked (TH98). |
| Fixture signals | Channels such as `BodyEOF`, `HeadersSent`, `FirstByteRead`, closed by fixtures at the event. Tests wait on them, never on `time.Sleep`. |
| Recording logger | Records zap entries with level, message, and fields; a variant implements the `libs/wire` logger interface. |

golangci-lint's `forbidigo` forbids `time.Sleep` in `_test.go` files of `apps/gateway` and `libs/wire/server`.

### 14.2 Fault-injecting fixtures

| Fixture | Behaviors |
|---|---|
| HTTP upstream | accept TCP and never answer; stall the TLS handshake; stop reading after N body bytes; read everything and never send headers; send headers and stall the body; send a body over 64 KiB; answer an early status (2xx or 4xx) after N bytes; answer 101 or 103; slow but moving at each leg; record method, URI, headers, body, and completeness; count connections |
| HTTP client | stall after headers; stall mid-body; abort mid-body; abort after EOF before the answer; stop reading the response; slow but moving; a second request on a kept-alive connection that then idles; signal the last body byte read by the server |
| TCP upstream | never answer the version; answer then go silent; stop reading mid-session; keep its side open after agent EOF; close first; reset first; close after 40 s of agent silence like the real collector |
| TCP agent | the `libs/wire/emulator` agent; a scripted agent that stops reading after its half-close; one that leaks its socket after a version timeout and reconnects on a new socket; one that goes silent mid-session without closing; one that delays acks by 20 s |
| Upstream collector | a real `libs/wire/server` on an ephemeral port with a recording listener |

Matrix tests set budgets of a few hundred milliseconds through config, and assert with a margin of twice the budget.

### 14.3 Class matrices

**Dumps stall matrix** (`max_concurrent_uploads=1`, `slot_wait_timeout=0` unless the row says otherwise). For each row:
the slot is free within budget plus margin, a second upload is forwarded (not answered 204), the client sees exactly the
listed answer, and the outcome and counters match §7.5. Rows:

- client stalls after headers; client stalls mid-body; client stops reading the response;
- dial blackholed; HTTPS handshake stalled;
- upstream stops reading mid-body (expects 502 after the drain, and the drained bytes in `bytes_discarded_total`);
- upstream never sends headers (502);
- upstream sends 201 headers and stalls the body after a complete body (K-T2; expects 201, `forwarded`, +1 upstream
  error);
- upstream sends 500 headers and stalls the body (500, `upstream_rejected`, +1);
- upstream answers 201 early then closes (K-T1; 502);
- upstream answers 413 early (413 after the drain);
- upstream sends a response body over 64 KiB (status kept, body cut at 64 KiB, no `Content-Length`);
- upstream sends 103 before its final status (the client sees no 1xx), and 101 as a final status (502);
- over-concurrency with `slot_wait_timeout` 200 ms: a slot frees during the wait (forwarded); no slot frees for `td`
  (drained, 204) and for `hprof` (503 before any body byte, file bytes not read);
- over-concurrency drain with a stalled client;
- keep-alive second request idles;
- a late timer: an upstream-leg budget expires while `finish()` runs, and the answer and counters are unchanged.

Slow-but-moving rows for the request body, the upstream reads, and the response body complete with `forwarded`.

**Admission rows.** A rule-discarded upload in progress does not take a slot, and a concurrent passthrough upload is
forwarded (D13, N4). A `DELETE` while every slot is taken reaches the store and returns its status (D17, TH101). Two
uploads in a row reach the upstream on two connections (D16).

**`decide()` table test.** A pure test over the cross product of upstream (200, 201, 204, 3xx, 404, 405, 413, 500, early
201, early 413, final 101, dial failure, TLS stall, header timeout, response-body stall after 2xx and after 500), client
(complete, abort mid-body, abort after EOF, stall), size (under the cap, exactly at it, one byte over; declared and
chunked; a per-type cap above and below the global one), concurrency (`hprof` and `td`), and method (`PUT`, `POST`,
`DELETE`). Selected rows also run end to end; their fixtures signal "read through EOF" (B-F68), and the 204 rows control
the last body read so a 204 sent before the drain fails the test (B-F66).

**Static route rows.** Upstream never answers (502); body stalls mid-download (cut response, +1); client stops reading
(abort, no upstream error); upstream 404 passes through; `HEAD`; `Range` with a 206; a non-canonical path (400); no
upstream (404); an overlapping prefix rejected by `Validate`.

**TCP session matrix.** One row per reason in §8.5 and per event cell in §8.3, plus:

- the leaking agent from K-T3 with `max_connections=2`, where a third agent connects after `upstream_reply_timeout`;
- an agent that goes silent mid-session against a real collector: the end is `agent_silent` with no upstream error;
- a slow-but-alive row with acks delayed 20 s, which must not be cut;
- an upstream that stops reading for longer than `idle_timeout` and less than `upstream_write_timeout`, which must not
  be cut;
- a reload while a session is in `dial` and while it is in `upstream_reply`;
- shutdown with a discard session whose `Stop` blocks: `Shutdown` returns at the context deadline.

Each row asserts `RequireEnd` with FIN or RST on the agent leg, the counters with full label sets, and
`connections_active` back to 0.

**Rules golden acceptance.** The same files go through `Load` and both `For` calls, and acceptance is identical on both
surfaces, with and without upstreams. Cases: a bad glob in a TCP-only rule, a bad mode in a dumps-only rule, an empty
`dump_type`, `service` with `dump_type`, an unknown key, a second YAML document, an empty file, and a passthrough rule
on a surface without an upstream (accepted on both; resolves to discard with the counter). Exact pod and namespace
selectors use the forms the real clients send (the `_` suffix through the handshake, TH68). A `namespace: "*"` rule does
not match a dump path with eight segments (V-F10).

**Lifecycle races (`libs/wire/server`, `-race`).** A loop that runs `Stop` concurrently with accepts and `ServeConn`
calls and asserts no connection survives `Stop`; a concurrent double `Close`; a second handshake that must produce EOF
or a reset within a client deadline shorter than the server's read timeout (B-F65); a non-handshake first command that
closes with no reply; an end-to-end discard session whose debug record reaches a recording logger at debug level, with
the pod fields from the context, and never reaches stdout (B-F89, TH109). Closing a connection its owner already closed
returns nil and records exactly one debug record and no error record (TH100). The `ServeConn` test replays pre-read
bytes the way the gateway does (B-F80).

**Watcher.** An event storm (a sibling file rewritten every 50 ms must not postpone the reload); an injected watch error
through a test-owned channel, never by writing to `fsnotify`'s channels (TH48); a broken first file with an inline rule,
which must route by the inline rule and report `RecoverableError` (B-F69); a Linux-only `..data` symlink swap (V-F6); a
discard rule in the file that applies to the very first request and the very first session after `Start` (§6.5).

**Chart guards.** One helm-unittest per guard in §9.6, failing and passing; a mixed trace-mode render (TH67); a literal
checksum test that a rules-only change keeps the checksum and a trace mode change alters it (V-F9); the upstream-name
suites in three charts (§9.6); a size given as a plain integer renders quoted; kubeconform over a render with every
optional manifest enabled, the ServiceMonitor included (TH113).

### 14.4 Other tests

- Config: one table test per extension listing each invalid value and its exact error text (class K), plus the default
  and a custom config from `testdata`.
- Units: parse, reject, and print for every suffix form.
- Doc consistency: a Go test parses the README's metrics and settings tables and the checked strings of §13 and fails
  when an instrument's name, help text, or label set, a config key, or a checked statement differs from the code.
- Benchmarks: a 1 KiB echo round trip through passthrough and the memory of an idle session, each with a comment that
  names its actual workload (B-F84).
- Dumps behavior kept from PR #1075: chunked `PUT` byte-identical; multipart unparsed and not buffered (TH66); the
  in-flight gauge observed during an upload (TH70); non-canonical paths; prefix and methods; shutdown waits for an
  upload; shutdown closes at `drain_timeout` and returns the joined error (TH121); a serve failure reports a permanent
  error and the Collector keeps running.
- TCP behavior kept: passthrough into a real collector with data intact; replay and copy byte-identical; discard full
  session with every ack drained and no `ACK_ERROR_MAGIC`; reload moves a connected agent `passthrough` to `discard` to
  `passthrough`; accept retries on an injected `EMFILE`; extension tests for a broken rules file reported as
  recoverable, then OK (V-F7).
- Repeat runs: slice acceptance runs the `internal/dumps`, `internal/tcp`, `internal/rules`, and `libs/wire/server`
  tests 10 times under `-race`; CI runs them once.

### 14.5 Manual checks from PR #1075 that become committed checks

| Manual check in PR #1075 | Committed form | Slice | Gate |
|---|---|---|---|
| Trace-only config validated by hand | `deploy/charts/gateway/ci/otelcol-traces.yaml` builds a Collector with the trace components the chart uses (`otlp`, `jaeger`, `zipkin` receivers, `batch`, `memory_limiter`, `otlp_grpc` and `nop` exporters, `health_check`); CI runs `otelcol validate` on the default render, an all-discard render, and a mixed render | P4 | merge (D12) |
| Collector built with `ocb` and both extensions, rendered config validated by hand | `apps/gateway/test/otelcol-builder.yaml` with local `replaces`; CI builds the test Collector and runs `otelcol validate` on the both-extensions render and the all-discard render | P12 | merge (D12) |
| One span per trace protocol, discard and passthrough checked against an upstream | the smoke job starts the test Collector with the rendered config and sends a span on OTLP gRPC, OTLP HTTP, Jaeger gRPC, Jaeger Thrift HTTP, and Zipkin to a recording OTLP upstream | P12 | merge |
| Metric names read from the PR description | the smoke job scrapes `:8889/metrics` and checks every name and label set from §11, `otel_scope_*` labels and `target_info` included, and that up-down counters keep their names | P12 | merge |
| The real diagtools binary uploading heap, thread, and GC dumps in both modes | the smoke job builds `apps/agent/diagtools` and runs its upload command against the gateway and the dumps collector image; asserts stored bytes in passthrough and local deletion in discard | P12 | merge |
| Load generator's virtual dumper, 10 agents, one rules edit closing all 10 | the smoke job runs 10 emulator agents through a passthrough gateway into a real collector, edits the rules file, and asserts that all 10 reconnect into a discarding gateway with every ack drained | P12 | merge |
| About 49 MB idle RSS | the smoke job records the gateway's idle RSS in its summary; the P13 checklist compares it with §9.7 | P12 | report only |
| 10 GB chunked upload in 19.5 s passthrough and 9.7 s discard; about 90 KB RSS per upload | a `load` build-tag test against an in-process sink; asserts completion under 5 minutes and RSS growth under 128 KiB per concurrent upload | P12 | manual workflow (`workflow_dispatch`) and the P13 release checklist |
| k3s reproductions of the stalled response body (K-T2), the silent upstream after replay (K-T3), and the agent half-close write (K-T4) | stall and session matrix rows, in-process | P6, P9 | merge |
| The real dumps collector never answers 2xx early (13 scenarios, PV mode) | one smoke row: a chunked upload that pauses mid-body against the real dumps collector image in PV mode, asserting no answer before the last byte | P12 | merge |
| The cluster run of the gateway in Kubernetes | the gateway chart added to the `backend-kind-smoke` workflow with the test Collector image | P12 | not required (path-filtered) |

### 14.6 What gates merge

Every gate below reports through the always-run aggregate check (§4.7).

| Gate | From slice |
|---|---|
| Unit and component tests in every module of `GO_MODULES`, `-race` for `libs/wire` and `apps/gateway` | P1 (libs/wire), P5 (gateway) |
| golangci-lint per module, with `depguard` and `forbidigo`; `go vet` with the `libs/tests` build tags | P1, P5 |
| `go-modules-check` | P1 |
| `gateway-version-check` | P5 |
| helm-unittest, `make helm-lint` with kubeconform, and the traces-only `otelcol validate` | P4 |
| Doc consistency test | P7 |
| Collector smoke job | P12 |

The 10 GB load test, the kind smoke job, and the cluster rerun of the stall scenarios are release checks (P13), not
merge gates.

## 15. Delivery

Each slice is one commit, with its tests and its README section, and the slices up to P12 land as one pull request
from `main`. P3 and P13 are release steps that run after that pull request merges. Sizes are substantive lines,
excluding import rewrites. No Go slice passes about 1,000 lines with tests.

| Slice | Scope | Depends on | Size |
|---|---|---|---|
| P0 | This plan. Docs only. | none | docs |
| P1 | `libs/wire` carve-out (§5.1), root `replace`, `go` directive at the distribution's line, `GO_MODULES` and `go-modules-check` (§4.7), the tagged `go vet`, CI test step, codecov, `.gitignore`, `AGENTS.md` and `WORKFLOW.md` gotchas, doc and comment path updates, `libs/wire/README.md` with §4.3. No behavior change. | P0 | about 230 files mechanical, about 150 substantive |
| P2 | `libs/wire` contract: `serve`, `ServeConn`, `Close` with `sync.Once`, logger interface with context, `ReadHandshake`, second-handshake and first-command close (D23), `DefaultAgentTimeout` moved, `06` updates, lifecycle race tests. | P1 | about 400 |
| P3 | Tag `libs/wire/v0.1.0`, verified from an empty directory. | the pull request merged | release step |
| P4 | Chart, traces only: pipelines, switches, probes, metrics port, ServiceMonitor, guards that apply without extensions, helm-unittest, `make helm-lint`, the traces-only `ocb` manifest and `otelcol validate` job, the aggregate required check. | P0 | about 750 |
| P5 | `apps/gateway` skeleton: module requiring `libs/wire v0.0.0` through a `replace` until P13 (§4.3), `internal/units`, `internal/telemetry`, `internal/rules` (`Load`, `For`, `Eval`, absent identity keys, watcher), `internal/ruleswatch`, `internal/testkit` helpers, lint, CI, `gateway-version-check` with `OTEC_REF`, the Renovate rule, rules golden and watcher tests. | P2 | about 950 |
| P6 | `internal/dumps`: request flow, pump, per-leg watchdog, record, `decide`, `finish`, slot wait, discard, passthrough round trip, static route with its watchdog and outcomes, HTTP fixtures, stall matrix, admission and static rows, `decide` table. | P5 | about 1,000 |
| P7 | `extension/profilerdumps`: config, `Validate`, lifecycle with rules before bind, watcher wiring, README dumps tables, doc consistency test. | P6 | about 450 |
| P8 | Chart, dumps: values, port 8080, rules ConfigMap and mount, checksum exclusion, grace-period, static-prefix, port, and size guards, the upstream-name suites in the gateway and dumps-collector charts. | P4, P7 | about 300 |
| P9 | `internal/tcp` passthrough: accept loop, admission, handshake and replay, state machine, watchdog, close claim, session ends, TCP fixtures, session matrix, benchmarks. | P5 | about 1,000 |
| P10 | TCP discard and reload, `extension/profilertcp` with rules before bind, README TCP tables. | P9 | about 600 |
| P11 | Chart, TCP: values, port 1715, both-extension render tests, the upstream-name suite in the profiler-backend chart. | P8, P10 | about 150 |
| P12 | Smoke: `ocb` manifest, smoke job (§14.5 rows), Prometheus exposition check, kind smoke integration, `load` build-tag test. | P8, P11 | about 450 |
| P13 | Release: require `libs/wire v0.1.0` without the `replace`, then tag `apps/gateway/v0.1.0`; in the distribution, add both extensions (and the PR #233 entries if that PR is unreleased) and the Renovate group; release the image; pin it in the chart and set `appVersion`; run the release checks. | P11 and P12 merged | config |

Dependency notes: P4 runs alongside P1 to P3. P6 and P9 run in parallel once P5 merges. P8 needs both the traces chart
(P4) and the dumps extension (P7); P11 needs P8 and P10. P12 needs the full chart, and P13 needs every other slice. P1
is large but mechanical; review it with `git diff -M --stat` and a build, and merge it first.

Acceptance per slice:

| Slice | Accepted when |
|---|---|
| P1 | Every module builds and passes its tests; `go vet` with the `libs/tests` build tags passes in the root module and `libs/wire`; `docker build --target builder` passes for `apps/dumps-collector` and `apps/profiler-backend`; a grep for `libs/(common|io|log|protocol|server)` and the old emulator path finds nothing outside `libs/wire` in Go files, comments, Markdown, Dockerfiles, Makefiles, and workflows (V-F12); `go-modules-check` passes; `git diff -M` shows moves, import rewrites, and path updates only. |
| P2 | The lifecycle race tests pass under `-race` 100 times in a loop; profiler-backend's tests pass with only the D23 changes, which the description lists. |
| P3 | `go list -m` resolves the tag from an empty directory. |
| P4 | Renders pass kubeconform and `otelcol validate`; with an image built from Collector PR #233, the chart starts, `/probes/ready` answers, and switching one pipeline to `nop` drops that protocol while the client still sees success. |
| P5 | The rules golden test passes; the watcher storm, error, and broken-first-file tests pass; `gateway-version-check` passes against `OTEC_REF`. |
| P6 | Every stall matrix, admission, static, and `decide` row passes 10 times under `-race`; no `time.Sleep` in tests. |
| P7 | The extension starts and stops in an `extensiontest` host; a file rule applies to the first request; a rules-file edit changes the mode of the next request with no restart; the README tables match the code. |
| P8 | Every guard has a failing and a passing render test; the upstream-name suites pass. |
| P9 | Every session matrix row passes 10 times under `-race`; the leaking-agent row frees its slot within `upstream_reply_timeout`. |
| P10 | A rules edit moves a connected agent `passthrough` to `discard` to `passthrough` with one reconnect per step; the discard debug record reaches the Collector logger. |
| P11 | The both-extensions render passes kubeconform and the upstream-name suites. |
| P12 | The smoke job passes on `main` and reports through the aggregate required check. |
| P13 | A `qubership-otec` release image contains both extensions; `gateway-version-check` passes against its ref; the chart pins it; the 10 GB load test, the kind smoke job, and the release checklist pass. |

## 16. Cutover checklist for G6

G6 is a separate plan. It starts only after P13, and it must cover every item below before one namespace moves. Items
that depend on unverified facts say so.

1. **Inventory.** For each installation, record the diag-proxy chart's values, its Service's port list, every host name
   clients use (`nc-diagnostic-agent`, `esc-collector-service`, `esc-static-service`, and the values of
   `REMOTE_DUMP_HOST`, `REMOTE_STATIC_HOST`, and the agent's collector host), and whether those names are separate
   Services or aliases of one. The gateway must answer on every name clients use. Also record NetworkPolicy, Ingress or
   Route, ServiceAccount, and SCC objects of the diag-proxy chart, and give the gateway the same.
2. **Paths and signals.** From diag-proxy's access logs (unverified that they are enabled, confirm in G0/G6), list every
   HTTP path called on 8080 and the OTLP signals on 4317 and 4318. Paths other than `/diagnostic/**` and the static
   prefixes get 404 (D1), including `/health` and `/probes/*` on 8080 and `/esc` and `/cdt`. OTLP metrics and logs fail
   (D19). Move or accept each caller.
3. **Service takeover.** Helm cannot adopt a Service another release owns. Install the gateway under its own name and
   verify it; then, in one maintenance window, uninstall the diag-proxy release (or delete its Service) and upgrade the
   gateway with `serviceName: nc-diagnostic-agent`. Map diag-proxy values: `ESC_COLLECTOR_HOST` to `tcp.upstream`,
   `ESC_STATIC_HOST` to `dumps.upstream`, `JAEGER_COLLECTOR_HOST` to `traces.upstream.endpoint`, `NUMBER_OF_PODS` to
   `replicas` (value names unverified, confirm in G0/G6). `ZIPKIN_COLLECTOR_HOST` has no equivalent, because every
   protocol exports as OTLP gRPC to one endpoint. `ESC_SSL_ENABLED` has none either (§2.2).
4. **Outage window.** Between the uninstall and the upgrade the Service has no endpoints. Traces sent in that window are
   lost unless the client retries. Agents fail, wait their 10 s restart interval, reconnect, and resend their full
   dictionary, so the backend sees a reconnect burst. diagtools uploads fail and back off up to 32 scan intervals, so
   dumps arrive up to that much later. Thread dumps sent from memory in the window are lost. Announce the window.
5. **Rollback.** Keep the diag-proxy release's values. To roll back: uninstall the gateway release (or upgrade it back
   to its own Service name), reinstall diag-proxy with the recorded values, and confirm agents reconnect and uploads
   succeed. The rollback has the same outage window as item 4.
6. **Dev-mode installer and tool downloads on 8080.** Verify `diag-bootstrap.sh` downloads through the static route
   (D1) against the real dumps collector, with `REMOTE_DUMP_HOST` set to `esc-static-service` as well, which the script
   rewrites to `esc-collector-service`.
7. **Probes.** `/probes/live` and `/health` on 8888 are retired (D2). Find external monitors that call them and move
   them to `/probes/ready`.
8. **TLS.** diagtools with `TLS_ENABLED=true` uploads to port 8443 and downloads over `https` on 8080; agents with an
   SSL port configured (1717 by convention) open TLS. The gateway has no TLS listener. Whether diag-proxy has one is
   unverified (confirm in G0/G6). Record which installations use TLS clients and confirm their behavior on diag-proxy
   first. Installations with `ESC_SSL_ENABLED=true` toward a legacy Java collector, or with an `https` dumps collector
   signed by a private CA, cannot move until `upstream_tls` exists.
9. **Upstream timeouts.** Confirm diag-proxy's upstream connect timeout and `stream` `proxy_timeout` (unverified), and
   whether any installation points `tcp.upstream` at a legacy Java collector without a 40 s read deadline. Such a
   collector makes `idle_timeout` (60 s) cut silent agents that it would keep; raise `idle_timeout` there.
10. **docker-transfer.** Add `COPY deploy/charts/gateway /charts/gateway` to `deploy/docker-transfer/Dockerfile`.
11. **ServiceMonitor discovery.** Set `metrics.serviceMonitor.additionalLabels` to match the cluster's Prometheus
    operator selector, and check its namespace selector.
12. **Body size and concurrency.** The dumps collector caps bodies at 10G. Keep `max_body_size` at or below it in
    passthrough, or accept that larger dumps get 413 from the store and block the pod's scan tick. Announce D8 and D9.
13. **Trace response semantics.** Tell trace client owners about §9.2.
14. **Port 14267.** Find clients that still send to it; they get connection refused after the cutover.
15. **Resources.** Measure loaded RSS against diag-proxy's 20Mi request (unverified) and set the request; set `nofile`
    in the pod spec so `max_connections` stays below half of it.
16. **Multipart `POST`.** Unchanged: the PV-mode store never stored it.
17. **Grace period.** Keep `terminationGracePeriodSeconds` at least `drain_timeout` plus 15 s (the chart enforces it).
18. **Validation gate.** The image is the P13 release, not `main` and not a local build (S4).
19. **Client-visible decisions.** Announce every decision marked client-visible in §1.
20. **Acceptance.** One namespace runs on the gateway with no agent or service change, and trace, profiler, and dump
    volumes match the nginx baseline within measurement noise.

## 17. Risks

| Risk | Mitigation |
|---|---|
| `discard` hides an outage: clients report success and the backend receives nothing. | Alert on `bytes_discarded_total` with `upload_bytes_total` by `outcome` (G5). |
| A burst past `max_concurrent_uploads` discards thread dumps and GC logs. | `slot_wait_timeout` and the `hprof` 503 (D9); the warn log and `upload_bytes_total{outcome="over_concurrency"}`. |
| Memory per namespace, multiplied by the number of namespaces. | §9.7 request from measurement; fallback is the `internal/` packages under a plain `main.go`. |
| Two-repository releases: an incident fix needs a tag here and an image release there. | §4.3 written as a checklist; P13 rehearses it. |
| The gateway's dependencies drift above the distribution's. | `gateway-version-check` and the Renovate rule (§4.6). |
| The distribution's `main` no longer requires `fsnotify` (checked after `v1.4.0`), so the next `OTEC_REF` bump makes `gateway-version-check` fail on an added module. | Before that bump, decide whether the check accepts `fsnotify` as a module the gateway adds, or the watcher polls the rules file instead (§6.5). |
| The extensions ship in every `qubership-otec` image. | No socket or goroutine until `Start` (§4.5). |
| Handshake replay corrupts framing instead of dropping a connection. | Byte-identical replay test (§14.4). |
| A stuck upstream holds TCP slots because the Java agent never closes a socket after a failure. | `upstream_reply_timeout` and `idle_timeout` (§8.4) and their matrix rows. |
| Upload throughput: a 10 GB dump needs about 34 MB/s to clear the 5-minute client deadline, less the store's time after the last byte. | `load` test (§14.5). |
| Fleet-wide switch means editing N ConfigMaps. | Accepted for v1; OpAMP in G5. |
| A fact from another repository is wrong. | Each is marked unverified, and G6 confirms it before a namespace moves. |

Follow-ups outside this plan:

- The dumps collector's own "discard" (`entrypoint.sh:27`) answers 403, so clients keep their files and retry. Changing
  it to 204 gives a backend-side sink without the gateway, though without scale-to-zero.
- A diagtools change that treats 413 as "delete locally" would let a size cap save network as well as storage.

## Appendix A. Traceability of review findings

Every finding ID in the PR #1075 findings catalog maps to the section that covers it, or to "decided: not doing" with
the reason. Aliases share a row. "PR text" findings concerned PR #1075's description; the rule in §13 covers them for
the new pull requests.

### A.1 Findings by vlsi (V-F)

| ID | Covered by |
|---|---|
| V-F1 | §8.1 accept loop retries; §3; D21 for dumps |
| V-F2 | §8.5 session ends; §3 |
| V-F3, V-F4 | §7.3 per-leg watchdog; §14.3 stall matrix |
| V-F5 | §14.1 `RequireEnd`; §14.3 TCP matrix |
| V-F6 | §14.3 watcher, Linux-only swap test |
| V-F7 | §14.4 broken rules file test |
| V-F8 | §7.5 row 1; §14.3 `decide` table |
| V-F9 | §14.3 literal checksum test |
| V-F10 | §6.4 absent identity keys; §7.2; §14.3 rules golden row for `namespace: "*"` |
| V-F11 | §2.2, §3: no `upstream_tls` anywhere |
| V-F12 | §5.1 comment path updates; P1 acceptance grep for stale paths |
| V-F13 | §4.7, P1 |
| V-F14 | §10.3 |
| V-F15 | §11 shared families in `internal/telemetry` |
| V-F16 | §13 PR text rule; P2 description names the `Close` change |
| V-F17 | §7.5 `upstream_rejected` |
| V-F18 | §11 help text for `bytes_discarded_total` |
| V-F19 | §5.4 logger interface |
| V-F20 | §11 label values |
| V-F21 | §9.6 image guard, §9.7 `appVersion` |
| V-F22 | §9.4 ServiceMonitor |
| V-F23 | §16 item 10; §3.1 |
| V-F24 | §9.6 grace guard |
| V-F25 | §6.5 watch error re-read |
| V-F26 | §13: tests and comments use plain names, no "trap" labels |
| V-F27 | §10.3, §6.2 validation stated once |
| V-F28 | §13 Go comments do not cite plan sections |
| V-F29 | §6.2 `For` counts skipped rules; `Load` rejects inert ones |
| V-F30 | §5.2 contract names both callers |
| V-F31 | §10.3 (moot with IEC-only sizes) |
| V-F32 | §9.3 ports table |
| V-F33 | §5.1 `DefaultAgentTimeout` moved; §8.6, §10.2 rotation size from `server.DefaultRequiredRotationSize` |
| V-F34 | PR text: §13 (CI results are not restated in descriptions) |
| V-F35 | §7.5 row 4 log names the setting and dump type |
| V-F36 | §13 PR text rule; §8.5 says "splice path" only where it is the kernel mechanism |
| V-F37 | §4.4 glossary defines "surface" |
| V-F38 | §6.5, §6.6 one `ruleswatch` |
| V-F39 | §11 prebuilt attribute sets |
| V-F40 | §8.5 session ends in the README |
| V-F41 | §8.5, §8.7 what the agent sees |
| V-F43 | §8.5 `upstream_closed` adds an upstream error; D22 separates agent silence |
| V-F44 | §8.3 close claim; no `errc` |

### A.2 Findings by the review bot (B-F, and the threads they map to)

| ID | Alias | Covered by |
|---|---|---|
| B-F9 | TH75 | §16 item 3 |
| B-F15 | TH80 | §6.4 pod cut |
| B-F30 | TH69 | §14.1 fixture signals |
| B-F35 | TH106 | §13 README checklist: trace protocols only to `traces.upstream`, profiler traffic to its own upstreams |
| B-F38 | TH102 | §7.1 step 6, §7.3 |
| B-F39 | TH103 | §6.2 empty `dump_type` is an error |
| B-F41 | TH105 | §9.3 Service name |
| B-F45 | TH108 | §4.7 `-race` in CI only |
| B-F47 | TH110 | §6.5 order within a load |
| B-F49 | TH112 | §4.7 lint per module |
| B-F50 | TH113 | §14.3 kubeconform with the ServiceMonitor |
| B-F55 | TH118, S7 | §5.3 |
| B-F57 | TH123 | §6.4 service source |
| B-F60 | TH126 | §5.5 client version ignored |
| B-F61 | TH127 | §7.3: the pump reports only an error |
| B-F62 | TH128 | §4.5 |
| B-F63 | TH129 | §7.3 phase table separates headers and body |
| B-F64 | | §5.2 `serve` |
| B-F65 | | §14.3 lifecycle races |
| B-F66 | | §14.3 `decide` end-to-end rows |
| B-F67 | | §5.2 `Close` with `sync.Once` |
| B-F68 | | §14.3 fixture signals |
| B-F69 | | §6.5 first load; §14.3 watcher |
| B-F70 | | §14.1 `RequireEnd` |
| B-F71 | | §9.2 |
| B-F72 | | §9.6 image guard; §13 README checklist install example |
| B-F73 | | §4.7 |
| B-F74 | | D2, §9.4, §16 item 7 |
| B-F75 | | §3 no whole-request ceiling; §13 README checklist |
| B-F76 | | §16 item 8; §13 README checklist TLS limits |
| B-F77 | | §9.4, §16 item 11; §13 README checklist |
| B-F78 | | §6.4 |
| B-F79 | | §5.2 restart timestamp |
| B-F80 | | §14.3 `ServeConn` replay test |
| B-F81 | | §7.4 `DisableKeepAlives`; §13 README checklist |
| B-F82 | | §5.2 context row |
| B-F83 | | §6.2 normalization at load |
| B-F84 | | §14.4 benchmarks |
| B-F85 | | §7.4, D8, §16 item 12; §13 README checklist (checked) |
| B-F86 | | §9.6 grace guard; §13 README checklist |
| B-F87 | | §6.5 max-wait debounce |
| B-F88 | | §7.5 rows 1 and 4, invariant 3 |
| B-F89 | | §5.4, D10 |
| B-F90 | | §8.1 rate-limited warning and recovery record |
| B-F91 | | §7.5 invariant 4 |
| B-F92 | | §7.5 byte accounting; §11 |
| B-F93 | | §7.5 invariant 1 states when the client is aborted |
| B-F94 | | §7.3 every leg has a phase |

### A.3 Findings by kichasov (K-T) and their threads

| ID | Alias | Covered by |
|---|---|---|
| K-T1 | TH79, TH130 | D3, §7.3 early answer by ordering, §7.5 row 6 |
| K-T2 | TH78, TH131 | §7.3 `response_body` phase, D14, §7.5 row 7, §14.3 |
| K-T3 | TH76, TH132 | §8.4 `upstream_reply_timeout` and `idle_timeout`, D15 |
| K-T4 | TH45 follow-up, TH133 | §8.4 `half_close` budget covers the agent write after half-close |
| K-T5 | TH104, TH134 | §6.1 example, §6.2 `Load` |

### A.4 Unnumbered review threads (TH)

| ID | Covered by |
|---|---|
| TH41 | §3, §3.1 |
| TH42 | §3 no listener limit; §7.1 drains |
| TH43 | §7.5 row 4 applies after an early answer |
| TH44 | §7.3 `dial` phase covers TLS; §7.4 |
| TH45 | §8.4 `half_close` state |
| TH46 | §6.2 |
| TH47 | §9.6 upstream-name suites in three charts |
| TH48 | §14.3 watcher |
| TH49 | §8.4 dial under the session context |
| TH50 | §7.5 invariant 3 |
| TH51 | §7.5 byte accounting |
| TH52 | D1 |
| TH53 | §2.4 thread dump from memory; §7.5 |
| TH54 | §8.5 `discard_ended` FIN |
| TH55 | §2.4 retry facts |
| TH56 | §10.1 phase column |
| TH57 | §8.1, §3.1 |
| TH58 | §9.6 image guard |
| TH59 | §6.2 and D18: a passthrough rule without an upstream resolves to discard instead of an error |
| TH60 | §9.6 |
| TH61 | §10.3 |
| TH62 | §5.2 |
| TH63 | §6.5 |
| TH64 | §6.2 immutable result |
| TH65 | §5.4 (moot: the adapter must be concurrency-safe) |
| TH66 | §14.4 |
| TH67 | §14.3 chart |
| TH68 | §14.3 rules golden |
| TH69 | §14.1 |
| TH70 | §14.4 |
| TH71 | §14.1 deadlines |
| TH72 | §11 `connections_total` help |
| TH73 | §11 `uploads_in_flight` counts upload slots |
| TH74 | §3, §10.1, §10.3, §12 |
| TH75 | §16 item 3 |
| TH76 | K-T3 row |
| TH77 | §8.4 |
| TH78 | K-T2 row |
| TH79 | K-T1 row |
| TH80 | §6.4 |
| TH81 | §10.1 `path_prefix` |
| TH82 | §4.1 import rules |
| TH83 | §3.1 |
| TH84 | §9.1 |
| TH85 | §9.1 tail sampling and `replicas` |
| TH86 | §3.1, §10.1 |
| TH87 | §2.4 backoff and pruning facts |
| TH88 | §3 no `service` label |
| TH89 | §3.1: P1 updates only the guide's paths; the nested-module workflow lives in `libs/wire/README.md` (§4.3) |
| TH90 | §6.5 first load |
| TH91 | §10.2 whole milliseconds |
| TH92 | §5.5 |
| TH93 | §3.1 |
| TH94 | §3.1, §6.5 |
| TH95 | §8.10 |
| TH96 | §7.4 `CloseIdleConnections` on the static transport (thread not in the catalog; adopted) |
| TH97 | §14.1 `RequireMetric` |
| TH98 | §14.1 boundary helpers |
| TH99 | §3.1, §14.1 |
| TH100 | §14.3 lifecycle races: closing an owner-closed connection records one debug record and no error |
| TH101 | D17: `DELETE` takes no slot and always reaches the store; §14.3 admission rows |
| TH102 | B-F38 row |
| TH103 | B-F39 row |
| TH104 | K-T5 row |
| TH105 | B-F41 row |
| TH106 | B-F35 row |
| TH107 | §3.1 |
| TH108 | B-F45 row |
| TH109 | §14.3 lifecycle races |
| TH110 | B-F47 row |
| TH111 | §14.3 `decide` table covers 200 and 204 |
| TH112 | B-F49 row |
| TH113 | B-F50 row |
| TH114 | §7.5 invariant 5, §11 |
| TH115 | §3.1 |
| TH116 | §3, §7.5 |
| TH117 | §8.3 close claim |
| TH118 | B-F55 row |
| TH119 | §3.1 |
| TH120 | §6.5 |
| TH121 | §7.7 dumps `Shutdown` return; §8.9 TCP |
| TH122 | §6.1, §3.1 |
| TH123 | B-F57 row |
| TH124 | §8.4 `half_close_timeout` |
| TH125 | §6.2 one key scan in `Load` |
| TH126 | B-F60 row |
| TH127 | B-F61 row |
| TH128 | B-F62 row |
| TH129 | B-F63 row |
| TH130 | K-T1 row |
| TH131 | K-T2 row |
| TH132 | K-T3 row |
| TH133 | K-T4 row |
| TH134 | K-T5 row |

### A.5 Review summary items (S) and findings from the analysis (N)

| ID | Covered by |
|---|---|
| S1 | §4.7 Make targets read `GO_MODULES` |
| S2 | §4.7 lint per module |
| S3 | §2.1 switch granularity |
| S4 | §14.6 merge gate; §16 item 18 |
| S5 | §4.3 Collector PR #233 versus the extension release |
| S6 | §8.5 |
| S7 | §5.3 |
| S8 | §2.3 cutover boundary |
| S9 | §13 PR text rule; §15 slicing |
| N1 | §4.3 release order |
| N2 | §2.4: the default is 10 GiB; decimal suffixes apply only to operator values (Appendix B) |
| N3 | §6.2 `Load` then `For`, with no surface-dependent error (D18) |
| N4 | D13; §14.3 admission rows |
| N5 | §7.1 drains |
| N6 | §13 PR text rule |

## Appendix B. Old-plan errata and their resolution

The errata of `docs/plans/2026-10-09-otel-gateway.md`, by old section, and where this plan resolves each.

| Old section | Erratum | Resolution |
|---|---|---|
| Header | Cited `libs/server` and `libs/protocol` as checked paths. | Header cites post-carve-out paths (§4.1). |
| Header | Treated as frozen pre-implementation design. | Status "maintained" (D6, §13). |
| §1 | "Refuse the connection" over the TCP cap. | Reset (§8.1, §8.5). |
| §1 | No decision for the passthrough close policy or the dumps failure policy. | §3, §7.5, §8.5. |
| §1 | Traffic table missed the 8080 static downloads and the 8888 probe paths. | §2.1, D1, D2. |
| §2 | "Sent again on the next scan tick"; only `*.hprof*` retained. | §2.4 backoff, pruning by age and size. |
| §2 | `DIAGNOSTIC_PENDING_MAX_BYTES` (10 GiB). | The old plan was right: the default is `10*1024*1024*1024`. The review's correction to 10 GB was wrong; only operator values with `K`/`M`/`G`/`T` use powers of 1000 (§2.4). |
| §2 | One failed upload ends the scan tick; not tied to the no-shed rule. | §2.4, §3 "Shedding", §7.4. |
| §2 | "A quiet drop" when nginx fails the dial. | §2.4 marks FIN versus reset as unverified; §8.5 does not rely on it. |
| §3.2 | Layout missed `internal/units`, `internal/telemetry`, `internal/ruleswatch`; "no Collector imports" was false for `ruleswatch`. | §4.1 with import rules. |
| §3.2 | Package list and dependency list disagreed (the emulator needs `x/sys`). | §4.2, §5.1. |
| §3.2 | Pinned `v0.158.0`; no version rule. | §4.6, D5. |
| §3.2 | Extensions "use `confmap`". | §4.1: `confmap` in tests only. |
| §3.2, §11 | No release order; `replace` not mentioned. | §4.2, §4.3. |
| §3.2 | Selective Dockerfile copies. | §4.2. |
| §3.4 | `rules_file` path; partial `memory_limiter`; exporters always declared; zero pipelines not addressed. | §9.1, §9.5, §9.6. |
| §4.1 | `POST` "forwarded verbatim" implied it was stored. | §2.4, §7.1. |
| §4.1 | Dump types missed `other`; no classification or path rule. | §7.2. |
| §4.1 | TLS mode "bypasses the proxy". | §16 item 8. |
| §4.2 | Status pass-through without exceptions; no 502 versus 204 decision; no client-failure behavior; no early-answer rule. | §7.5, D3. |
| §4.2 | Over-concurrency data loss not stated. | §7.1 step 11, D9, §11. |
| §4.2 | Rule 3 "until G0 proves otherwise". | §3 drain before answering, D7. |
| §4.2 | No path canonicalization. | §7.1 step 2. |
| §4.3 | 64 KB per upload. | §7.8: bound 128 KiB. |
| §4.3 | No per-leg deadline table; response body unbounded. | §7.3. |
| §4.3 | Environment proxy and compression not mentioned. | §7.4. |
| §4.3 | 1 MB cap attributed to the wrong nginx. | §2.4: the dumps collector's own limit is 10G. |
| §4.4 | `idle_timeout` keep-alive role; `connect_timeout` TLS role; per-type caps; `upstream_tls`; size syntax; validation; drain versus grace; credentials in the URL. | §10.1, §10.3, §9.6. |
| §5.1 | No socket-leak fact, no half-close fact, no pod suffix, no read-ahead replay rule. | §2.4, §8.2, §8.4. |
| §5.2 | `io.Copy`; no close table; no write bound after half-close; discard bytes; discard FIN; log levels. | §8.5, §8.6. |
| §5.2 | The 30 s reply requirement had no mechanism. | §8.4 `upstream_reply_timeout`. |
| §5.3 | Throttling rationale not tied to the watchdog budget. | §8.4. |
| §5.4 | Validation details; memory figures; "one change in `libs/wire/server`"; "Stop closes it". | §10.2, §8.10, §5. |
| §5.4 | Accept failures. | §8.1. |
| §6.1 | `NUMBER_OF_PODS`; in-process reload. | §9.1. |
| §6.2 | Trace response semantics. | §9.2. |
| §6.4 | Probe paths. | D2, §9.4. |
| §7 | `upstream_tls` condition never evaluated. | §2.2, D7. |
| §8.1 | Inert example; validation semantics; identity sources; `service` meaning. | §6.1, §6.2, §6.4. |
| §8.2 | Debounce, change detection, first load, `Reevaluate` skip, kubelet delay. | §6.5, §8.8. |
| §9 | "Upstream unreachable" status; TCP fatal callback. | D4, §12. |
| §10.1 | Kept diag-proxy value names; placeholder memory; Service takeover; Zipkin upstream. | §10.4, §9.7, §16 item 3. |
| §11 | Seven PR-sized stages delivered as one PR; G0 unrun; tags never made; validation gate; external dependencies; emulator stage; adversarial fixtures; smoke test; G6 notes. | §15, D7, §4.3, §14, §16. |
| §11 | G3 acceptance said "close". | §15 P9 and §8.5: reset. |
| §12 | `service` label; outcome list; gauge meaning; forwarded and discarded semantics; label values. | §11. |
| §13 | "Allocate nothing until started"; `confmap` import; missing version-drift and leak risks. | §4.5, §4.1, §17. |
