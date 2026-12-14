# Profiler gateway

The gateway is two OpenTelemetry Collector extensions that ship in the `qubership-otec` distribution:
`profiler_dumps` takes dump uploads over HTTP, and `profiler_tcp` takes profiler agent sessions over TCP. Each one
forwards traffic to its upstream (`passthrough`) or drops it (`discard`), per source, by rules.

## Rules

Rules live in a separate mounted file that both extensions can share, and in each extension's own config. The gateway
reloads the file when it changes, with no restart.

```yaml
rules:
  - match:
      service: "chatty-*"           # profiler_tcp only
    mode: discard
  - match:
      namespace: "load-test-*"
      dump_type: [hprof]            # profiler_dumps only
    mode: discard
  - match: { namespace: "billing" }
    mode: passthrough               # both extensions
```

- `namespace`, `service`, and `pod` are globs in Go [`path.Match`](https://pkg.go.dev/path#Match) syntax.
  `dump_type` is a list of `hprof`, `td`, `gc`, and `other`.
- `mode` is `passthrough` or `discard`.
- The keys of one rule combine with AND. An omitted key matches anything, so a rule with no `match` keys matches
  every identity on both extensions.
- A rule never matches a key the source does not have, whatever its glob: `namespace: "*"` does not match an upload
  whose path carries no namespace.
- The first matching rule of the file wins, then the first matching inline rule, then the extension's `mode`.
- A `passthrough` rule on an extension without an upstream discards. Each load of such a file logs a warning that names
  the rules, and each request or session discarded this way adds to
  `profiler_gateway_passthrough_without_upstream_total`.

### Validation

The file holds one YAML document whose only key is `rules`. The gateway rejects the whole file when it has a second
document or an unknown key, when a `mode` is not `passthrough` or `discard`, when a glob is invalid, when `dump_type` is
an empty list or names an unknown type, when a key has no value (`namespace:` with nothing after it), or when one rule
combines `service` with `dump_type`: no extension evaluates both. An empty file means no rules. Errors name a rule by
its position, starting at 1.

The gateway also rejects a file that uses a YAML anchor, alias, or merge key (`<<`) anywhere, because each one can
supply a key with no value that the check above does not see; the error names the line.

Both extensions accept or reject a shared file the same way. Each then skips the rules with a key it does not evaluate:
`profiler_dumps` skips rules with `service`, and `profiler_tcp` skips rules with `dump_type`. Inline rules are never
shared, so an inline rule with a key the extension does not evaluate is a config error.

### Where the keys come from

| Key | `profiler_tcp` | `profiler_dumps` |
| --- | --- | --- |
| `namespace` | The handshake's namespace: the agent's `CLOUD_NAMESPACE` JVM property or env var, then `NAMESPACE`, then the namespace file, else `unknown`. Always present. | URL segment 1 after the path prefix, which diagtools builds from `CLOUD_NAMESPACE`, then `NAMESPACE`, then the service-account file, else `unknown`. Absent when the path does not have nine segments. |
| `service` | The handshake's service: `MICROSERVICE_NAME`, then `SERVICE_NAME`, then a name derived from the server name, else `unknown`. It is not necessarily the Kubernetes Service name. Always present. | Absent, so rules with `service` apply to `profiler_tcp` only. |
| `pod` | The handshake's pod cut at the first `_`. Always present. | URL segment 8 cut at the first `_`. Absent when the path does not have nine segments. |
| `dump_type` | Absent. | From the file name in the last path segment. Always present. |

Both clients append `_<start timestamp>` to the pod name when they know it, and a Kubernetes pod name cannot contain
`_`, so `pod: "api-7d9f8b6c5-x2x4z"` matches `api-7d9f8b6c5-x2x4z_1732924800000`. diagtools falls back to the host name
without a suffix, which the cut leaves unchanged. The upstream still receives the full name.

A JVM property can give the agent a different namespace from the one diagtools uses for the same pod. An exact
`namespace` rule in a shared file can then route that pod's profiler sessions and its dumps differently.

### Reloads and a broken file

Kubelet takes up to about a minute to update a mounted ConfigMap, so expect that delay between `kubectl apply` and the
reload. Mount the ConfigMap as a directory: a `subPath` mount never updates.

A file that fails to load leaves the previous rules in effect; before the first successful load only the inline rules
and the extension's `mode` apply. The gateway logs a warning, adds to
`profiler_gateway_rules_reload_total{result="failure"}`, and reports a recoverable error status for the extension. If
your health check does not reflect component status, alert on any increase of that series over 10 minutes:

```promql
increase(profiler_gateway_rules_reload_total{result="failure"}[10m]) > 0
```

## Sizes

A size setting takes plain bytes or an IEC suffix in exact case: `4096`, `4096B`, `64KiB`, `64MiB`, `10GiB`, `1TiB`.
`K`, `M`, `G`, `T`, `KB`, `MB`, `GB`, and `TB` are rejected in any case, because profiler-backend reads `MB` as a power
of 1024 and diagtools reads `M` as a power of 1000. A miscased IEC suffix such as `64mib` and a number in exponent form
are rejected too.

## `profiler_dumps`

`profiler_dumps` takes diagtools uploads under `path_prefix` and forwards each one to `upstream` or discards it. `GET`
and `HEAD` under `static_path_prefixes` go to the same upstream, so tools and the dev-mode agent still download from
port 8080. Every other path gets 404.

### `profiler_dumps` settings

| Key | Default | Unit | Phase or peer timeout | Validation |
| --- | --- | --- | --- | --- |
| `endpoint` | `0.0.0.0:8080` | host:port | | non-empty |
| `upstream` | none | URL | | `http` or `https` with a host; no userinfo, query, or fragment; required when `mode` is `passthrough` |
| `mode` | `passthrough` | | | `passthrough` or `discard` |
| `path_prefix` | `/diagnostic` | path | | starts with `/`, canonical, no trailing slash |
| `allowed_methods` | `[PUT, POST, DELETE]` | | | non-empty subset of `PUT`, `POST`, `DELETE` |
| `static_path_prefixes` | `[/api/v1/]` | paths | | each starts and ends with `/`, canonical, does not overlap `path_prefix`; an empty list disables the route |
| `connect_timeout` | `5s` | duration | `dial`: DNS, TCP, and TLS | > 0 |
| `read_header_timeout` | `10s` | duration | request headers; rejected requests | > 0 |
| `idle_timeout` | `60s` | duration | `request_body`, `response_body`, `drain`, `respond`, static response headers, and keep-alive idle between requests; nginx's `client_body_timeout` and `proxy_send_timeout` default to the same 60 s | > 0 |
| `response_header_timeout` | `10m` | duration | `response_headers`; must exceed `DIAGNOSTIC_UPLOAD_TIMEOUT` (5 minutes by default) and the store's time after the last byte | > 0 |
| `slot_wait_timeout` | `30s` | duration | `slot_wait` | ≥ 0; 0 means no wait |
| `drain_timeout` | `30s` | duration | shutdown | > 0 |
| `max_body_size` | `10GiB` | bytes | the cap for every dump type without its own cap; the dumps collector rejects a body over 10 GiB with 413 (`client_max_body_size 10G`), which diagtools retries forever, so the default discards such an upload with 204 instead | > 0 |
| `max_body_size_per_type` | `{}` | bytes per type | replaces `max_body_size` for its dump type and may exceed it; the dumps collector still rejects a body over 10 GiB with 413, which diagtools retries forever | keys `hprof`, `td`, `gc`, `other`; values > 0 |
| `max_concurrent_uploads` | `16` | count | | > 0 |
| `rules` | `[]` | | | valid rules whose keys the dumps surface evaluates |
| `rules_file` | none | path | | absolute |

Validation reports every invalid key in one message. Sizes follow [Sizes](#sizes).

`idle_timeout` also bounds keep-alive idle: the gateway closes a client connection that sits idle between two requests
for longer, 60 s by default.

`response_header_timeout` must exceed diagtools' `DIAGNOSTIC_UPLOAD_TIMEOUT` and the store's time after the last byte,
whichever is longer. With the default 5-minute client timeout, the client gives up first. After the last byte, the
store may still copy the file to its volume, or, in HTTP storage mode, send the whole body to its own store under
nginx's `proxy_read_timeout 120`.

Write an upstream host as a trailing-dot FQDN, such as `http://dumps-collector.profiler.svc.cluster.local.:8080`. Go
resolves the name on every dial, and a short name goes through each search domain first, which spends
`connect_timeout` on lookups that fail.

The gateway logs the upstream only in its redacted form, and validation rejects an upstream with userinfo. Upstream
failures show in `profiler_gateway_upstream_errors_total` and in warn logs. They never change the extension's component
status, so a store outage leaves the Collector healthy. A serve failure after the listener binds is logged at error and
reported as a permanent error status, and the rest of the Collector keeps running.

### `profiler_dumps` request flow

The gateway reads every upload it admits to its end before it answers. In order:

1. A path that is not canonical gets 400. nginx would normalize such a path to a namespace or pod the rules never saw.
2. `GET` and `HEAD` under `static_path_prefixes` go to the static route.
3. A path outside `path_prefix` gets 404, and a method outside `allowed_methods` gets 405.
4. The rules select the mode. A `discard` drains the body and answers 204 without taking a slot.
5. A passthrough `DELETE` goes to the upstream at once, with no slot and no cap.
6. A declared `Content-Length` over the cap for the dump type drains and answers 204.
7. The upload waits up to `slot_wait_timeout` for one of `max_concurrent_uploads` slots, reading nothing. If none frees,
   an `hprof` upload gets 503 before any body byte is read, so diagtools keeps the file and retries; any other type is
   drained and gets 204.
8. The upload streams to the upstream.

Each leg of an exchange has one phase at a time, and the phase selects its budget:

| Leg | Phase | Budget key | Default | Runs while | Progress | On expiry |
| --- | --- | --- | --- | --- | --- | --- |
| client | request headers | `read_header_timeout` | 10s | headers arrive | none (absolute) | the connection is closed |
| client | keep-alive idle between requests | `idle_timeout` | 60s | no request in progress | none | the connection is closed |
| client | rejected request (400, 404, 405, 503) | `read_header_timeout`, then `Connection: close` | 10s | the server discards the unread body | none (absolute) | the connection is closed |
| none | `slot_wait` | `slot_wait_timeout` | 30s | waiting for a slot | none (absolute) | 503 for `hprof`, else drain and 204 |
| upstream | `dial` (DNS, TCP, TLS) | `connect_timeout` | 5s | the transport dials | none (absolute) | upstream fault |
| client | `request_body` | `idle_timeout` | 60s | the gateway reads the client | a client read | client fault |
| upstream | `request_body` | `idle_timeout` | 60s | the gateway waits for the upstream to take body bytes | an upstream write | upstream fault |
| upstream | `response_headers` | `response_header_timeout` | 10m | from the end of the body to the response headers | none (absolute) | upstream fault |
| upstream | `response_body` | `idle_timeout` | 60s | the gateway reads up to 64 KiB of the response body | an upstream read | upstream fault, status kept |
| client | `drain` | `idle_timeout` | 60s | the gateway discards the rest of the body | a client read | client fault |
| client | `respond` | `idle_timeout` | 60s | the answer is written | a client write | client fault |

An upstream expiry aborts the upstream request only: the gateway drains the rest of the body and then answers. A client
expiry closes the client connection with no answer and aborts the upstream request, so a partial body never reaches the
store as a complete one. No timeout covers a whole upload; `DIAGNOSTIC_UPLOAD_TIMEOUT` on the client is the ceiling.

### `profiler_dumps` upload outcomes

The first matching row decides the answer, the `outcome` label of `profiler_gateway_upload_bytes_total`, and the log
level:

| # | Condition | Answer | Outcome | `upstream_errors_total` | Log |
| --- | --- | --- | --- | --- | --- |
| 1 | Body incomplete, or a client fault | abort, no status | `client_aborted` | +1 only if the upstream also failed | info |
| 2 | Discarded by mode or rule, or by a passthrough rule without an upstream | 204 | `discarded` | no | debug |
| 3 | No slot within `slot_wait_timeout` | 503 for `hprof`, else 204 | `over_concurrency` | no | warn, names `max_concurrent_uploads` and `slot_wait_timeout` |
| 4 | Over the size cap, declared or streamed | 204 | `over_cap` | +1 if the upstream also failed | warn, names the setting and the dump type |
| 5 | Upstream fault before any status, or a final 1xx status | 502 | `upstream_error` | +1 | warn, names the phase |
| 6 | Upstream 2xx before the upstream read the end of the body | 502 | `upstream_error` | +1 | warn |
| 7 | Upstream status S | S, with up to 64 KiB of the upstream response body | `forwarded` if diagtools accepts S for the method, else `upstream_rejected` | +1 if the response body stalled or failed | debug for `forwarded`, warn otherwise |

diagtools accepts 200, 201, and 204 for `PUT` and `POST`, and 200, 204, 404, and 405 for `DELETE`. A 3xx passes
through and counts as `upstream_rejected`. An upload gets a 2xx only when the upstream answered after it read the whole
body, or when the gateway chose to drop the upload and read it to its end. Every other end gets no answer at all,
because diagtools deletes its file on any 2xx.

### `profiler_dumps` static download outcomes

The static route takes no slot, runs no rules, applies no cap, and streams the response. Without an upstream it answers
404. It allows `connect_timeout` for the dial, and `idle_timeout` for the response headers, for each upstream read of
the body, and for each write to the client.

| Condition | Answer | `upstream_errors_total{surface="dumps"}` | Log |
| --- | --- | --- | --- |
| The request has a body, declared or chunked | 400 through the reject path, with `Connection: close`; the upstream sees nothing | no | none |
| Upstream status S | S, body streamed | no | debug |
| Upstream fault before the headers | 502 | +1 | warn |
| Upstream fault after the headers were sent | abort: the client sees a cut response, never a complete one | +1 | warn |
| Client fault | abort | no | debug |

## `profiler_tcp`

`profiler_tcp` takes profiler agent connections. It reads the handshake, matches the agent's namespace, service, and
pod against the rules, and then relays the connection to `upstream` byte for byte, handshake included, or serves it
with a discard collector that stores nothing.

### `profiler_tcp` settings

| Key | Default | Unit | State or peer timeout | Validation |
| --- | --- | --- | --- | --- |
| `endpoint` | `0.0.0.0:1715` | host:port | | non-empty |
| `upstream` | none | host:port | | `host:port` with a host and a port from 1 to 65535; required when `mode` is `passthrough` |
| `mode` | `passthrough` | | | `passthrough` or `discard` |
| `connect_timeout` | `5s` | duration | `dial`: DNS and TCP | > 0 |
| `handshake_timeout` | `10s` | duration | `handshake` | > 0 |
| `upstream_reply_timeout` | `30s` | duration | `upstream_reply`; the agent's 30 s read timeout | > 0 |
| `idle_timeout` | `60s` | duration | `relay` without a pending upstream write; above the collector's 40 s read deadline | > 0 |
| `upstream_write_timeout` | `10m` | duration | `relay` with a pending upstream write; nginx's default `proxy_timeout` | > 0 |
| `half_close_timeout` | `30s` | duration | `half_close`; the agent's 30 s read timeout | > 0 |
| `max_connections` | `256` | count | | > 0 |
| `copy_buffer_size` | `32KiB` | bytes | | at least `1KiB` |
| `discard.rotation_period` | `0` | duration | sent to a discarded agent in the `INIT_STREAM_V2` reply; 0 turns time-based rotation off | ≥ 0, whole milliseconds |
| `discard.required_rotation_size` | `4MiB` | bytes | sent to a discarded agent in the `INIT_STREAM_V2` reply | > 0 |
| `rules` | `[]` | | | valid rules whose keys the tcp surface evaluates |
| `rules_file` | none | path | | absolute |

Validation reports every invalid key in one message. Sizes follow [Sizes](#sizes).

A connection over `max_connections` is reset on accept. Each passthrough session holds two file descriptors, so keep
`max_connections` below half the pod's `nofile` limit.

Write the upstream host as a trailing-dot FQDN, such as `profiler-collector.profiler.svc.cluster.local.:1715`, for the
same reason as on `profiler_dumps`: a short name goes through each search domain within `connect_timeout`.

The accept loop retries every error with a backoff and never stops the Collector. A discarded session uses the
collector's own deadlines: a 40 s read timeout and a 2 s write timeout.

### `profiler_tcp` modes

| Mode | Backend load | Agent log | Dumper status | UI commands | Reversible |
| --- | --- | --- | --- | --- | --- |
| `passthrough` | full | quiet | alive | work | n/a |
| `discard` | none | quiet | alive | lost | yes, on reconnect after a rules change |
| refused or reset by the gateway | none | one warning until the next connect | dead, retries after 10 s | lost | yes, after the restart interval |

A discarded agent gets the real version reply, stream handles, and every ack, so it logs nothing and keeps sending. The
ack byte also carries the commands from the UI, so a discarded agent cannot be asked for a heap or thread dump. Discard
relieves the backend and the network, not the profiled service.

A rules change that alters the mode of an open session resets it with reason `reload`, and the agent reconnects into the
new mode after its 10-second restart interval and resends its dictionary. This is the only way to leave `discard`,
because the upstream never saw the handshake of a discarded connection. A session still reading its handshake is left
open and reads the new rules when it decides.

### `profiler_tcp` session ends

Every end of a session adds one to `profiler_gateway_connections_closed_total{reason, state}`, with the state the
session was in. A reset makes the agent retry after its 10-second restart interval; a FIN makes it wait out its
30-second read timeout first.

| Reason | When | Agent leg | Upstream leg | `upstream_errors_total{surface="tcp"}` | Log |
| --- | --- | --- | --- | --- | --- |
| `refused` | over `max_connections` | reset | none | no | debug |
| `bad_handshake` | bad or missing handshake | reset | none | no | debug for zero bytes, else info, at most once per minute |
| `expired` | a state's budget ran out | reset | close | +1 in `dial`, `upstream_reply`, and `half_close`, and in `relay` unless the agent stopped reading; none in `handshake` | warn when it adds an upstream error, else info |
| `dial_failed` | dial error | reset | none | +1 | warn |
| `upstream_closed` | upstream EOF in `upstream_reply` or `relay`, agent not silent | reset | close | +1 | warn |
| `upstream_error` | upstream read or write error | reset | close | +1 | warn |
| `agent_silent` | the upstream ended `relay` after 30 s without a byte from the agent | reset | close | no | debug |
| `agent_error` | agent read or write error | reset | close | no | debug |
| `agent_closed` | agent EOF, then the upstream ended cleanly within `half_close_timeout` | FIN | close | no | debug |
| `reload` | a rules change altered the mode | reset | close, if any | no | info |
| `shutdown` | extension shutdown | reset | close, if any | no | debug |
| `discard_ended` | a discard session ended on its own: read timeout, protocol error, `COMMAND_CLOSE`, agent EOF | FIN | none | no | debug |

The discard collector's own records go to the Collector's logger at their own level, with the agent's namespace,
service, and pod, so its debug records appear when the Collector logs at debug.

### `profiler_tcp` memory and latency

`BenchmarkEchoRoundTrip1KiB` in `internal/tcp` writes 1 KiB on one connection and reads it back from an echoing
upstream on loopback. A round trip took about 24 µs direct and about 52.6 µs through a relaying session, so the gateway
adds about 28.5 µs per round trip, two hops each way.

`BenchmarkIdleSessionMemory` opens 100 relaying sessions whose copies both block in reads, the state of a connected
agent between flushes. Heap and stacks grew by about 75 KiB per session, which includes the benchmark's own two
sockets per session. Most of it is the two `copy_buffer_size` buffers, 64 KiB at the default.

## Metrics

Each extension creates its instruments on the Collector's meter provider, with its import path as the scope name.
Counters carry `_total` in their names and set no unit.

### Shared metrics

| Name | Instrument | Help text | Labels and values |
| --- | --- | --- | --- |
| `profiler_gateway_bytes_forwarded_total` | counter | Bytes handed to the upstream: request bodies on dumps, agent-to-collector bytes on tcp. | `surface` = `dumps`, `tcp` |
| `profiler_gateway_bytes_discarded_total` | counter | Bytes received and not handed to the upstream: discarded by mode or rule, over the size cap, over the concurrency cap, or drained after an upstream fault or an early answer. | `surface` = `dumps`, `tcp` |
| `profiler_gateway_upstream_errors_total` | counter | Upstream failures: dial, TLS, timeouts, transport errors, an early 2xx on dumps, and an upstream that ends an agent session on tcp. | `surface` = `dumps`, `tcp` |
| `profiler_gateway_rules_reload_total` | counter | Rules file loads, by result. | `surface` = `dumps`, `tcp`; `result` = `success`, `failure` |
| `profiler_gateway_passthrough_without_upstream_total` | counter | Requests or sessions a passthrough rule selected and the gateway discarded because the surface has no upstream. | `surface` = `dumps`, `tcp` |

### `profiler_dumps` metrics

| Name | Instrument | Help text | Labels and values |
| --- | --- | --- | --- |
| `profiler_gateway_uploads_in_flight` | up-down counter | Uploads that hold one of the max_concurrent_uploads slots now. | none |
| `profiler_gateway_upload_bytes_total` | counter | Bytes of dump uploads received from clients, by dump type and outcome. | `dump_type` = `hprof`, `td`, `gc`, `other`; `outcome` = `forwarded`, `upstream_rejected`, `upstream_error`, `discarded`, `over_cap`, `over_concurrency`, `client_aborted` |

- `bytes_discarded_total{surface="dumps"}` also grows on over-cap and over-concurrency discards and on drains after an
  upstream fault, so an alert meant to catch a forgotten `discard` also fires under load. `upload_bytes_total` by
  `outcome` tells them apart.
- `bytes_forwarded_total{surface="dumps"}` counts bytes handed to the upstream connection, not bytes the store
  confirmed.

### `profiler_tcp` metrics

| Name | Instrument | Help text | Labels and values |
| --- | --- | --- | --- |
| `profiler_gateway_connections_active` | up-down counter | Agent sessions open now, by mode. | `mode` = `passthrough`, `discard` |
| `profiler_gateway_connections_total` | counter | Agent sessions started, by mode. A discard session starts after a valid handshake, a passthrough session after a successful dial. | `mode` = `passthrough`, `discard` |
| `profiler_gateway_connections_closed_total` | counter | Agent connections ended, by reason and by the state they ended in. | `reason` = `refused`, `bad_handshake`, `expired`, `dial_failed`, `upstream_closed`, `upstream_error`, `agent_silent`, `agent_error`, `agent_closed`, `reload`, `shutdown`, `discard_ended`; `state` = `admission`, `handshake`, `dial`, `upstream_reply`, `relay`, `half_close`, `discard` |

- `bytes_forwarded_total{surface="tcp"}` counts agent-to-collector bytes as they are written, so the rate shows while a
  pod-lifetime connection is open. `bytes_discarded_total{surface="tcp"}` counts every byte a discarded agent sends, its
  handshake included.
- `connections_closed_total{reason="reload", state="discard"}` replaces PR #1075's
  `connections_closed_by_reload_total{mode="discard"}`. Any other state with `reason="reload"` was a passthrough
  session.
- `connections_closed_total{reason="agent_silent"}` counts sessions the agent abandoned after a failure.

## Smoke and load tests

`make smoke-gateway` (root) builds a test Collector with both extensions from `test/otelcol-builder.yaml`, packs it
into the `test/Dockerfile` image, and runs the `smoke_gateway`-tagged tests in `libs/tests/gateway` against it, the
dumps collector image, and an in-process wire collector. `make load-gateway` runs the `load`-tagged 10 GiB upload test
on the same image; the `gateway-load` workflow runs it on demand.
