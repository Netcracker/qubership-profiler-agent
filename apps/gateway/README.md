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
- The keys of one rule combine with AND. An omitted key matches anything.
- A rule never matches a key the source does not have, whatever its glob: `namespace: "*"` does not match an upload
  whose path carries no namespace.
- The first matching rule of the file wins, then the first matching inline rule, then the extension's `mode`.
- A `passthrough` rule on an extension without an upstream discards. Each load of such a file logs a warning that names
  the rules, and each request or session discarded this way adds to
  `profiler_gateway_passthrough_without_upstream_total`.

### Validation

The file holds one YAML document whose only key is `rules`. The gateway rejects the whole file when it has a second
document or an unknown key, when a `mode` is not `passthrough` or `discard`, when a glob is invalid, when `dump_type` is
an empty list or names an unknown type, or when one rule combines `service` with `dump_type`: no extension evaluates
both. An empty file means no rules. Errors name a rule by its position, starting at 1.

Both extensions accept or reject a shared file the same way. Each then skips the rules with a key it does not evaluate:
`profiler_dumps` skips rules with `service`, and `profiler_tcp` skips rules with `dump_type`. Inline rules are never
shared, so an inline rule with a key the extension does not evaluate is a config error.

### Where the keys come from

| Key | `profiler_tcp` | `profiler_dumps` |
|---|---|---|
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
