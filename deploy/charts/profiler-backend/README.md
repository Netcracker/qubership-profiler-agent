# profiler-backend Helm chart

Deploys the Go profiler backend (`docs/design/04-storage-layout.md`):

- **collector** — StatefulSet with one RWO PVC per replica (`volumeClaimTemplates`), a governing headless Service for query fan-out, and an L4 Service for agent TCP (port 1715).
- **query** — stateless Deployment + ClusterIP Service (`/api/v1`, port 8080).
- **maintain** — CronJob (default) or a singleton Deployment loop.
- **seaweedfs** (optional) — in-cluster dev S3 store for smoke runs, installed from the upstream [SeaweedFS chart](https://github.com/seaweedfs/seaweedfs/tree/master/k8s/charts/seaweedfs) as a subchart; storage is an emptyDir.
- **mcp** (optional, off by default) — the MCP server for AI agents: a stateless Deployment and a ClusterIP Service
  (`/mcp`, port 8090) that read from the query Service. See [MCP server](#mcp-server).
- **monitoring** (optional) — ServiceMonitor/PodMonitor objects and a PrometheusRule with the baseline alerts.

The collector, query, and maintain workloads read the S3 credentials from a Secret **mounted as a volume** (`S3_ACCESS_KEY_FILE` / `S3_SECRET_KEY_FILE`); the values never appear in pod specs or env blocks (`01-write-contract.md` §9, `04` §6).

## Quick start (kind)

Run the commands in both quick starts from the repository root. `helm dependency update` downloads the SeaweedFS subchart that `Chart.yaml` pins; `helm install` fails without it.

```bash
docker build -f apps/profiler-backend/Dockerfile -t profiler-backend:dev .
kind create cluster --name profiler
kind load docker-image profiler-backend:dev --name profiler
helm dependency update deploy/charts/profiler-backend
helm install profiler deploy/charts/profiler-backend -f deploy/kind/values-kind.yaml
kubectl rollout status statefulset/profiler-profiler-backend-collector --timeout=180s
```

`make kind-smoke` automates the same flow end to end: build, load, install, wait for READY, then run the in-cluster smoke (agent emulator → collector → seal → SeaweedFS → `query /calls` + `/tree`, a cold-only phase with the collector scaled to zero, and recovery).

## Quick start (OrbStack)

OrbStack's k8s shares the host Docker daemon — no image loading step — and ships a built-in LoadBalancer, so the agent Service gets a host-reachable IP:

```bash
docker build -f apps/profiler-backend/Dockerfile -t profiler-backend:dev .
kubectl config use-context orbstack
helm dependency update deploy/charts/profiler-backend
helm install profiler deploy/charts/profiler-backend -f deploy/kind/values-orbstack.yaml
kubectl rollout status statefulset/profiler-profiler-backend-collector --timeout=180s
kubectl get svc profiler-profiler-backend-collector-agent   # EXTERNAL-IP serves agent TCP :1715
```

The same smoke runs against it: `make kind-smoke KIND_CONTEXT=orbstack KIND_SKIP_LOAD=1`.

Point a real agent at the LoadBalancer IP (`-Dprofiler.host=<EXTERNAL-IP>`), or port-forward the query Service for the API:

```bash
kubectl port-forward svc/profiler-profiler-backend-query 8080:8080
curl "localhost:8080/api/v1/calls?from=...&to=..."
```

## Values

| Key | Default | Notes |
|---|---|---|
| `image.registry` / `image.repository` / `image.tag` | `"" / profiler-backend / dev` | One image, one binary; the subcommand is the container arg. |
| `s3.endpoint` | `""` | Required unless `seaweedfs.enabled`; `https://` enables TLS. |
| `s3.bucket` | `profiler-data` | Created by the services on first connect. |
| `s3.auth.existingSecret` | `""` | Secret with keys `access-key` / `secret-key`; wins over the inline pair. Production should use this. With `seaweedfs.enabled`, point `seaweedfs.s3.credentials.admin.existingSecret` at the same Secret. The pods read the keys only at startup, so restart the collector, the query service, and the `maintain` Deployment after you change the Secret. With `seaweedfs.enabled`, restart the SeaweedFS pod too, or it keeps the old keys and rejects every profiler request. The new pod starts with an empty emptyDir, so the stored objects are lost. |
| `s3.auth.accessKey` / `secretKey` | `""` | Renders a chart-managed Secret — dev/smoke only. |
| `s3.auth.mountPath` | `/etc/profiler/s3` | Where every workload mounts the Secret. |
| `s3.tls.caCert` | `""` | PEM CA bundle for a private/internal CA on the S3 endpoint. Renders a chart-managed Secret — dev/smoke only. |
| `s3.tls.existingSecret` | `""` | Secret with the CA bundle under key `ca.crt`; wins over the inline `caCert`. Production should use this. |
| `s3.tls.insecureSkipVerify` | `false` | Skips TLS certificate verification for the S3 endpoint entirely. Dev/smoke only — never set in production. |
| `collector.replicas` | `2` | Scale to the expected agent fan-in (04 §3.5). |
| `collector.storage.size` | `20Gi` | **Must exceed `chunksStagingMaxBytes`** — the budget bounds only segment files; WALs, SQLite partitions, seal scratch, and hot-retention parquet share the PV outside it (04 §3.5). |
| `collector.storage.storageClassName` | `""` | Empty = the cluster's default class (kind: local-path; OrbStack: its own). The field is omitted, not set to `""`. |
| `collector.chunksStagingMaxBytes` | `10GB` | `PROFILER_CHUNKS_STAGING_MAX_BYTES` (01 §4.6). |
| `collector.hotRetention` | `15m` | `PROFILER_HOT_RETENTION` (01 §6.3). |
| `collector.agentService.type` | `ClusterIP` | `NodePort` / `LoadBalancer` (OrbStack) for host-reachable agents. |
| `collector.terminationGracePeriodSeconds` | `100` | ≥ the 03 §5.4 shutdown budget. |
| `collector.env`, `query.env`, `maintain.env` | `{}` | Extra env (name → value) for the remaining `PROFILER_*` knobs. |
| `pvc.metadata.annotations` | `{}` | Annotations for the collector PVCs (`volumeClaimTemplates`). Values must be strings. See [PVC annotations](#pvc-annotations) before changing it on an existing release. |
| `query.replicas` / `query.port` | `2` / `8080` | Stateless; scale horizontally. |
| `query.links` | `[]` | Trace and logs link buttons of the call tree page: a list of `{label, kind, url_template}` entries, passed as `PROFILER_LINKS` (02 §2.8). A malformed entry stops the query pod at startup. |
| `mcp.enabled` | `false` | Renders the MCP Deployment and its ClusterIP Service. See [MCP server](#mcp-server). |
| `mcp.port` / `mcp.replicas` | `8090` / `1` | Stateless; any replica answers any request. |
| `mcp.queryUrl` | `""` | Base URL of the query service; empty means this release's query Service. |
| `mcp.env` | `{}` | Extra env (name → value), such as `PROFILER_LOG_LEVEL`. |
| `maintain.mode` | `cronjob` | `deployment` runs the singleton loop — the only mode with `/metrics`. |
| `maintain.schedule` | `0 * * * *` | CronJob mode. |
| `retention.*TTL` | contract defaults | Per-class TTLs (01 §6.4) passed to maintain. |
| `seaweedfs.enabled` | `false` | Installs the SeaweedFS subchart as a dev/smoke S3 store: one all-in-one pod on an emptyDir. Other `seaweedfs.*` keys pass through to the subchart. |
| `seaweedfs.s3.credentials.admin.accessKey` / `secretKey` | `""` | Must equal `s3.auth.accessKey` / `secretKey` when `seaweedfs.enabled`. The render fails on a mismatch, but only if `s3.endpoint` is empty and both sides use inline keys. Include a letter in each key: the subchart does not quote them, so Kubernetes rejects an all-digit key. |
| `seaweedfs.s3.credentials.read.accessKey` / `secretKey` | `""` | Read-only identity that the profiler does not use. Set both when Argo CD or `helm template` renders the chart: otherwise each render generates a new pair, which replaces the pod and loses its objects. |
| `seaweedfs.s3.existingConfigSecret`, `seaweedfs.allInOne.s3.existingConfigSecret`, `seaweedfs.filer.s3.existingConfigSecret` | `null` | Secret with the full SeaweedFS S3 configuration, used instead of the generated one. The all-in-one pod takes the first of `allInOne.s3`, `s3`, and `filer.s3` that is set; the other gateways read only their own key. The Secret must include the `s3.auth` key pair; the chart does not check it. |
| `global.seaweedfs.serviceAccountName` | `seaweedfs` | Set a different name for each release when one namespace holds several releases with `seaweedfs.enabled`. |
| `seaweedfs.s3.credentials.admin.existingSecret` | `""` | Secret SeaweedFS reads its admin key pair from, instead of the inline pair. With `s3.auth.existingSecret`, set it to the same Secret together with `seaweedfs.s3.credentials.admin.accessKeyKey: access-key` and `secretKeyKey: secret-key`. The chart does not compare the two Secrets: if they hold different pairs, SeaweedFS rejects every profiler request. |
| `metrics.serviceMonitor.enabled` | `false` | Requires the prometheus-operator CRDs. Also creates the query and maintain PodMonitors; see the note under [Metrics contract](#metrics-contract). |
| `metrics.prometheusRule.enabled` | `false` | Ships `files/prometheus-rules.yaml` as a PrometheusRule. |

## In-cluster SeaweedFS

`seaweedfs.enabled=true` is for dev and smoke runs only. The objects live on an emptyDir and are lost with the pod.

Only the S3 port checks credentials. The Service also exposes the SeaweedFS master, volume, and filer ports, and any pod
that reaches them can read and change the stored objects. In a shared cluster, use an external S3 store, or restrict the
ports with the subchart's `seaweedfs.networkPolicy` values if the cluster's network plugin enforces NetworkPolicies.

Helm needs the subchart archive even with `seaweedfs.enabled=false`. Argo CD downloads it when it renders the chart from
Git, so its repo-server needs access to `https://seaweedfs.github.io`. Without that access, run
`helm dependency update` and `helm package` on a machine that has it, push the package to an internal chart repository,
and use that repository as the Application source.

### Remove the generated Secrets

The subchart keeps the Secrets it generates, `<release>-seaweedfs-s3-secret` and `<release>-seaweedfs-sftp-secret`,
after `helm uninstall` and after a switch to an external S3 store. The first one holds the inline S3 key pairs. Once the
release no longer uses SeaweedFS:

1. List the candidates. The names differ from the ones above if you set `seaweedfs.fullnameOverride` or
   `seaweedfs.nameOverride`, or if the release name contains `seaweedfs`.

   ```bash
   kubectl --context <kubeconfig-context> -n <namespace> get secret | grep -E -- '-(s3|sftp)-secret'
   ```

2. Delete the generated Secrets by name. Keep any Secret that your values reference, for example in
   `s3.auth.existingSecret`. Do not delete by label: your own Secrets can carry the same labels.

   ```bash
   kubectl --context <kubeconfig-context> -n <namespace> delete secret <s3-secret-name> <sftp-secret-name>
   ```

### Upgrade from the built-in MinIO

The chart no longer has `minio.*` values, and a render with `minio.enabled=true` fails.

**The stored objects are lost.** The built-in MinIO was a dev store on an emptyDir, and the upgrade deletes it. There is
no supported way to move its objects: the collector records each upload as done and does not send it to the new store.

1. Run `helm dependency update deploy/charts/profiler-backend`.
2. Remove the `minio` block from your values. For an external store, set `s3.endpoint` to its URL. For the bundled
   SeaweedFS, clear `s3.endpoint` (set it to an empty string if you reuse release values), set `seaweedfs.enabled: true`,
   and repeat the `s3.auth` key pair under `seaweedfs.s3.credentials.admin`. If the release uses
   `s3.auth.existingSecret` instead, set `seaweedfs.s3.credentials.admin.existingSecret` to the same Secret, with
   `accessKeyKey: access-key` and `secretKeyKey: secret-key`.
3. Run `helm upgrade` with your values file. If you reuse the values of the release, pass `--reset-then-reuse-values`
   and `--set minio.enabled=false`. `--reuse-values` omits the new defaults, so the render fails.

The upgrade restarts the collector, the query service, and the `maintain` Deployment, because the S3 endpoint changes.

## PVC annotations

`pvc.metadata.annotations` goes into the `volumeClaimTemplates` of the collector StatefulSet. It applies as is on a new
install. Kubernetes does not allow changes to `volumeClaimTemplates` on an existing StatefulSet, so setting or changing
the value on an existing release fails `helm upgrade` with `Forbidden`. A template change also never updates PVCs that
already exist.

For an existing release, annotate the PVCs, delete the StatefulSet with `--cascade=orphan`, and deploy the chart again.
The collector pods and their PVCs stay in place, and the recreated StatefulSet adopts them.

The steps below set the Argo CD prune guard. Check first that you need it:

- The guard matters when Argo CD tracks resources by label (`application.resourceTrackingMethod: label`, the default
  before Argo CD 3.0). Kubernetes copies the `app.kubernetes.io/instance` label of the StatefulSet selector to the
  generated PVCs, so Argo CD can treat them as resources of the Application and prune them.
- With annotation-based tracking (`annotation` or `annotation+label`), the generated PVCs have no tracking annotation,
  so Argo CD does not prune them. Skip the steps unless you need other annotations on the PVCs.
- `Prune=false` only stops pruning during a sync. To keep the PVCs when the Application itself is deleted, they also
  need `Delete=false`.

Finish each step before you start the next one.

1. Set the target cluster and namespace. The commands below pass them explicitly, so they do not depend on the current
   kubeconfig context.

   ```bash
   ctx=<kubeconfig-context>
   ns=<namespace>
   kubectl --context "$ctx" cluster-info
   ```

   With Argo CD, continue only if the cluster and `$ns` match the destination of the Application. For the server
   `https://kubernetes.default.svc`, that is the cluster where Argo CD runs.

   ```bash
   argocd app get <application>
   ```

2. Put the annotations in a values file, such as `pvc-annotations.yaml`. With Argo CD, set the same value in the
   Application instead.

   ```yaml
   pvc:
     metadata:
       annotations:
         argocd.argoproj.io/sync-options: Prune=false
   ```

3. Render the new manifests, and continue only if the command succeeds and the StatefulSet has the annotation in
   `volumeClaimTemplates`.

   With Helm, first download the SeaweedFS subchart. `helm upgrade` fails without it, even with the subchart disabled:

   ```bash
   helm dependency update deploy/charts/profiler-backend
   ```

   With Helm 3.14 or later:

   ```bash
   helm upgrade <release> deploy/charts/profiler-backend --kube-context "$ctx" -n "$ns" \
     --reset-then-reuse-values -f pvc-annotations.yaml --dry-run=client
   ```

   Do not use `--reuse-values`: it ignores the defaults of the new chart version, so a template that reads a value
   added since the last upgrade, such as `mcp.enabled`, fails to render. On an older Helm, pass all values of the
   release from a file:

   ```bash
   helm upgrade <release> deploy/charts/profiler-backend --kube-context "$ctx" -n "$ns" \
     -f <release-values.yaml> -f pvc-annotations.yaml --dry-run
   ```

   With Argo CD, do not use `helm upgrade` or the app diff: there is no Helm release, and a server-side diff fails on
   the immutable field. Render the manifests from Git:

   ```bash
   argocd app manifests <application> --source git
   ```

4. Find the collector StatefulSet, named `<fullname>-collector`, and list its PVCs with their sync options. Select them
   by name, not by label: Argo CD can overwrite `app.kubernetes.io/instance` on the StatefulSet, and a restored PVC can
   lack the labels.

   ```bash
   kubectl --context "$ctx" -n "$ns" get sts
   sts=<statefulset>
   kubectl --context "$ctx" -n "$ns" get pvc --no-headers -o custom-columns='NAME:.metadata.name,OPTIONS:.metadata.annotations.argocd\.argoproj\.io/sync-options' \
     | grep -E "^data-${sts}-[0-9]+ "
   ```

5. Annotate each listed PVC. `--overwrite` replaces the whole annotation, so repeat the options that the PVC already
   has. For a PVC that shows `Delete=false`, set `Delete=false,Prune=false`.

   ```bash
   kubectl --context "$ctx" -n "$ns" annotate pvc <pvc> --overwrite argocd.argoproj.io/sync-options=Prune=false
   ```

   Run the list command from step 4 again. Continue only if every PVC shows `Prune=false` and its earlier options.

6. Delete the StatefulSet without its pods:

   ```bash
   kubectl --context "$ctx" -n "$ns" delete sts "$sts" --cascade=orphan
   ```

7. Run the `helm upgrade` command from step 3 without the `--dry-run` flag. With Argo CD, sync the Application:

   ```bash
   argocd app sync <application>
   ```

## MCP server

`mcp.enabled=true` deploys `profiler-backend mcp`, which serves the profiler's agent tools over Streamable HTTP at
`/mcp`. It reads every result from the query Service, so it needs no S3 access and no storage.

The MCP server is in-cluster only. v1 has no authentication on MCP or on `/api/v1`: anyone who reaches the endpoint
can read the profiling data of every namespace, request parameters included. So the chart gives it a ClusterIP
Service and no Ingress or HTTPRoute. Reach it from a pod in the cluster at
`http://<fullname>-mcp.<namespace>.svc:8090/mcp`, or from a workstation through a port-forward:

```bash
kubectl port-forward svc/profiler-profiler-backend-mcp 8090:8090   # then http://localhost:8090/mcp
```

Do not publish it through an ingress of your own until authentication lands. `docs/agent-access.md` covers the
client setup.

## Metrics contract

Series names are stable — dashboards and the shipped alerts reference them; renames are breaking changes (a Go test, `pkg/metrics/collect_test.go`, pins them). Labels stay low-cardinality: `reason`, `object`, `kind`, `layer`, `result` — never pod, PK, or replica.

`collect` serves `/metrics` on the internal port (`:8081`), scrapable through LOADING/RECOVERY; `query` on its dedicated metrics port (`PROFILER_METRICS_PORT`, default `:8081`), kept off the external port so the ingress cannot reach `/metrics` or `/debug/pprof` (reports2#15) and scraped pod-directly by a PodMonitor; `maintain` on `PROFILER_METRICS_PORT` in deployment mode (CronJob pods exit too fast to scrape).

Upgrade note: `metrics.serviceMonitor.enabled` now creates a PodMonitor for `query` instead of a ServiceMonitor. Prometheus Operator treats a null `podMonitorSelector` as matching nothing, so a Prometheus that selects only ServiceMonitors stops scraping `query` after the upgrade. Set `podMonitorSelector` (and `podMonitorNamespaceSelector`, if you restrict namespaces) on that Prometheus to match the chart's PodMonitors. Qubership Monitoring Operator selects PodMonitors by default and needs no change.

| Series | Type | Meaning |
|---|---|---|
| `profiler_seal_rows_total` | counter | Calls sealed into parquet rows. |
| `profiler_seal_files_total` | counter | Parquet files produced by seal passes. |
| `profiler_seal_truncated_rows_total{reason}` | counter | Rows sealed with a NULL blob: `dict_miss`, `disk_budget`, `idle_timeout`, `mem_pressure`. |
| `profiler_seal_wal_bytes_read_total` | counter | `calls.wal` bytes seal passes read. |
| `profiler_seal_passes_total` | counter | Seal passes started, failed or not; the denominator of `seal_loop_errors_total`. |
| `profiler_seal_loop_errors_total` | counter | Failed seal passes. |
| `profiler_upload_uploaded_files_total` | counter | Parquet files confirmed in S3. |
| `profiler_upload_put_attempts_total{object}` | counter | S3 PUT calls, counted as each starts: `parquet`, `manifest`. |
| `profiler_upload_put_failures_total{object,reason}` | counter | Failed S3 PUT calls; `reason` is `permanent` (a 4xx other than 408 and 429, not retried until the slow re-test) or `transient` (everything else, including a PUT over `PROFILER_UPLOAD_PUT_TIMEOUT`). `reason="transient"` divided by `put_attempts_total` feeds `ProfilerUploadFailures`; `reason="permanent"` feeds `ProfilerUploadRejected`. |
| `profiler_upload_retried_puts_total` | counter | PUT attempts a retry followed. |
| `profiler_upload_quarantined_files_total` | counter | Parquet files moved to `upload-failed/`. |
| `profiler_upload_quarantined_objects_total` | counter | Manifest bodies parked under `upload-failed/`. |
| `profiler_upload_manifest_puts_total` | counter | Successful `pods/v1` manifest upserts. |
| `profiler_upload_swept_segments_total` | counter | Refcount-0 segments unlinked after upload. |
| `profiler_upload_passes_total` | counter | Upload passes started, failed or not; the denominator of `upload_loop_errors_total`. |
| `profiler_upload_loop_errors_total` | counter | Failed upload passes. |
| `profiler_janitor_parquet_deleted_total` | counter | Aged local parquet deleted past hot retention. |
| `profiler_janitor_partitions_dropped_total` | counter | Call-index partitions dropped from the hot tier. |
| `profiler_janitor_wals_purged_total` | counter | Pod-restarts whose WALs were purged. |
| `profiler_janitor_wals_fast_purged_total` | counter | The `wals_purged_total` subset purged by the near-empty fast path (03 §3.9 step 18a). |
| `profiler_janitor_segments_evicted_total` | counter | Segments evicted under the disk budget. |
| `profiler_janitor_evicted_bytes_total` | counter | Bytes freed by evictions. |
| `profiler_janitor_passes_total` | counter | Janitor passes started, failed or not; the denominator of `janitor_loop_errors_total`. |
| `profiler_janitor_loop_errors_total` | counter | Failed janitor passes. |
| `profiler_hotstore_segments_disk_bytes` | gauge | Segment bytes on disk (measured each janitor pass). |
| `profiler_hotstore_segments_disk_budget_bytes` | gauge | The configured budget. |
| `profiler_hotstore_hot_window_lag_seconds` | gauge | Age of the oldest hot-index row; sustained growth = stuck hot→cold handoff. |
| `profiler_hotstore_quarantine_objects{kind}` | gauge | Quarantined objects: `parquet`. Shrinks when the slow re-test re-queues an entry (it returns if S3 rejects it again) and when the age/size cap drops one; an entry S3 keeps rejecting needs a human. |
| `profiler_hotstore_quarantine_oldest_age_seconds{kind}` | gauge | Age of the oldest quarantined object. |
| `profiler_hotstore_evicted_segment_chunk_refs` | gauge | In-RAM chunk refs pointing at evicted segments (risk B-3). |
| `profiler_recovery_pod_restarts_found` | gauge | Pod-restart directories startup recovery found. |
| `profiler_recovery_pod_restarts_processed` | gauge | Pod-restarts recovery has recovered or quarantined so far; equals `found` once the scan is done, and parquet reconciliation follows. |
| `profiler_recovery_quarantined_pod_restarts_total` | counter | Pod-restarts recovery moved under `recovery-failed/`. |
| `profiler_recovery_orphan_parquet_removed_total` | counter | Parquet files with no catalog row that recovery deleted. |
| `profiler_recovery_lost_pending_parquet_total` | counter | Pending parquet missing on disk; recovery rewound the seal watermark so the calls re-seal. |
| `profiler_recovery_dropped_index_rows_total{reason}` | counter | Call-index rows recovery dropped: `torn_wal_tail`, `quarantine`. |
| `profiler_recovery_failed_pod_restarts` | gauge | Directories under `recovery-failed/` waiting for a human; read from the PV at scrape time, so it survives restarts. |
| `profiler_query_fanout_replica_request_seconds{result}` | histogram | Per-replica fan-out round-trip. |
| `profiler_query_cold_lists_total` | counter | S3 LIST requests from cold discovery. |
| `profiler_query_partial_responses_total` | counter | Responses with `partial: true`. |
| `profiler_query_guard_rejections_total{layer}` | counter | Wide-query rejections: `span`, `cost`. |
| `profiler_maintain_passes_total` | counter | Completed maintenance passes. |
| `profiler_maintain_compacted_groups_total` | counter | Fresh compactions written. |
| `profiler_maintain_compacted_input_files_total` | counter | Inputs consumed by compactions. |
| `profiler_maintain_compacted_rows_total` / `deduped_rows_total` | counter | Rows written / duplicate PKs dropped. |
| `profiler_maintain_deleted_input_files_total` | counter | Inputs deleted after the grace. |
| `profiler_maintain_skipped_groups_total{reason}` | counter | `small`, `unsettled`, `oversized`. |
| `profiler_maintain_ttl_deleted_objects_total{kind}` | counter | TTL expiries: `parquet`, `snapshot`. |
| `profiler_maintain_pass_errors_total` | counter | Failures a pass logged and skipped. |

## Alerts

`files/prometheus-rules.yaml` (shipped via the PrometheusRule) carries: `ProfilerStuckQuarantine`, `ProfilerQuarantineAgeHigh`, `ProfilerDiskBudgetNearFull`, `ProfilerHotWindowLagHigh`, `ProfilerIngestRefused`, `ProfilerUploadFailures`, `ProfilerUploadRejected`, `ProfilerLoopErrors`, `ProfilerUploadBacklogStale`, `ProfilerCompactionOversizedObject`. `make rules-test` runs `promtool test rules` over the same file (`tests/prometheus/rules_test.yaml`), including the forced stuck-quarantine scenario.

Two alerts divide counters over a fixed window, so they support a limited range of `collect` settings:

| Alert | Supported settings | Past the limit |
|---|---|---|
| `ProfilerLoopErrors` | `PROFILER_SEAL_CHECK_INTERVAL`, `PROFILER_UPLOAD_CHECK_INTERVAL`, and `PROFILER_JANITOR_CHECK_INTERVAL` up to `5m` | From about `8m` on, the alert can stay silent while every pass fails. From about `13m` on, a single failed pass fires it. |
| `ProfilerUploadFailures` | `PROFILER_UPLOAD_PUT_TIMEOUT` and `PROFILER_UPLOAD_CHECK_INTERVAL` up to `5m` | Near `10m`, the alert stays silent while every PUT fails. |

## Validation

```bash
make charts-build   # helm lint over every chart
make helm-lint      # helm template (monitoring enabled) | kubeconform -strict
make rules-test     # promtool test rules (docker)
make kind-smoke     # full in-cluster smoke on kind
```
