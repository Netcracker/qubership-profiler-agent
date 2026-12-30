# Load-testing stand

Helmfile composition of the static stand from
[the load-testing plan](../../../docs/design/load-testing-plan.md) §5.3: monitoring CRDs +
[qubership-monitoring-operator](https://github.com/Netcracker/qubership-monitoring-operator), MinIO as the S3 target,
the profiler backend under test, the stand's Grafana dashboards (`monitoring-crs`), and the k6 runner. Run
orchestration (scenario parameters, ramp steps, fault injection, artifact collection) is a separate script layer and
does not live here.

## Prerequisites

- `helm` and `helmfile` (v1+); the monitoring-operator charts come straight from their git tag through helmfile's
  built-in `git::` chart support, no helm plugin needed.
- A kubectl context pointing at the target cluster (OrbStack or kind locally).
- Images loadable by the cluster:

```bash
# The backend under test (the Makefile tags it latest; the chart pulls dev):
make -C apps/profiler-backend docker-build
docker tag profiler-backend:latest profiler-backend:dev
# The k6 runner — fully synthetic traffic (virtual dumper), built with buildx
# for the Docker host's platform (override with PLATFORM=...):
make -C tools/load-generator image
# kind only — OrbStack shares the host docker images:
kind load docker-image profiler-backend:dev qubership-profiler-load-generator:dev
```

## Usage

```bash
cd tools/load-generator/deploy
helmfile -e local apply      # local stand (also the default environment)
helmfile -e cluster apply    # large cluster; set storage classes and image refs first
```

The `k6` release comes up idle: the externally-controlled scenario starts at 0 VUs, and the run orchestrator
(`../runner`, contract in `../doc/run-orchestration.md`) scales it through the k6 REST API on port 6565 of the
`cdt-loader-service`. To bring the stand up without the runner pod at all, set `k6.installed: false` in the
environment file (or `--state-values-set k6.installed=false`).

From `tools/load-generator/`, `make stand-up ENV=local` checks that no run holds the stand Lease (`runner stand-free`),
builds the generator image and, for the `local*` environments, the backend image `profiler-backend:dev` for the host,
loads both into kind when the current context is a kind cluster, and runs the same `helmfile apply`. The `cluster`
environment pulls the backend from its registry.

A System Verification Testing (SVT) run in the cluster passes the spec to the stand and starts the runner as a Job:

```bash
cd tools/load-generator
make svt-run SPEC=specs/t2-bytes.yaml ENV=local RUN_IMAGE=qubership-profiler-load-generator:dev
make fetch-run TESTID=<the test ID svt-run printed>   # artifacts into runs/
helm uninstall load-run-<the test ID> -n profiler-load  # finished run's Job, RBAC, and spec, once fetched
```

To abort a run that is still executing, delete the Job first and wait for its pod to finish reverting faults and
releasing the Lease before uninstalling the release:

```bash
kubectl -n profiler-load delete job load-run-<the test ID> --cascade=foreground --wait
helm uninstall load-run-<the test ID> -n profiler-load
```

Running `helm uninstall` alone on an active run deletes the runner's Role before the pod finishes cleanup, which can
block scale reverts, registry updates, and Lease deletion.

`svt-run` applies the stand with `--state-values-set spec=<path>` and `--state-values-set-string testid=<id>`: the k6
release takes its profile, overrides, and `TESTID` from the spec, so the environment file's `k6.workloadProfile` and
`k6.workload` apply only to a stand applied without a spec. The Job (`../charts/load-run`) holds the stand Lease
`load-stand`, writes the fault registry to the ConfigMap `load-active-faults`, and copies its artifacts to the
`load-runs` bucket of the stand's MinIO. Without `RUN_IMAGE` it pulls the image CI publishes. `make svt-run` refuses
while another run holds the Lease, and `STAND_SET`, `RUN_VALUES`/`RUN_SET`, and `SVT_HOURS` carry stand overrides,
`load-run` chart values, and the time bound of the run (`../doc/run-orchestration.md`, "Runner CLI"). The Job and its
pod, with the runner's log, are deleted 7 days after the run ends, even while the release stays. Save the log first:
`kubectl -n profiler-load logs job/load-run-<test ID>`.

Reaching the UIs from the local stand:

```bash
kubectl -n monitoring port-forward svc/grafana-service 3000:3000     # Grafana
kubectl -n profiler-load port-forward svc/profiler-backend-query 8080:8080  # backend UI + /api/v1
kubectl -n profiler-load port-forward svc/minio-console 9001:9001    # MinIO console
```

Grafana admin credentials live in the `grafana-admin-credentials` secret of the monitoring namespace.

## pprof

`PROFILER_PPROF_ENABLED=true` is set on all three backend workloads. Take a profile through a port-forward of the
internal port:

```bash
kubectl -n profiler-load port-forward profiler-backend-collector-0 8081:8081
go tool pprof http://localhost:8081/debug/pprof/profile?seconds=30
```

## Layout

```text
helmfile.yaml            releases + needs ordering (CRDs -> operator -> CRs)
environments/            local vs cluster value layers (sizes, replicas, classes)
values/*.yaml.gotmpl     per-release values, parameterized by the environment
charts/monitoring-crs/   wraps ../dashboards/*.json into GrafanaDashboard CRs
```
