# Load generator: build, local run, and Kubernetes deployment

Status: design, approved direction (December 15, 2026). Scope: `tools/load-generator/`, its chart, its helmfile
stand, the dev `docker-compose.yaml`, and the CI image build.

The load generator works, but only from the laptop it was written on. The image defaults to arm64 and is never
published. The chart does not install on its own defaults. "Send some traffic for 30 minutes" needs 23 environment
variables plus a second process that scales the VUs. An SVT run depends on three or four `kubectl port-forward`
sessions staying up for up to 48 hours. This document fixes packaging and delivery. The traffic model (the virtual
dumper, `virtual-dumper.md`) and the run methodology (`tools/load-generator/doc/run-orchestration.md`) stay as they
are, except where section 5 changes how a run reaches the stand.

## 1. Use cases

| Use case | Who | Today | Target |
| --- | --- | --- | --- |
| Test data: fill a profiler with synthetic calls | developers, UI work, demos | not possible without the runner or hand-made REST calls | one command, local or in any cluster |
| Harness development: change a scenario or the `cdt` module | load-test maintainers | `make build`, then a full helmfile stand | compose stack or a local kind stand, one command each |
| SVT runs: ceiling, soak, and fault runs (T1–T7) | load-test maintainers | helmfile stand plus a laptop runner over port-forwards | a runner Job in the stand, artifacts in S3 |

All three use the same image and the same traffic code path.

## 2. Problems found

### 2.1 Build

- The root and `tools/` Makefiles call `docker-build`, `clean`, and `archive` on `load-generator`, but its
  Makefile has only `image`, `build`, and `test`. `make tools-docker` and `make docker-build-all` fail;
  `make clean-all` hides the failure behind `|| true`.
- `PLATFORM ?= linux/arm64` targets OrbStack. On kind or an amd64 cluster the image does not start unless the user
  knows to override it.
- The image is missing from `.qubership/docker-build-config.cfg`, so CI never publishes it. Every cluster stand needs a
  hand-built, hand-pushed image (`cluster-checklist.md`, prerequisite 1).
- The stand expects `profiler-backend:dev`, while `make -C apps/profiler-backend docker-build` tags `latest`; the
  README asks for a manual retag.

### 2.2 Local run

- The dev `docker-compose.yaml` has no load-generator service. `feeder` and `ui-seed` exist but are reachable only
  through `go run`.
- `scenario.js` has no workload defaults and uses the `externally-controlled` executor at 0 VUs. A container started
  with every knob set still sends nothing until a client PATCHes `/v1/status`.
- The 23-knob workload map is copied into `environments/local.yaml`, `environments/cluster.yaml`, and every
  `specs/*.yaml`. The copies must match string for string, or the runner refuses the run.

### 2.3 Kubernetes

- `charts/cdt-load-generator` fails on its defaults: `ingress.enabled: true` requires a host, and
  `prometheusRW: true` requires a URL. With both off it still renders an Ingress with an empty host (`ingress.yaml`
  checks `grafanaDashboard.enabled`), a GrafanaDashboard with empty JSON (the file it reads is not in the chart), an
  `admin`/`admin` Secret, and an unconditional ServiceMonitor that fails without the Prometheus CRDs.
- The chart has no resources, nodeSelector, tolerations, or securityContext, and `COLLECTOR_HOST` defaults to the
  `profiler-load` namespace. It is not covered by `make helm-lint`.
- The runner and the checker run on a laptop. The stand lock (`runs/.stand-lock`), the fault registry
  (`runs/.active-faults/`), and the artifacts live on that laptop's disk. A dropped port-forward or a sleeping laptop
  ends a soak, and the runbook asks the operator to stop the checker by hand when the runner exits.
- Every spec carries `CHANGE-ME` placeholders (test ID, image digests) that the operator fills in by hand, and the
  test ID is also repeated inside the detector queries.
- The helmfile is all or nothing: the monitoring operator, MinIO, the backend, and chaos tooling. There is no light way
  to point load at a profiler that already runs.

## 3. Decisions

1. **One image, published by CI.** `ghcr.io/netcracker/qubership-profiler-load-generator`, `linux/amd64` and
   `linux/arm64`, built by the existing dev and release workflows. It carries the k6 binary with the scenarios and
   the `runner`, `checker`, and `feeder` binaries.
2. **Named workload profiles replace copied knob maps.** A profile is an explicit, versioned file, not a silent
   default: an unknown profile or a knob missing from it fails at init, and the `workload_info` fingerprint still
   exports the resolved values, so the runner's verification is unchanged.
3. **A constant mode for test data.** `scenario.js` gains `MODE=constant` next to today's controlled mode. Both go
   through the same `k6/x/cdt` module, metrics, and fingerprint.
4. **The runner moves in-cluster.** An SVT run is a Kubernetes Job. The stand lock becomes a Lease, the fault registry
   a ConfigMap, and artifacts go to S3. The laptop mode stays for harness development and uses the same Lease and
   ConfigMap through kubeconfig.
5. **The chart stays under `tools/load-generator/`.** `deploy/charts/` holds the product charts; a test tool does
   not belong next to them.
6. **The chart grows in place.** It keeps its name and resource names, so existing releases upgrade (section 7).

## 4. Build

### 4.1 Image

```text
/xk6/k6                       k6 + k6/x/cdt + go-prometheus-exporter (unchanged)
/xk6/scripts/                 scenario.js, query-scenario.js, start.sh
/xk6/profiles/                workload profiles (section 6)
/usr/local/bin/runner         run orchestrator (section 8)
/usr/local/bin/checker        invariant checker
/usr/local/bin/feeder         k6-free debugging driver
```

The entrypoint stays `start.sh` (k6). The runner Job overrides `command` with `runner`. One builder stage builds all
four binaries, so they share the module and build caches.

### 4.2 Makefile targets (`tools/load-generator/Makefile`)

| Target | Does |
| --- | --- |
| `build` | `go build` of `k6runner`, `runner`, `checker`, `feeder` into `bin/` |
| `test` | unchanged |
| `image` | `docker buildx build --load` for the Docker host's platform (`docker version -f '{{.Server.Os}}/{{.Server.Arch}}'`); `PLATFORM` still overrides |
| `push` | multi-arch `buildx --push` to `IMAGE` |
| `docker-build` | alias of `image`, for the root and `tools/` loops |
| `clean` | removes `bin/` |
| `archive` | no-op with a message; the image is the deliverable |
| `stand-up`, `stand-down`, `gen-data`, `svt-run`, `fetch-run` | section 8 |

`IMAGE` defaults to `qubership-profiler-load-generator:dev` for local builds. Stand targets build
`profiler-backend:dev` directly, so the manual retag goes away.

### 4.3 CI

- Add the component to `.qubership/docker-build-config.cfg` (`file: tools/load-generator/Dockerfile`,
  `context: .`). The dev workflow already triggers on `tools/**`, so every PR that touches the harness builds the
  image, and `main` publishes it.
- Add the chart to `make helm-lint`: `helm lint`, plus `helm template` in both modes, validated by kubeconform.

## 5. Scenario modes

`MODE` selects the executor in `scenario.js`:

| `MODE` | Executor | Starts | Ends | For |
| --- | --- | --- | --- | --- |
| `controlled` (default) | `externally-controlled`, `vus: 0`, `maxVUs: MAX_VUS` | when the runner scales | at `DURATION` or when the runner stops it | SVT runs |
| `constant` | `constant-vus`, `vus: VUS` | at once | after `DURATION`, the process exits 0 | test data |

`VUS` and `MODE` are plumbing (they size and shape the run, not the per-pod traffic) and are not part of the
fingerprint. Total pods are `VUS × PODS_PER_VU`. `query-scenario.js` already starts its own VUs and needs no mode.

## 6. Workload profiles

### 6.1 Format and resolution

Profiles are `KEY=VALUE` files in `tools/load-generator/profiles/`, one per workload shape:

```text
profiles/
  baseline.env          today's k6.workload map from environments/local.yaml
  t3-idle.env           THREADS_PER_POD=0, PODS_PER_VU=100 (T3 connection runs)
  small-calls.env       T2 calls/s axis: SQL_SHARE=0, XML_SHARE=0, STACK_DEPTH=3
  query-ui.env          query-scenario.js UI companion (cluster-checklist.md §4)
  query-cold.env        query-scenario.js cold probe
  embed.go              exposes the directory as an embed.FS for the runner
```

Resolution, in `start.sh` before `exec k6`:

1. `WORKLOAD_PROFILE` must name an existing file; otherwise exit nonzero with the list of profiles.
2. Each `KEY=VALUE` of the profile is exported only if `KEY` is not already set. A knob set in the environment
   overrides the profile.
3. `scenario.js` keeps its `knob()` check. A profile that lacks a knob still fails at init, so a new knob added to
   the scenario but not to every profile is caught on the first start.

The fingerprint (`k6_workload_info{knob, value}`) exports the resolved values. The runner's both-directions equality
check needs no change.

### 6.2 Specs and stand values

A spec names a profile and lists only the deviations:

```yaml
workload:
  profile: baseline
  overrides:
    CALLS_PER_SEC: "3"
```

The runner resolves the profile from its embedded copy, applies the overrides, and compares the result against the
fingerprint as today. The full `workload:` map form stays valid, so existing specs and archived runs keep working.

The stand names a profile too: `k6.workloadProfile` and `k6query.workloadProfile` in the environment files become
`WORKLOAD_PROFILE`, and `k6.workload` lists only the knobs that differ, as the soak overlay does with
`CALLS_PER_SEC`. Profile plus overrides must still resolve to the spec's map.

PR 3 removes that last copy: `make svt-run` passes the spec to helmfile (`--state-values-set spec=<path>`), and
`values/k6.yaml.gotmpl` reads it with `readFile | fromYaml` to set `WORKLOAD_PROFILE` and the override variables.
The spec becomes the single source of truth for the workload; a stand applied without a spec runs `baseline`.

## 7. Chart: `tools/load-generator/charts/cdt-load-generator`

The chart grows in place instead of being replaced. Its name and its resource names (from `global.name`) stay, so a
release installed from an earlier version upgrades instead of being reinstalled, and every new value is additive. The
review of PR 1 made the case: releases of chart 0.1.0 exist, and settings that changed meaning had to keep working
for them (`global.prometheusRW` and `serviceMonitor.enabled` are three-state for that reason).

One default changes on upgrade: an empty `COLLECTOR_HOST` now resolves to the collector in the release's own
namespace, where 0.1.0 used `profiler-backend-collector-agent.profiler-load.svc`. Releases in `profiler-load` (the
stand) keep their destination. Before upgrading a release in any other namespace that relied on the old default, set
`deployment.env.COLLECTOR_HOST=profiler-backend-collector-agent.profiler-load.svc`: if that namespace has a collector
of its own, it would accept the traffic and nothing would fail.

```yaml
mode: controlled               # controlled: Deployment + Service (REST :6565) | constant: Job
constant:
  vus: 5                       # becomes VUS
  ttlSecondsAfterFinished: null
image:                         # the image CI publishes
  repository: ghcr.io/netcracker/qubership-profiler-load-generator
  tag: main
  pullPolicy: null             # unset: Kubernetes picks it from the tag
workload:
  profile: ""                  # becomes WORKLOAD_PROFILE; deployment.env entries override single knobs
deployment:
  image: ""                    # a full reference; replaces image.* (the 0.1.0 form)
  env:
    COLLECTOR_HOST: ""         # empty: profiler-backend-collector-agent.<release namespace>.svc
global:
  prometheusRW: null           # unset: on when an endpoint is set
serviceMonitor:
  enabled: null                # unset: on when the cluster serves monitoring.coreos.com/v1
resources: {}
nodeSelector: {}
tolerations: []
affinity: {}
podSecurityContext: {runAsNonRoot: true, runAsUser: 10001, seccompProfile: {type: RuntimeDefault}}
securityContext: {allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: {drop: [ALL]}}
```

- Constant mode renders a Job with `backoffLimit: 0` and `restartPolicy: Never`. A crashed generator fails the
  Job instead of quietly starting a second, overlapping test. A Job cannot change in place, so `make gen-data`
  uninstalls the release before it installs it again, and refuses when a release of another chart has that name.
- Controlled mode renders a Deployment with one replica. Both modes share one pod template and the Service.
- With a profile, the chart sets no workload knob of its own: a default `PODS_PER_VU` would override the profile's.
  Without one, it sets `PODS_PER_VU=1`, the 0.1.0 default that profile-free releases rely on.
- The Ingress is off by default, and the embedded dashboard is gone. Dashboards keep coming from the
  `monitoring-crs` release.
- helm-unittest suites in the chart's `tests/` pin each mode and setting; CI runs them with the chart validation.

## 8. In-cluster SVT runs

### 8.1 Run flow

`make svt-run SPEC=specs/t2-bytes.yaml ENV=local` does the following:

1. Generates the test ID as `<spec file name>-<UTC timestamp>` in lowercase, so it is a valid Kubernetes name,
   unless `TESTID` is given. The runner's `-testid` replaces the spec's `run.testid`.
2. Applies the stand: `helmfile -e $ENV apply --state-values-set spec=$SPEC,testid=<testid>`. The k6 release gets
   the spec's workload and the test ID.
3. Installs the release `load-run-<testid>` of `charts/load-run`: the spec in a ConfigMap, the runner Job, and its
   ServiceAccount, Role, and RoleBinding. It then follows the Job's log.
4. The runner prints the verdict and the S3 location of the artifacts.

### 8.2 Runner Job

- `command: [runner, -spec, /etc/load-run/spec/spec.yaml, -testid, <testid>, -helm-values, /etc/load-run/spec/values-snapshot.yaml]`.
  The ConfigMap mounts at `/etc/load-run/spec`.
- Endpoints come from in-cluster service DNS: the k6 Service, `vmsingle-k8s.<monitoring>`, and the collector's
  internal port through the headless Service. They replace the spec's `endpoints:` block, which names a laptop's
  port-forwards; the block stays for laptop runs.
- `make svt-run` passes the backend release's values (`helm get values --all`, with plaintext S3 credentials stripped
  by `runner sanitize-values`) to the Job, which archives them as `values-snapshot.yaml` in place of the spec's
  `helmValues` file.
- The runner substitutes `$TESTID` in detector, context, and guard queries, so specs stop repeating the test ID.
- `images:` becomes optional. The runner records the image digests from the running pods' `containerStatuses`
  `imageID` and refuses the run if the spec pins a digest that differs.
- The checker, when the spec has a `checker:` block (an argument list), runs as a child process of the runner. The
  runner sends it SIGINT as soon as the hold ends, collects its verdict into `result.json`, and a checker violation
  fails the run. This replaces the manual "stop the checker when the runner exits" step and removes the post-run
  false positives that step guards against. The checker inherits the `PROFILER_RETENTION_*` values of the stand's
  pods, so marker TTLs follow the stand's retention. The runner's artifact store reads `ARTIFACTS_S3_*`, so the
  checker's `S3_*` stay free for the backend's bucket; the chart's `checkerS3` sets them for `-s3` (on by default),
  and `checkerEnv` adds overrides or extra variables.
- RBAC (namespaced Role): pods `get`/`list`/`watch`/`delete`; `deployments/scale` and
  `statefulsets/scale` `get`/`update`/`patch`; Leases `get`/`create`/`update`/`delete`; ConfigMaps
  `get`/`create`/`update`. Nothing cluster-scoped.
- The runner bounds itself by the spec (preflight, each level and profiling hold at its maximum, plus 15 minutes)
  and cancels the run past it, which still scales the fleet to 0, reverts faults, and releases the Lease. The Job's
  `activeDeadlineSeconds` stays a backstop for a runner that hangs outside that bound; `make svt-run` sets it and the
  k6 fleet's `DURATION` from `SVT_HOURS`.

### 8.3 State

| State | Today | In-cluster |
| --- | --- | --- |
| Stand lock | `runs/.stand-lock` file, TTL 90 s | Lease `load-stand`, `holderIdentity = <testid>/<attempt>`, same TTL and renew cadence |
| Active faults | `runs/.active-faults/<testid>.json` | ConfigMap `load-active-faults`, one key per test ID |
| Artifacts | `runs/<started>-<name>/` on the laptop | written to an `emptyDir`, synced to `s3://load-runs/<testid>/<started>-<name>/` after every step and at exit |

The Lease and the ConfigMap are the only backend: laptop mode reaches them through kubeconfig, so there is one
implementation and one recovery path. Recovery runs only under the Lease: preflight reverts every entry, an earlier
attempt of the same test ID included, and `runner -revert-faults` takes the Lease and refuses while a run holds it.
A runner that cannot renew the Lease for 60 s stops the run before another runner can take the stand.

Artifacts use the stand's S3 endpoint and the existing `libs/s3` client. The sync after every step is best effort and
retried by the next one, so a lost pod loses the steps since the last successful sync; a failed final sync fails the
runner. `make fetch-run TESTID=<id>` (`runner fetch`, port-forward to the S3 endpoint)
copies a run back into `tools/load-generator/runs/`, where the report links expect it.

## 9. Entry points

```bash
# Test data, local: the dev stack plus a constant-mode generator against collector:1715
docker compose --profile load up --build

# Test data, any cluster with a running profiler
make -C tools/load-generator gen-data NAMESPACE=profiler VUS=50 DURATION=30m

# Local kind/OrbStack stand: build both images for the host, kind load when the context is kind, helmfile apply
make -C tools/load-generator stand-up ENV=local

# SVT run on the current kube context
make -C tools/load-generator svt-run SPEC=specs/t2-bytes.yaml ENV=local
make -C tools/load-generator fetch-run TESTID=t2-bytes-20261215t120000z
```

The compose service sits behind `profiles: [load]`, so `docker compose up` and `make smoke` are unaffected. It runs
`MODE=constant`, `WORKLOAD_PROFILE=baseline`, `VUS=5`, and `DURATION=30m`, without remote write.

## 10. Delivery plan

Three PRs, each usable on its own.

1. **Fixes.** Makefile targets (`docker-build`, `clean`, `archive`, host-platform `image`), the chart's broken
   defaults (Ingress, dashboard, Secret, ServiceMonitor), the image in `docker-build-config.cfg`, the chart in
   `make helm-lint`.
2. **Test data.** `MODE=constant`, workload profiles in `start.sh`, the runner, the specs, and the stand, the chart's
   Job mode and scheduling settings, the compose service, `make gen-data`, the `feeder`/`runner`/`checker` binaries
   in the image, and the image rename to `qubership-profiler-load-generator`.
3. **In-cluster SVT.** Spec-driven helmfile values, the runner Job and RBAC, the Lease and ConfigMap state, S3
   artifacts with `fetch-run`, the supervised checker, `$TESTID` substitution, recorded image digests, and updated
   runbooks (`ceiling-runs.md`, `soak-runs.md`, `fault-runs.md`, `cluster-checklist.md`).

PR 3 changes how a run reaches the stand, so `run-orchestration.md` is updated in the same PR: the *Stand lock* and
*Durable revert* sections (Lease, ConfigMap), *Artifacts* (S3 location), and *Runner CLI*.

## 11. Out of scope

- Changes to the traffic model, the detectors, or the verdict rules.
- A long-lived controller or CRD for runs. A Job per run covers the need; revisit only if runs must be queued.
- Publishing the chart to a Helm repository. It installs from the repository checkout.
- Replacing MinIO in the stand with SeaweedFS to match the dev compose stack.
