# CDT load generator

Load-testing harness for the Go profiler backend (`load-testing-plan.md`). Traffic comes from the virtual dumper
(`libs/emulator/vdumper`), a behavioral copy of the Java agent's remote-dump pipeline — fully synthetic, no
captured dumps or other binary fixtures.

## Layout

- `k6runner/` — custom k6 binary (plain `go build`, no xk6 CLI): k6 plus the `k6/x/cdt` module and the
  `go-prometheus-exporter` module.
- `pkg/cdt/` — the `k6/x/cdt` module: one VU drives a fleet of virtual dumpers and maps their stats to k6 metrics.
- `go-metrics/` — the `go-prometheus-exporter` module: serves the runner's own Go runtime metrics on `:5656`.
- `scripts/` — the k6 scenarios: `scenario.js` (write fleet, externally-controlled executor; the run orchestrator
  scales VUs over the k6 REST API) and `query-scenario.js` (T6 read load on `k6/http`); `SCENARIO` picks one.
- `profiles/` — named workload profiles: `KEY=VALUE` files that set every knob of one scenario. `start.sh` applies
  `WORKLOAD_PROFILE`, and run specs resolve against the same files.
- `runner/` — the run orchestrator: ramp steps, plateau/saturation detection, pprof capture, artifact collection.
  Contract: `doc/run-orchestration.md`.
- `feeder/` — standalone CLI that drives virtual dumpers without k6; handy for local debugging.
- `calibrate/` — the decoding TCP tap used for the phase-2 calibration (`doc/calibration.md`).
- `checker/` — the soak invariant checker, §8.1–§8.8 with latched violations. Contract: `doc/checker.md`.
- `deploy/` — helmfile for the stand (backend, MinIO, monitoring, k6 runner, T6 `k6-query`); see `deploy/README.md`.
- `dashboards/` — Grafana dashboards as code, shipped as `GrafanaDashboard` CRs by the `monitoring-crs` release.
- `doc/` — runbooks: `calibration.md`, `run-orchestration.md`, `ceiling-runs.md`, `soak-runs.md`, `checker.md`.

## Build

The deliverable is the Docker image. Run the build commands from `tools/load-generator/`; Make uses the repository root
as the Docker build context so the k6 module can import `libs/`:

```bash
make image                          # docker buildx for the Docker host's platform
make image PLATFORM=linux/amd64    # match another stand
make push IMAGE=<registry>/<name>:<tag>   # multi-arch (linux/amd64, linux/arm64) straight to a registry
```

CI publishes the image for `linux/amd64` and `linux/arm64` as `ghcr.io/netcracker/qubership-profiler-load-generator`.

`make build` produces local `bin/k6`, `bin/runner`, `bin/checker`, and `bin/feeder` for development; it is not a
substitute for verifying the image.

## Run

### Test data

`MODE=constant` starts `VUS` fleets at once and exits after `DURATION`; no run orchestrator is involved. Next to the
dev stack in `docker-compose.yaml`, from the repository root:

```bash
docker compose --profile load up --build -d       # 5 fleets of the baseline profile for 30 minutes
LOAD_VUS=20 LOAD_DURATION=10m docker compose --profile load up -d load-generator
```

Against a profiler running in Kubernetes, from `tools/load-generator/`:

```bash
make gen-data NAMESPACE=profiler VUS=50 DURATION=30m      # a Job of charts/cdt-load-generator; follows its log
make gen-data NAMESPACE=profiler PROFILE=t3-idle VUS=10   # idle connections instead of traffic
make gen-data NAMESPACE=profiler PODS_PER_VU=10           # a profile knob set on the command line wins
```

`gen-data` pulls the image CI publishes, `ghcr.io/netcracker/qubership-profiler-load-generator:main`:

- `GEN_REGISTRY=<mirror>/netcracker` pulls the same image through a registry mirror.
- `GEN_TAG=<tag>` picks another build. CI publishes every branch push as `<branch>-<timestamp>-<run>`, with `/` in the
  branch name replaced by `-`, so a branch can be tried before it reaches `main`.
- `GEN_IMAGE=qubership-profiler-load-generator:dev` replaces the whole reference, for a local build the cluster can
  reach.

`COLLECTOR_HOST` overrides the default `profiler-backend-collector-agent.<NAMESPACE>.svc`.

### Load-testing runs

```bash
make stand-up ENV=local                                   # build, kind load, helmfile apply
make svt-run SPEC=specs/t2-bytes.yaml ENV=local RUN_IMAGE=qubership-profiler-load-generator:dev
make fetch-run TESTID=<the test ID svt-run printed>
```

`svt-run` runs the runner as a Job of `charts/load-run` in the stand namespace. See `doc/ceiling-runs.md` for the
T2/T3 ceiling runbooks, `doc/run-orchestration.md` for the runner, and `deploy/README.md` for the stand.
