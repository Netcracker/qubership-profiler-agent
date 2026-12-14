#!/usr/bin/env bash
# In-cluster smoke for deploy/charts/profiler-backend: build the image, load it into
# kind, install the chart with deploy/kind/values-kind.yaml, assert the S3
# credentials are file-mounted (never env), then run the shared Stage 1 smoke
# (libs/tests/smoke) against port-forwarded services. The cold phase scales
# the collector StatefulSet to zero via the SMOKE_COLLECTOR_*_CMD hooks.
#
# Defaults target kind (CI); for OrbStack's k8s run:
#   KIND_CONTEXT=orbstack KIND_SKIP_LOAD=1 deploy/kind/kind-smoke.sh
# (images come from the shared Docker daemon, so there is nothing to load).
set -euo pipefail
cd "$(dirname "$0")/../.."

CLUSTER="${KIND_CLUSTER:-profiler-smoke}"
CONTEXT="${KIND_CONTEXT:-kind-${CLUSTER}}"
RELEASE=profiler-backend
IMAGE=profiler-backend:dev
KUBECTL=(kubectl --context "${CONTEXT}")

echo "==> Building ${IMAGE}..."
docker build -f apps/profiler-backend/Dockerfile -t "${IMAGE}" .

if [[ "${CONTEXT}" == kind-* ]]; then
  if ! kind get clusters | grep -qx "${CLUSTER}"; then
    echo "==> Creating kind cluster ${CLUSTER}..."
    kind create cluster --name "${CLUSTER}" --wait 120s
  fi
  if [[ -z "${KIND_SKIP_LOAD:-}" ]]; then
    echo "==> Loading ${IMAGE} into kind..."
    kind load docker-image "${IMAGE}" --name "${CLUSTER}"
  fi
fi

# `update`, not `build`: `build` fails on a repository URL that was never
# registered with `helm repo add`. Chart.yaml pins an exact version, so
# `update` resolves the same archive and leaves Chart.lock untouched.
echo "==> Fetching the chart dependencies..."
helm dependency update deploy/charts/profiler-backend

echo "==> Installing the chart (fresh: old release and PVCs removed)..."
helm uninstall "${RELEASE}" --kube-context "${CONTEXT}" --wait 2>/dev/null || true
"${KUBECTL[@]}" delete pvc -l "app.kubernetes.io/instance=${RELEASE}" --ignore-not-found
helm install "${RELEASE}" deploy/charts/profiler-backend -f deploy/kind/values-kind.yaml \
  --kube-context "${CONTEXT}" --wait --timeout 5m

# The gateway chart, running the test Collector with both extensions
# (apps/gateway/test), sits between the smoke's agent and the collector: the
# agent port-forward goes to the gateway, which relays to the collector in
# passthrough.
GATEWAY_IMAGE=gateway-smoke/otelcol:dev
echo "==> Building ${GATEWAY_IMAGE}..."
make -C apps/gateway otelcol-gateway-image OTELCOL_IMAGE="${GATEWAY_IMAGE}"
if [[ "${CONTEXT}" == kind-* && -z "${KIND_SKIP_LOAD:-}" ]]; then
  kind load docker-image "${GATEWAY_IMAGE}" --name "${CLUSTER}"
fi
echo "==> Installing the gateway chart..."
# A release name of its own keeps the smoke away from a real `gateway` release
# in the same namespace. The name contains the chart name, so the chart's
# fullname, and with it the Service name, equals the release name.
GATEWAY_RELEASE=profiler-smoke-gateway
helm uninstall "${GATEWAY_RELEASE}" --kube-context "${CONTEXT}" --wait 2>/dev/null || true
# Traces and dumps have no upstream in this cluster, so they discard.
helm install "${GATEWAY_RELEASE}" deploy/charts/gateway --kube-context "${CONTEXT}" --wait --timeout 3m \
  --set image.repository="${GATEWAY_IMAGE%:*}" --set image.tag="${GATEWAY_IMAGE##*:}" \
  --set image.pullPolicy=Never \
  --set traces.otlp.mode=discard --set traces.jaeger.mode=discard --set traces.zipkin.mode=discard \
  --set dumps.enabled=true --set dumps.mode=discard --set dumps.upstream= \
  --set tcp.enabled=true --set tcp.upstream="${RELEASE}-collector-agent:1715"

echo "==> Asserting the S3 credentials are file-mounted, not env..."
# One kubectl call into a variable: with set -e a kubectl failure aborts here
# instead of feeding an empty stream into the greps.
env_names="$("${KUBECTL[@]}" get pods -l "app.kubernetes.io/instance=${RELEASE}" \
  -o jsonpath='{range .items[*].spec.containers[*].env[*]}{.name}{"\n"}{end}')"
if grep -Ex 'S3_(ACCESS|SECRET)_KEY' <<<"${env_names}"; then
  echo "FAIL: S3 credentials are injected as env; the Secret must mount as a volume (04 §6)" >&2
  exit 1
fi
if ! grep -qx 'S3_ACCESS_KEY_FILE' <<<"${env_names}"; then
  echo "FAIL: S3_ACCESS_KEY_FILE env is missing" >&2
  exit 1
fi

echo "==> Starting resilient port-forwards..."
# A previous run's kubectl children outlive their wrapper loops and would keep
# the localhost ports tunnelled into ANOTHER cluster — kill them first, and
# kill children (not just the loops) on exit for the same reason. The match
# includes the --context flag, so forwards into other contexts survive.
CONTEXT_RE="$(sed 's/[][\.*^$+?(){}|]/\\&/g' <<<"${CONTEXT}")"
pkill -f "kubectl --context ${CONTEXT_RE} port-forward (svc|deploy)/${RELEASE}-" 2>/dev/null || true
pkill -f "kubectl --context ${CONTEXT_RE} port-forward svc/${GATEWAY_RELEASE} 171[56]:1715$" 2>/dev/null || true
sleep 1
# A port that is still taken, for example by a forward into another context,
# would make the forward below fail to bind while the smoke talks to that
# other listener, so stop here instead.
for port in 1715 1716 8081 8080 8082 9000; do
  if (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null; then
    echo "FAIL: local port ${port} is already in use; stop the process that listens on it" >&2
    exit 1
  fi
done
PF_PIDS=()
forward() { # resource local:remote — restarts when the target pod goes away
  while true; do
    # stderr stays in the log: it says why a tunnel went down.
    "${KUBECTL[@]}" port-forward "$1" "$2" >/dev/null || true
    sleep 1
  done
}
# One tunnel per agent session. The gateway resets the agent leg when the
# collector ends a session, and kubectl answers a reset from the pod by closing
# the whole tunnel, with every other connection in it.
forward "svc/${GATEWAY_RELEASE}" 1715:1715 & PF_PIDS+=($!)
forward "svc/${GATEWAY_RELEASE}" 1716:1715 & PF_PIDS+=($!)
forward "svc/${RELEASE}-collector-headless" 8081:8081 & PF_PIDS+=($!)
forward "svc/${RELEASE}-query" 8080:8080 & PF_PIDS+=($!)
# No Service exposes the query metrics port (04 §12), so forward the Deployment.
# Local 8082 avoids the collector's 8081 above.
forward "deploy/${RELEASE}-query" 8082:8081 & PF_PIDS+=($!)
# The smoke reads S3 on localhost:9000; the SeaweedFS gateway listens on 8333.
forward "svc/${RELEASE}-seaweedfs-all-in-one" 9000:8333 & PF_PIDS+=($!)
cleanup() {
  # Kill each loop's kubectl child while the loop is still its parent.
  for pid in "${PF_PIDS[@]}"; do
    pkill -P "${pid}" 2>/dev/null || true
    kill "${pid}" 2>/dev/null || true
  done
}
trap cleanup EXIT

echo "==> Running the Stage 1 smoke against the cluster..."
SMOKE_COLLECTOR_STOP_CMD="kubectl --context ${CONTEXT} scale statefulset/${RELEASE}-collector --replicas=0 \
  && kubectl --context ${CONTEXT} wait --for=delete pod/${RELEASE}-collector-0 --timeout=180s" \
SMOKE_COLLECTOR_START_CMD="kubectl --context ${CONTEXT} scale statefulset/${RELEASE}-collector --replicas=1" \
SMOKE_COLD_AGENT_ADDR=localhost:1716 \
SMOKE_S3_ACCESS_KEY=profiler \
SMOKE_S3_SECRET_KEY=profiler-secret \
go test -tags smoke -count=1 -timeout 25m -v ./libs/tests/smoke/...

echo "==> kind smoke passed"
