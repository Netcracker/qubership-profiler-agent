package cmd

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Netcracker/qubership-profiler-backend/apps/profiler-backend/pkg/health"
	"github.com/Netcracker/qubership-profiler-backend/apps/profiler-backend/pkg/metrics"
	"github.com/Netcracker/qubership-profiler-backend/libs/collector"
	"github.com/Netcracker/qubership-profiler-backend/libs/collector/hotstore"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// gaugeValue returns the value of the unlabelled gauge name in reg.
func gaugeValue(t *testing.T, reg *prometheus.Registry, name string) float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range families {
		if mf.GetName() == name {
			return mf.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatalf("series %s is not registered", name)
	return 0
}

// dataDirWithPodRestarts returns a data directory that a previous process left
// with n pod-restarts.
func dataDirWithPodRestarts(t *testing.T, n int) string {
	t.Helper()
	dataDir := t.TempDir()
	store, err := hotstore.Open(hotstore.Config{DataDir: dataDir})
	require.NoError(t, err)
	for i := range n {
		_, err = store.OpenPodRestart(hotstore.PodRestartKey{Namespace: "ns", Service: "svc", PodName: fmt.Sprintf("pod-%d", i), RestartTimeMs: 1_000})
		require.NoError(t, err)
	}
	require.NoError(t, store.Close())
	return dataDir
}

func readyBody(gate *health.Gate) string {
	rec := httptest.NewRecorder()
	gate.ServeHTTP(rec, httptest.NewRequest("GET", "/internal/v1/health/ready", nil))
	return rec.Body.String()
}

// TestRecoverCollectorPublishesRecovery uses an interval that no recovery
// reaches, so the readiness details are the ones set before the first refresh.
func TestRecoverCollectorPublishesRecovery(t *testing.T) {
	reg := metrics.NewRegistry()
	gate := health.NewGate("/internal/v1")
	svc, err := recoverCollector(context.Background(), reg, gate, time.Hour,
		collector.Options{Store: hotstore.Config{DataDir: dataDirWithPodRestarts(t, 1)}})
	require.NoError(t, err)
	defer func() { _ = svc.Store().Close() }()

	assert.Equal(t, 1.0, gaugeValue(t, reg, "profiler_recovery_pod_restarts_found"), "pod_restarts_found")
	assert.Equal(t, 1.0, gaugeValue(t, reg, "profiler_recovery_pod_restarts_processed"), "pod_restarts_processed")
	assert.JSONEq(t, `{"state":"RECOVERY","details":"recovering the hot store: opening the store and listing pod-restarts"}`,
		readyBody(gate), "readiness before the first progress refresh")
}

// TestRecoverCollectorRefreshesProgress recovers enough pod-restarts for many
// refreshes to run after the listing.
func TestRecoverCollectorRefreshesProgress(t *testing.T) {
	gate := health.NewGate("/internal/v1")
	svc, err := recoverCollector(context.Background(), metrics.NewRegistry(), gate, 100*time.Microsecond,
		collector.Options{Store: hotstore.Config{DataDir: dataDirWithPodRestarts(t, 50)}})
	require.NoError(t, err)
	defer func() { _ = svc.Store().Close() }()

	assert.Contains(t, readyBody(gate), "of 50 pod-restarts", "readiness after the last progress refresh")
}
