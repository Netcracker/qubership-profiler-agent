package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadSpecOverridesFillTheGaps(t *testing.T) {
	path := writeSpec(t, minimalSpec+`
guard:
  generator-cpu:
    query: sum(rate(container_cpu_usage_seconds_total{pod=~"cdt-loader.*"}[1m])) and on() k6_vus{testid="$TESTID"}
context:
  vus: max(k6_vus{testid="$TESTID"})
`)
	s, err := loadSpec(path, specOverrides{TestID: "t2-bytes-20261215T120000Z", Toxiproxy: "http://toxiproxy:8474"})
	require.NoError(t, err)
	assert.Equal(t, "t2-bytes-20261215T120000Z", s.Run.TestID)
	assert.Equal(t, "http://toxiproxy:8474", s.Endpoints.Toxiproxy, "an empty endpoint takes the override")
	assert.Contains(t, s.Guard.GeneratorCPU.Query, `k6_vus{testid="t2-bytes-20261215T120000Z"}`)
	assert.Equal(t, `max(k6_vus{testid="t2-bytes-20261215T120000Z"})`, s.Context["vus"])
}

func TestMaxDurationCoversEveryHold(t *testing.T) {
	s, err := LoadSpec(writeSpec(t, minimalSpec))
	require.NoError(t, err)
	// 3 levels and 2 pprof points at the defaults: confirm 3m, hold.max 15m,
	// 3 profiles of 30 s.
	want := 3*time.Minute + 3*18*time.Minute + 2*(18*time.Minute+90*time.Second) + 15*time.Minute
	assert.Equal(t, want, s.maxDuration())
}

func TestLoadSpecOverridesReplaceTheSpecsEndpoints(t *testing.T) {
	plain, err := LoadSpec(writeSpec(t, minimalSpec))
	require.NoError(t, err)
	s, err := loadSpec(writeSpec(t, minimalSpec), specOverrides{K6: "http://in-cluster:6565", HelmValues: "/etc/snap.yaml"})
	require.NoError(t, err)
	assert.Equal(t, "http://in-cluster:6565", s.Endpoints.K6, "the Job's endpoint replaces the spec's port-forward")
	assert.Equal(t, plain.Endpoints.VM, s.Endpoints.VM, "an endpoint without an override stays")
	assert.Equal(t, "/etc/snap.yaml", s.HelmValues)
}

func TestTestIDExpandsInEveryQuery(t *testing.T) {
	path := writeSpec(t, `
run:
  name: t2-bytes
  testid: CHANGE-ME
endpoints:
  k6: http://localhost:6565
  vm: http://localhost:8429
  collector: http://localhost:8081
ramp:
  levels: [10]
  confirm:
    connectionsQuery: sum(k6_vdumper_connections{testid="$TESTID"})
    ingest:
      query: sum(rate(k6_vdumper_bytes_total{testid="$TESTID"}[1m]))
  hold:
    plateau:
      series:
        sent-bytes: sum(rate(k6_vdumper_bytes_total{testid="$TESTID"}[1m]))
detectors:
  - name: ack-errors
    kind: sticky-share
    share: 0.05
    query: sum(rate(k6_vdumper_ack_errors_total{testid="$TESTID"}[1m]))
guard:
  generator-cpu:
    query: k6_vus{testid="$TESTID"}
context:
  vus: max(k6_vus{testid="$TESTID"})
`)
	s, err := loadSpec(path, specOverrides{TestID: "t2-x"})
	require.NoError(t, err)

	for name, q := range map[string]string{
		"confirm connections": s.Ramp.Confirm.ConnectionsQuery,
		"confirm ingest":      s.Ramp.Confirm.Ingest.Query,
		"plateau series":      s.Ramp.Hold.Plateau.Series["sent-bytes"],
		"detector":            s.Detectors[0].Query,
		"guard":               s.Guard.GeneratorCPU.Query,
		"context":             s.Context["vus"],
	} {
		assert.Contains(t, q, `testid="t2-x"`, name)
		assert.NotContains(t, q, "$TESTID", name)
	}
}

func TestLoadSpecRefusesATestIDThatCannotKeyTheRegistry(t *testing.T) {
	_, err := loadSpec(writeSpec(t, minimalSpec), specOverrides{TestID: "soak:42"})
	require.ErrorContains(t, err, `run.testid "soak:42"`)
}
