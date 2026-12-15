package main

import (
	"testing"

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

func TestLoadSpecKeepsTheSpecsEndpoints(t *testing.T) {
	s, err := loadSpec(writeSpec(t, minimalSpec), specOverrides{K6: "http://in-cluster:6565"})
	require.NoError(t, err)
	assert.NotEqual(t, "http://in-cluster:6565", s.Endpoints.K6, "the spec's endpoint wins")
}
