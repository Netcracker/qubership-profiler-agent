package main

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Netcracker/qubership-profiler-backend/tools/load-generator/profiles"
)

func TestWorkloadProfileResolvesWithOverrides(t *testing.T) {
	s, err := LoadSpec(writeSpec(t, minimalSpec+`
workload:
  profile: baseline
  overrides:
    CALLS_PER_SEC: "3"
`))
	require.NoError(t, err)
	want, err := profiles.Load("baseline")
	require.NoError(t, err)
	want["CALLS_PER_SEC"] = "3"
	assert.Equal(t, want, map[string]string(s.Workload))
}

func TestWorkloadKnobMapStaysVerbatim(t *testing.T) {
	s, err := LoadSpec(writeSpec(t, minimalSpec+`
workload:
  PODS_PER_VU: "1"
  THREADS_PER_POD: "8"
`))
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"PODS_PER_VU": "1", "THREADS_PER_POD": "8"}, map[string]string(s.Workload))
}

// Every spec in specs/ must load and resolve to the complete knob set of the
// write scenario, which the baseline profile carries.
func TestShippedSpecsResolveTheirWorkload(t *testing.T) {
	paths, err := filepath.Glob("../specs/*.yaml")
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	baseline, err := profiles.Load("baseline")
	require.NoError(t, err)
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			s, err := loadSpec(path, specOverrides{TestID: "t-workload"})
			require.NoError(t, err)
			require.Len(t, s.Workload, len(baseline))
			for knob := range baseline {
				assert.Contains(t, s.Workload, knob)
			}
		})
	}
}

// T3 measures connections, not data: a switch to a data profile would turn
// 100 idle pods per VU into one busy one.
func TestConnectionSpecKeepsIdleFleets(t *testing.T) {
	s, err := loadSpec("../specs/t3-connections.yaml", specOverrides{TestID: "t3-test"})
	require.NoError(t, err)
	assert.Equal(t, "100", s.Workload["PODS_PER_VU"])
	assert.Equal(t, "0", s.Workload["THREADS_PER_POD"])
}

func TestWorkloadProfileErrors(t *testing.T) {
	for name, tc := range map[string]struct{ block, want string }{
		"unknown profile":  {"  profile: nope\n", "unknown workload profile"},
		"unknown override": {"  profile: baseline\n  overrides:\n    NO_SUCH_KNOB: \"1\"\n", "NO_SUCH_KNOB"},
		"stray knob":       {"  profile: baseline\n  CALLS_PER_SEC: \"3\"\n", "unknown key \"CALLS_PER_SEC\""},
		"not a mapping":    {"  - baseline\n", "workload must be a mapping"},
		"nested knob":      {"  PODS_PER_VU: {value: 1}\n", "cannot unmarshal"},
		"overrides list":   {"  profile: baseline\n  overrides: [CALLS_PER_SEC]\n", "cannot unmarshal"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := LoadSpec(writeSpec(t, minimalSpec+"workload:\n"+tc.block))
			require.ErrorContains(t, err, tc.want)
		})
	}
}
