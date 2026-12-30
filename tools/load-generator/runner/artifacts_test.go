package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The run directory keeps the resolved workload, so an archived run still
// shows the knobs it was checked against after the profile changes.
func TestNewArtifactsArchivesTheResolvedWorkload(t *testing.T) {
	specPath := writeSpec(t, minimalSpec+`
workload:
  profile: baseline
  overrides:
    CALLS_PER_SEC: "3"
`)
	s, err := LoadSpec(specPath)
	require.NoError(t, err)
	s.Outputs = t.TempDir()

	a, err := newArtifacts(s, specPath, time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC))
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.steps.Close() })

	assert.Equal(t, filepath.Join(s.Outputs, "20261215T120000Z-"+s.Run.Name), a.dir)
	data, err := os.ReadFile(filepath.Join(a.dir, "workload.json"))
	require.NoError(t, err)
	var archived map[string]string
	require.NoError(t, json.Unmarshal(data, &archived))
	assert.Equal(t, map[string]string(s.Workload), archived)
	assert.Equal(t, "3", archived["CALLS_PER_SEC"])
	assert.FileExists(t, filepath.Join(a.dir, "spec.yaml"))
}

func TestNewArtifactsFailsWhenTheWorkloadCannotBeWritten(t *testing.T) {
	specPath := writeSpec(t, minimalSpec+"workload:\n  profile: baseline\n")
	s, err := LoadSpec(specPath)
	require.NoError(t, err)
	s.Outputs = t.TempDir()
	startedAt := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	// A directory in the file's place makes the write fail.
	blocker := filepath.Join(s.Outputs, "20261215T120000Z-"+s.Run.Name, "workload.json")
	require.NoError(t, os.MkdirAll(blocker, 0o755))

	_, err = newArtifacts(s, specPath, startedAt)
	require.ErrorContains(t, err, "workload.json")
}
