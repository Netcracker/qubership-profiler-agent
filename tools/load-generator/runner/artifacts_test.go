package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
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

// flakyStore fails every upload while down is set or failCount > 0.
type flakyStore struct {
	*mapStore
	down      bool
	failCount int
}

func (f *flakyStore) Put(ctx context.Context, key, file string) error {
	if f.down {
		return errors.New("connection refused")
	}
	if f.failCount > 0 {
		f.failCount--
		return errors.New("connection refused")
	}
	return f.mapStore.Put(ctx, key, file)
}

func withShortFinalSync(t *testing.T, timeout, wait time.Duration) {
	t.Helper()
	origT, origW := finalSyncTimeout, finalSyncRetryWait
	finalSyncTimeout, finalSyncRetryWait = timeout, wait
	t.Cleanup(func() {
		finalSyncTimeout, finalSyncRetryWait = origT, origW
	})
}

func newSyncedArtifacts(t *testing.T, store objectStore) *artifacts {
	t.Helper()
	specPath := writeSpec(t, minimalSpec)
	s, err := LoadSpec(specPath)
	require.NoError(t, err)
	s.Outputs = t.TempDir()
	a, err := newArtifacts(s, specPath, time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC))
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.steps.Close() })
	a.sink = newArtifactSink(store, s.Run.TestID, a.dir)
	return a
}

func TestAppendStepRetriesAFailedSyncAtTheNextStep(t *testing.T) {
	store := &flakyStore{mapStore: newMapStore(), down: true}
	a := newSyncedArtifacts(t, store)
	key := a.sink.prefix + "steps.jsonl"

	require.NoError(t, a.appendStep(context.Background(), stepRecord{Level: 10, Verdict: "ok"}),
		"a failed sync during the run does not stop it")
	assert.Empty(t, store.objects)

	store.down = false
	require.NoError(t, a.appendStep(context.Background(), stepRecord{Level: 20, Verdict: "ok"}))
	assert.Contains(t, store.objects, a.sink.prefix+"spec.yaml", "the next sync uploads what the failed one missed")
	assert.Equal(t, 2, strings.Count(string(store.objects[key]), "\n"), "both steps reach the store")
}

func TestFinalSyncRetriesUntilStoreRecovers(t *testing.T) {
	withShortFinalSync(t, 2*time.Second, 5*time.Millisecond)
	store := &flakyStore{mapStore: newMapStore(), failCount: 3}
	a := newSyncedArtifacts(t, store)
	require.NoError(t, a.writeResult(runResult{Verdict: "completed"}))

	require.NoError(t, a.finalSync())
	assert.Contains(t, store.objects, a.sink.prefix+"result.json")
	assert.Equal(t, 0, store.failCount)
}

func TestAFailedFinalSyncFailsTheRun(t *testing.T) {
	withShortFinalSync(t, 40*time.Millisecond, 5*time.Millisecond)
	store := &flakyStore{mapStore: newMapStore(), down: true}
	a := newSyncedArtifacts(t, store)
	require.NoError(t, a.writeResult(runResult{Verdict: "completed"}))

	start := time.Now()
	syncErr := a.finalSync()
	assert.Less(t, time.Since(start), time.Second, "finalSync must stop at finalSyncTimeout")
	require.ErrorContains(t, syncErr, "connection refused")
	assert.Equal(t, 1, runExitCode(runResult{Verdict: "completed"}, nil, syncErr),
		"a completed run whose artifacts missed the store exits 1")
	assert.Equal(t, 0, runExitCode(runResult{Verdict: "saturated"}, nil, nil))
	assert.Equal(t, 1, runExitCode(runResult{Verdict: "invalid"}, nil, nil))

	store.down = false
	require.NoError(t, a.finalSync())
	assert.Contains(t, store.objects, a.sink.prefix+"result.json")
}
