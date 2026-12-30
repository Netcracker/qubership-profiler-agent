package hotstore

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRecoveryStatsProgress(t *testing.T) {
	var s RecoveryStats
	assert.Equal(t, "recovering the hot store: opening the store and listing pod-restarts", s.Progress(), "zero value")
	s.setFound(5)
	s.PodRestartsProcessed.Store(2)
	assert.Equal(t, "recovering the hot store: 2 of 5 pod-restarts", s.Progress(), "during the pod-restart scan")
	s.PodRestartsProcessed.Store(5)
	assert.Equal(t, "recovering the hot store: 5 of 5 pod-restarts, reconciling parquet files", s.Progress(), "after the scan")
}

// TestCountRecoveryFailed pins that only directories count: a quarantined
// pod-restart is a directory, and a stray file beside them is not one.
func TestCountRecoveryFailed(t *testing.T) {
	t.Run("missing directory counts zero", func(t *testing.T) {
		n, err := CountRecoveryFailed(t.TempDir())
		require.NoError(t, err)
		assert.Zero(t, n)
	})
	t.Run("counts subdirectories, not files", func(t *testing.T) {
		dataDir := t.TempDir()
		root := filepath.Join(dataDir, "recovery-failed")
		require.NoError(t, os.MkdirAll(filepath.Join(root, "ns_svc_pod-a_1000"), 0o755))
		require.NoError(t, os.MkdirAll(filepath.Join(root, "ns_svc_pod-b_1000"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(root, "notes.txt"), []byte("x"), 0o644))
		n, err := CountRecoveryFailed(dataDir)
		require.NoError(t, err)
		assert.Equal(t, 2, n)
	})
	t.Run("a regular file at the path is an error", func(t *testing.T) {
		dataDir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dataDir, "recovery-failed"), []byte("x"), 0o644))
		_, err := CountRecoveryFailed(dataDir)
		assert.Error(t, err)
	})
}
