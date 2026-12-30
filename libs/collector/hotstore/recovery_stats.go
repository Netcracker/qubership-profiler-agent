package hotstore

import (
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/pkg/errors"
)

// RecoveryStats counts the pod-restarts Recover processes and the repairs that
// quarantine, delete, re-seal, or drop data. Recover also makes repairs that
// have no counter, such as cataloguing an unreadable segment as empty.
// Every field is written where the action happens, so a scrape during recovery
// reads the progress so far. The zero value is ready to use; share
// it by pointer through Config.Recovery so the metrics can be registered
// before the store opens.
type RecoveryStats struct {
	// PodRestartsFound is the number of pod-restart directories Recover found
	// under pods/, and PodRestartsProcessed how many of them it has recovered
	// or quarantined so far.
	PodRestartsFound     atomic.Int64
	PodRestartsProcessed atomic.Int64
	// QuarantinedPodRestarts counts pod-restarts moved under recovery-failed/
	// (№26).
	QuarantinedPodRestarts atomic.Int64
	// OrphanParquetRemoved counts parquet files under parquet/ or
	// upload-failed/ with no parquet_local row that recovery deleted.
	OrphanParquetRemoved atomic.Int64
	// LostPendingParquet counts pending parquet files missing on disk whose
	// bucket seal watermark recovery rewound so the calls re-seal (03 §3.6).
	LostPendingParquet atomic.Int64
	// DroppedIndexRowsTornTail counts index rows dropped because they point
	// past the end of a torn calls.wal (№8); DroppedIndexRowsQuarantine
	// counts the index rows of quarantined pod-restarts.
	DroppedIndexRowsTornTail   atomic.Int64
	DroppedIndexRowsQuarantine atomic.Int64

	listed atomic.Bool // PodRestartsFound is final
}

// setFound records the number of pod-restarts Recover listed.
func (s *RecoveryStats) setFound(n int) {
	s.PodRestartsFound.Store(int64(n))
	s.listed.Store(true)
}

// Progress describes the work recovery is doing, for the readiness details.
// The pod-restart counts appear once Recover has listed the pod-restarts, and
// the parquet reconciliation once all of them are processed.
func (s *RecoveryStats) Progress() string {
	if !s.listed.Load() {
		return "recovering the hot store: opening the store and listing pod-restarts"
	}
	processed, found := s.PodRestartsProcessed.Load(), s.PodRestartsFound.Load()
	progress := fmt.Sprintf("recovering the hot store: %d of %d pod-restarts", processed, found)
	if processed == found {
		progress += ", reconciling parquet files"
	}
	return progress
}

// CountRecoveryFailed returns the number of pod-restart directories waiting
// for a human under <dataDir>/recovery-failed. A missing directory counts 0.
func CountRecoveryFailed(dataDir string) (int, error) {
	entries, err := os.ReadDir(filepath.Join(dataDir, "recovery-failed"))
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, errors.Wrap(err, "read recovery-failed dir")
	}
	n := 0
	for _, e := range entries {
		if e.IsDir() {
			n++
		}
	}
	return n, nil
}
