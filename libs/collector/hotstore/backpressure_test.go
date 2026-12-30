package hotstore

// №2 flow-control: the pending-upload budget pauses seal then ingest, the
// quarantine is capped and slowly re-tested, and an S3 outage leaves the
// backlog bounded with no silent call loss. №25: the upload pass runs a
// bounded PUT pool.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/log"
	"github.com/Netcracker/qubership-profiler-agent/libs/wire/protocol/data"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeObjectStore is an in-test S3: it can fail every PUT (a 5xx outage),
// reject permanently, and it tracks the concurrent PUT high-water mark.
type fakeObjectStore struct {
	failTransient atomic.Bool
	failPermanent atomic.Bool
	putDelay      time.Duration

	puts          atomic.Int64
	concurrent    atomic.Int64
	maxConcurrent atomic.Int64
}

func (f *fakeObjectStore) put() error {
	cur := f.concurrent.Add(1)
	defer f.concurrent.Add(-1)
	for {
		max := f.maxConcurrent.Load()
		if cur <= max || f.maxConcurrent.CompareAndSwap(max, cur) {
			break
		}
	}
	if f.putDelay > 0 {
		time.Sleep(f.putDelay)
	}
	f.puts.Add(1)
	if f.failPermanent.Load() {
		return &PermanentUploadError{Err: errors.New("403 forbidden")}
	}
	if f.failTransient.Load() {
		return errors.New("503 slow down")
	}
	return nil
}

func (f *fakeObjectStore) PutFile(context.Context, string, string) error { return f.put() }
func (f *fakeObjectStore) PutBytes(context.Context, string, []byte) error {
	return f.put()
}

// seedPendingParquet records one pending sealed file with a chosen file_size
// (the backpressure math reads the column, not the disk).
func seedPendingParquet(t *testing.T, store *Store, key PodRestartKey, seq int, fileSize int64) string {
	t.Helper()
	path := fmt.Sprintf("%s/pending-%d.parquet", store.cfg.DataDir, seq)
	require.NoError(t, os.WriteFile(path, []byte("parquet"), 0o644))
	require.NoError(t, store.db.RecordSealedFile(parquetLocalRow{
		Path: path, PodRestart: key.String(), TimeBucketMs: 0,
		RetentionClass: RetentionShortClean, Seq: seq, RowCount: 1,
		TimeMinMs: 1, TimeMaxMs: 2, FileSize: fileSize, SealedAtMs: janitorCallTs,
		S3Key: fmt.Sprintf("parquet/v1/short_clean/x/pending-%d.parquet", seq),
	}, nil))
	return path
}

// TestBackpressureGateThresholds pins the two-stage №2 budget: pending
// parquet alone trips the seal gate at half the budget, the whole backlog
// trips the ingest gate at the full budget, and draining uploads lifts both.
// Each gate logs once on pause and once on resume, naming
// PROFILER_PENDING_UPLOAD_MAX_BYTES, and a refresh that leaves a gate unchanged
// logs nothing.
func TestBackpressureGateThresholds(t *testing.T) {
	ctx := log.SetLevel(context.Background(), log.INFO)
	store, err := Open(Config{DataDir: t.TempDir(), PendingUploadMaxBytes: 1000})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	key := PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-g", RestartTimeMs: janitorCallTs}
	require.NoError(t, store.db.UpsertPodRestart(key, janitorCallTs))

	refresh := func() {
		require.NoError(t, store.refreshBackpressure(ctx))
	}
	pathA := seedPendingParquet(t, store, key, 0, 400)
	refresh()
	assert.False(t, store.SealPaused(), "400 of a 500 seal threshold")
	assert.False(t, store.IngestPaused())

	pathB := seedPendingParquet(t, store, key, 1, 200)
	out := log.CaptureAsString(refresh, true)
	assert.True(t, store.SealPaused(), "600 pending parquet ≥ half the 1000 budget")
	assert.False(t, store.IngestPaused(), "the full budget is not reached yet")
	assert.Equal(t, []string{"seal paused: pending parquet holds 600 bytes, at or over 500 (half of PROFILER_PENDING_UPLOAD_MAX_BYTES=1000)"},
		gateMessages(logLines(out, "WARNING", "backpressure:")), "output:\n%s", out)
	out = log.CaptureAsString(refresh, true)
	assert.Empty(t, out, "a refresh that leaves the seal gate engaged")

	pathC := seedPendingParquet(t, store, key, 2, 400)
	out = log.CaptureAsString(refresh, true)
	assert.True(t, store.SealPaused())
	assert.True(t, store.IngestPaused(), "1000 ≥ the full budget stops accept")
	assert.Equal(t, []string{
		"ingest paused: the whole backlog (pending parquet, partitions, WALs) holds 1000 bytes, at or over PROFILER_PENDING_UPLOAD_MAX_BYTES=1000",
	}, gateMessages(logLines(out, "WARNING", "backpressure:")), "output:\n%s", out)

	parquetBytes, partitionBytes, budget := store.PendingUploadUsage()
	assert.EqualValues(t, 1000, parquetBytes)
	assert.EqualValues(t, 0, partitionBytes)
	assert.EqualValues(t, 1000, budget)

	now := time.Now().UnixMilli()
	for _, p := range []string{pathA, pathB, pathC} {
		require.NoError(t, store.db.MarkUploaded(p, now))
	}
	out = log.CaptureAsString(refresh, true)
	assert.False(t, store.SealPaused(), "confirmed uploads lift the gates")
	assert.False(t, store.IngestPaused())
	assert.Equal(t, []string{
		"seal resumed: pending parquet holds 0 bytes, under 500 (half of PROFILER_PENDING_UPLOAD_MAX_BYTES=1000)",
		"ingest resumed: the whole backlog (pending parquet, partitions, WALs) holds 0 bytes, under PROFILER_PENDING_UPLOAD_MAX_BYTES=1000",
	}, gateMessages(logLines(out, "INFO", "backpressure:")), "output:\n%s", out)
}

// TestWalBytesCountTowardIngestGate pins the finding-4 fix: WAL files share
// the PV with the pending parquet and the partitions but purge only after
// upload + retention + grace, so leaving them outside the budget let the PV
// run to ENOSPC before the ingest gate ever closed. The gate must read them;
// the seal gate must not (it reads pending parquet only, or it deadlocks).
func TestWalBytesCountTowardIngestGate(t *testing.T) {
	ctx := context.Background()
	store, err := Open(Config{DataDir: t.TempDir(), PendingUploadMaxBytes: 4096})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	pr, err := store.OpenPodRestart(PodRestartKey{
		Namespace: "ns", Service: "svc", PodName: "pod-w", RestartTimeMs: janitorCallTs})
	require.NoError(t, err)

	require.NoError(t, store.refreshBackpressure(ctx))
	require.False(t, store.IngestPaused(), "empty WALs stay inside the budget")

	// Dictionary-only writes: no call partitions, no pending parquet — only
	// WAL bytes can trip the gate.
	word := strings.Repeat("x", 100)
	for i := 0; pr.walBytes() < 4096; i++ {
		_, err := pr.AppendDictionaryWord(fmt.Sprintf("%s-%d", word, i))
		require.NoError(t, err)
	}
	require.NoError(t, store.refreshBackpressure(ctx))
	assert.True(t, store.IngestPaused(), "WAL bytes alone must close the ingest gate")
	assert.False(t, store.SealPaused(), "the seal gate reads pending parquet only")
	assert.GreaterOrEqual(t, store.WalBytes(), int64(4096), "the gauge reports the measured WAL bytes")
}

// TestS3DownBoundedBacklogNoSilentLoss is the №2 acceptance test: with S3
// answering 5xx, `parquet_local WHERE uploaded_at IS NULL` grows BOUNDED
// (the seal gate stops producing pending files), ingest engages, and no call
// is lost — every indexed call stays visible. Once S3 recovers, the backlog
// drains, sealing resumes, and the gates lift.
func TestS3DownBoundedBacklogNoSilentLoss(t *testing.T) {
	ctx := context.Background()
	store, err := Open(Config{
		DataDir:               t.TempDir(),
		PendingUploadMaxBytes: 10_000, // one fat sealed file trips the 5 KB seal gate
		UploadRetryAttempts:   1,
		UploadRetryBaseDelay:  time.Millisecond,
	})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	s3 := &fakeObjectStore{}
	s3.failTransient.Store(true)
	uploader := NewUploader(store, s3)

	// Six pod-restarts, one call each, in the same long-past bucket. The fat
	// incompressible param keeps every sealed file above the seal threshold.
	fat := make([]byte, 10_000)
	_, err = rand.Read(fat)
	require.NoError(t, err)
	appended := 0
	for p := 0; p < 6; p++ {
		pr, err := store.OpenPodRestart(PodRestartKey{
			Namespace: "ns", Service: "svc",
			PodName: fmt.Sprintf("pod-%d", p), RestartTimeMs: int64(p + 1)})
		require.NoError(t, err)
		_, err = pr.AppendDictionaryWord("com.example.Api.get")
		require.NoError(t, err)
		require.NoError(t, pr.AppendCall(janitorCallTs, data.Call{
			Method: 0, Duration: 10, ThreadName: "main",
			TraceFileIndex: 1, BufferOffset: 0, RecordIndex: 0,
			Params: map[data.TagId][]string{0: {hex.EncodeToString(fat)}},
		}))
		appended++
	}
	bucket := store.cfg.Bucket(janitorCallTs)
	indexedCalls := func() int {
		rows, err := store.Calls(bucket)
		require.NoError(t, err)
		return len(rows)
	}
	backlog := func() int64 {
		n, _, err := store.UploadBacklog()
		require.NoError(t, err)
		return n
	}

	now := time.Now().UnixMilli()
	var backlogs []int64
	sealedTotal := 0
	for round := 0; round < 4; round++ {
		sealed, err := store.SealDue(ctx, now)
		require.NoError(t, err)
		sealedTotal += sealed
		_, err = uploader.Pass(ctx)
		require.NoError(t, err)
		backlogs = append(backlogs, backlog())
	}
	require.Greater(t, sealedTotal, 0, "sealing runs until the gate trips")
	assert.Less(t, sealedTotal, 6, "backpressure stops sealing before the whole backlog turns into pending parquet")
	assert.True(t, store.SealPaused())
	assert.Equal(t, backlogs[len(backlogs)-2], backlogs[len(backlogs)-1],
		"with the gate engaged, further rounds do not grow the pending backlog")
	assert.Equal(t, appended, indexedCalls(), "no call is silently lost while S3 is down")
	// The call partitions on disk push the whole backlog over the full budget.
	require.NoError(t, store.refreshBackpressure(ctx))
	assert.True(t, store.IngestPaused(), "the full backlog stops accept")

	quarantine, err := store.QuarantineStats()
	require.NoError(t, err)
	assert.Zero(t, quarantine.ParquetCount, "a transient 5xx never quarantines")

	// S3 recovers: uploads drain, the seal gate lifts, the rest seals.
	s3.failTransient.Store(false)
	for round := 0; round < 10 && (backlog() > 0 || store.SealQueueDepth() > 0); round++ {
		_, err = uploader.Pass(ctx)
		require.NoError(t, err)
		_, err = store.SealDue(ctx, now)
		require.NoError(t, err)
	}
	_, err = uploader.Pass(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 0, backlog(), "the backlog drains once S3 recovers")
	assert.False(t, store.SealPaused())
	assert.Equal(t, appended, indexedCalls(), "every call survived the outage")
}

// While the seal gate holds, SealDue seals nothing and logs nothing: the
// gate logged the pause once when it engaged, and the seal_queue_depth gauge
// reports the due buckets.
func TestSealDueWhilePausedLogsNothing(t *testing.T) {
	ctx := log.SetLevel(context.Background(), log.INFO)
	store, err := Open(Config{DataDir: t.TempDir(), PendingUploadMaxBytes: 1000})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	pr, err := store.OpenPodRestart(PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-s", RestartTimeMs: janitorCallTs})
	require.NoError(t, err)
	require.NoError(t, pr.AppendCall(janitorCallTs, data.Call{
		Method: 0, Duration: 10, ThreadName: "main",
		TraceFileIndex: 1, BufferOffset: 0, RecordIndex: 0,
	}))
	seedPendingParquet(t, store, pr.Key, 0, 600)
	require.NoError(t, store.refreshBackpressure(ctx))
	require.True(t, store.SealPaused(), "600 pending bytes reach half of the 1000 budget")

	now := time.Now().UnixMilli()
	out := log.CaptureAsString(func() {
		for i := 0; i < 2; i++ {
			sealed, err := store.SealDue(ctx, now)
			require.NoError(t, err)
			assert.Zero(t, sealed, "SealDue call %d", i+1)
		}
	}, true)
	assert.Empty(t, out)
	assert.EqualValues(t, 1, store.SealQueueDepth(), "the paused bucket stays counted as due")
}

// TestQuarantineRetestRecovers pins the №2 slow re-test: a permanent
// rejection quarantines the file, and after the retest interval the next
// pass retries it — successfully once the rejection healed.
func TestQuarantineRetestRecovers(t *testing.T) {
	ctx := context.Background()
	store, err := Open(Config{
		DataDir:                  t.TempDir(),
		UploadRetryAttempts:      1,
		UploadRetryBaseDelay:     time.Millisecond,
		QuarantineRetestInterval: time.Millisecond,
	})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	s3 := &fakeObjectStore{}
	s3.failPermanent.Store(true)
	uploader := NewUploader(store, s3)

	key := PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-r", RestartTimeMs: janitorCallTs}
	require.NoError(t, store.db.UpsertPodRestart(key, janitorCallTs))
	seedPendingParquet(t, store, key, 0, 100)

	stats, err := uploader.Pass(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 1, stats.QuarantinedFiles)
	q, err := store.QuarantineStats()
	require.NoError(t, err)
	require.EqualValues(t, 1, q.ParquetCount)

	// The rejection heals (credentials rotated back); the retest interval
	// elapses and the next pass re-queues and uploads the file.
	s3.failPermanent.Store(false)
	time.Sleep(5 * time.Millisecond)
	stats, err = uploader.Pass(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 1, stats.RequeuedFiles)
	assert.EqualValues(t, 1, stats.UploadedFiles)
	q, err = store.QuarantineStats()
	require.NoError(t, err)
	assert.Zero(t, q.ParquetCount, "a successful re-test empties the quarantine")
	backlog, _, err := store.UploadBacklog()
	require.NoError(t, err)
	assert.Zero(t, backlog)
}

// TestJanitorQuarantineCap pins the №2 age/size cap: quarantined parquet
// past the age cap (or the oldest of it over the size cap) is dropped with
// its row, releasing what it pinned.
func TestJanitorQuarantineCap(t *testing.T) {
	ctx := context.Background()
	store, err := Open(Config{
		DataDir:            t.TempDir(),
		QuarantineMaxAge:   time.Hour,
		QuarantineMaxBytes: 250,
	})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	key := PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-c", RestartTimeMs: janitorCallTs}
	require.NoError(t, store.db.UpsertPodRestart(key, janitorCallTs))
	require.NoError(t, store.db.ClosePodRestart(key, janitorCallTs))

	now := time.Now().UnixMilli()
	hour := time.Hour.Milliseconds()
	quarantined := func(seq int, failedAtMs int64, size int) string {
		path := seedPendingParquet(t, store, key, seq, int64(size))
		require.NoError(t, os.WriteFile(path, make([]byte, size), 0o644))
		require.NoError(t, store.db.MarkUploadFailed(path, path, failedAtMs))
		return path
	}
	// A is over the age cap; B and C are fresh but 300 bytes together, over
	// the 250 size cap, so the older of them (B) goes too.
	pathA := quarantined(0, now-2*hour, 100)
	pathB := quarantined(1, now-2*time.Minute.Milliseconds(), 200)
	pathC := quarantined(2, now-time.Minute.Milliseconds(), 100)

	stats, err := store.JanitorPass(ctx, now)
	require.NoError(t, err)
	assert.EqualValues(t, 2, stats.QuarantineDropped)
	assert.NoFileExists(t, pathA, "aged out")
	assert.NoFileExists(t, pathB, "the oldest fresh file goes to fit the size cap")
	assert.FileExists(t, pathC, "the rest fits the cap")

	q, err := store.QuarantineStats()
	require.NoError(t, err)
	assert.EqualValues(t, 1, q.ParquetCount)
}

// TestUploaderPoolBoundedConcurrency pins №25: pending files upload over a
// bounded worker pool — parallel, but never wider than UploadConcurrency.
func TestUploaderPoolBoundedConcurrency(t *testing.T) {
	ctx := context.Background()
	store, err := Open(Config{DataDir: t.TempDir(), UploadConcurrency: 3})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	s3 := &fakeObjectStore{putDelay: 20 * time.Millisecond}
	uploader := NewUploader(store, s3)

	key := PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-p", RestartTimeMs: janitorCallTs}
	require.NoError(t, store.db.UpsertPodRestart(key, janitorCallTs))
	for seq := 0; seq < 9; seq++ {
		seedPendingParquet(t, store, key, seq, 100)
	}

	stats, err := uploader.Pass(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 9, stats.UploadedFiles)
	backlog, _, err := store.UploadBacklog()
	require.NoError(t, err)
	assert.Zero(t, backlog)
	assert.LessOrEqual(t, s3.maxConcurrent.Load(), int64(3), "the pool never exceeds UploadConcurrency")
	assert.GreaterOrEqual(t, s3.maxConcurrent.Load(), int64(2), "the pool actually runs PUTs in parallel")
}

// gateMessages strips the header of each log line, up to and including the
// "backpressure: " prefix the gate records carry, leaving the message.
func gateMessages(lines []string) []string {
	msgs := make([]string, 0, len(lines))
	for _, line := range lines {
		_, msg, _ := strings.Cut(line, "backpressure: ")
		msgs = append(msgs, msg)
	}
	return msgs
}

// logLines returns the lines of captured log output written at level (ERROR,
// WARNING, INFO, DEBUG) whose text contains substr.
func logLines(out, level, substr string) []string {
	var lines []string
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, "] ["+level+"] ") && strings.Contains(line, substr) {
			lines = append(lines, line)
		}
	}
	return lines
}

// outageUploader opens a store with five pending files and an uploader over
// an S3 that fails every PUT transiently, three attempts per file.
func outageUploader(t *testing.T) (*Store, *fakeObjectStore, *Uploader) {
	t.Helper()
	store, err := Open(Config{
		DataDir:              t.TempDir(),
		UploadRetryAttempts:  3,
		UploadRetryBaseDelay: time.Millisecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	pr, err := store.OpenPodRestart(PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-o", RestartTimeMs: janitorCallTs})
	require.NoError(t, err)
	for seq := 0; seq < 5; seq++ {
		seedPendingParquet(t, store, pr.Key, seq, 100)
	}
	s3 := &fakeObjectStore{}
	s3.failTransient.Store(true)
	return store, s3, NewUploader(store, s3)
}

// An S3 outage logs one ERROR when uploads start failing (carrying the first
// failing key and cause) and one INFO when they recover, however many files
// are pending and however many passes the outage lasts. Healthy passes before
// an outage or after recovery log nothing, a second outage logs its own ERROR,
// and a pass where only one file keeps failing stays quiet after the first
// ERROR. Every failed attempt is counted on FailedPuts.
func TestUploadOutageLogsOnlyTransitions(t *testing.T) {
	ctx := log.SetLevel(context.Background(), log.INFO)

	t.Run("always healthy passes log nothing", func(t *testing.T) {
		store, s3, uploader := outageUploader(t)
		s3.failTransient.Store(false)
		pass := func() string {
			return log.CaptureAsString(func() {
				_, err := uploader.Pass(ctx)
				require.NoError(t, err)
			}, true)
		}
		assert.Empty(t, pass())
		key := PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-o", RestartTimeMs: janitorCallTs}
		seedPendingParquet(t, store, key, 9, 100)
		assert.Empty(t, pass())
	})

	t.Run("outage recovery quiet pass and second outage", func(t *testing.T) {
		store, s3, uploader := outageUploader(t)
		pass := func() string {
			return log.CaptureAsString(func() {
				_, err := uploader.Pass(ctx)
				require.NoError(t, err)
			}, true)
		}

		out := pass()
		errLines := logLines(out, "ERROR", "")
		if assert.Len(t, errLines, 1, "pass 1 output:\n%s", out) {
			assert.Contains(t, errLines[0], "uploads are failing (5 pending files in pass)")
			assert.Contains(t, errLines[0], "first failure on parquet/v1/short_clean/x/pending-")
			assert.Contains(t, errLines[0], "503 slow down")
		}
		assert.Empty(t, logLines(out, "WARNING", ""), "pass 1 output:\n%s", out)
		assert.NotContains(t, out, "attempt")
		assert.NotContains(t, out, "failed after retries")

		out = pass()
		assert.Empty(t, logLines(out, "ERROR", ""), "pass 2 output:\n%s", out)
		assert.Empty(t, logLines(out, "WARNING", ""), "pass 2 output:\n%s", out)
		assert.EqualValues(t, 30, uploader.CountersSnapshot().FailedPuts, "5 files, 3 attempts each, 2 passes")

		s3.failTransient.Store(false)
		out = pass()
		assert.Equal(t, logLines(out, "INFO", "uploads recovered"), logLines(out, "INFO", ""),
			"pass 3 output:\n%s", out)
		assert.Len(t, logLines(out, "INFO", "this pass uploaded 5 of 5 pending files"), 1, "pass 3 output:\n%s", out)
		assert.Empty(t, logLines(out, "ERROR", ""), "pass 3 output:\n%s", out)
		assert.Empty(t, logLines(out, "WARNING", ""), "pass 3 output:\n%s", out)
		assert.NotContains(t, out, "uploaded parquet/")

		// A subsequent healthy pass logs nothing, and a new outage logs its own ERROR.
		key := PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-o", RestartTimeMs: janitorCallTs}
		seedPendingParquet(t, store, key, 10, 100)
		assert.Empty(t, pass(), "healthy pass after recovery")

		s3.failTransient.Store(true)
		seedPendingParquet(t, store, key, 11, 100)
		out = pass()
		errLines = logLines(out, "ERROR", "uploads are failing (1 pending files in pass)")
		if assert.Len(t, errLines, 1, "second outage output:\n%s", out) {
			assert.Contains(t, errLines[0], "parquet/v1/short_clean/x/pending-11.parquet")
			assert.Contains(t, errLines[0], "503 slow down")
		}
	})

	t.Run("one file failing while others upload logs once and does not recover", func(t *testing.T) {
		store, _, _ := outageUploader(t)
		s3 := funcObjectStore{
			putFile: func(_ context.Context, key, _ string) error {
				if strings.HasSuffix(key, "pending-0.parquet") {
					return errors.New("503 stuck key")
				}
				return nil
			},
		}
		uploader := NewUploader(store, s3)
		pass := func() string {
			return log.CaptureAsString(func() {
				_, err := uploader.Pass(ctx)
				require.NoError(t, err)
			}, true)
		}

		out := pass()
		errLines := logLines(out, "ERROR", "uploads are failing")
		if assert.Len(t, errLines, 1, "pass 1 output:\n%s", out) {
			assert.Contains(t, errLines[0], "parquet/v1/short_clean/x/pending-0.parquet")
			assert.Contains(t, errLines[0], "503 stuck key")
		}
		assert.Empty(t, logLines(out, "INFO", "uploads recovered"), "pass 1 output:\n%s", out)

		key := PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-o", RestartTimeMs: janitorCallTs}
		seedPendingParquet(t, store, key, 9, 100)
		assert.Empty(t, pass(), "pass 2 with pending-0 still failing and pending-9 uploading")
	})

	t.Run("alternating successes and transient failures in one pass log at most one ERROR", func(t *testing.T) {
		store, _, _ := outageUploader(t)
		s3 := funcObjectStore{
			putFile: func(_ context.Context, key, _ string) error {
				if strings.HasSuffix(key, "pending-0.parquet") ||
					strings.HasSuffix(key, "pending-2.parquet") ||
					strings.HasSuffix(key, "pending-4.parquet") {
					return errors.New("503 flapping")
				}
				return nil
			},
		}
		uploader := NewUploader(store, s3)
		out := log.CaptureAsString(func() {
			_, err := uploader.Pass(ctx)
			require.NoError(t, err)
		}, true)
		assert.Len(t, logLines(out, "ERROR", "uploads are failing"), 1, "output:\n%s", out)
		assert.Empty(t, logLines(out, "INFO", "uploads recovered"), "output:\n%s", out)
	})
}

// funcObjectStore is a lightweight ObjectStore test double with per-call hooks.
type funcObjectStore struct {
	putFile  func(ctx context.Context, key, localPath string) error
	putBytes func(ctx context.Context, key string, body []byte) error
}

func (f funcObjectStore) PutFile(ctx context.Context, key, localPath string) error {
	if f.putFile != nil {
		return f.putFile(ctx, key, localPath)
	}
	return nil
}

func (f funcObjectStore) PutBytes(ctx context.Context, key string, body []byte) error {
	if f.putBytes != nil {
		return f.putBytes(ctx, key, body)
	}
	return nil
}

// A pass that quarantines every pending file, followed by empty-queue passes,
// does not log recovery because S3 has not accepted a PUT. Recovery logs only
// once a later pass completes with an accepted PUT and no rejections; a pass
// mixing accepted and rejected PUTs does not log recovery either.
func TestUploadAllQuarantinedDoesNotLogRecovery(t *testing.T) {
	ctx := log.SetLevel(context.Background(), log.INFO)

	t.Run("all quarantined then empty queue waits for accepted PUT", func(t *testing.T) {
		store, s3, uploader := outageUploader(t)
		pass := func() string {
			return log.CaptureAsString(func() {
				_, err := uploader.Pass(ctx)
				require.NoError(t, err)
			}, true)
		}
		out := pass()
		require.Len(t, logLines(out, "ERROR", "uploads are failing"), 1, "pass 1 output:\n%s", out)

		s3.failTransient.Store(false)
		s3.failPermanent.Store(true)
		out = pass()
		assert.Len(t, logLines(out, "ERROR", "S3 rejected"), 5, "pass 2 output:\n%s", out)
		assert.Empty(t, logLines(out, "INFO", "uploads recovered"), "pass 2 output:\n%s", out)

		// Empty-queue passes do not prove S3 accepts uploads.
		assert.Empty(t, pass(), "empty queue pass 3")
		assert.Empty(t, pass(), "empty queue pass 4")

		// Once S3 accepts a real PUT, recovery logs once.
		s3.failPermanent.Store(false)
		key := PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-o", RestartTimeMs: janitorCallTs}
		seedPendingParquet(t, store, key, 10, 100)
		out = pass()
		assert.Len(t, logLines(out, "INFO", "uploads recovered"), 1, "pass 5 output:\n%s", out)
		assert.Len(t, logLines(out, "INFO", "this pass uploaded 1 of 1 pending files"), 1, "pass 5 output:\n%s", out)
	})

	t.Run("mixed accepted and rejected PUTs in one pass do not log recovery", func(t *testing.T) {
		store, err := Open(Config{
			DataDir:              t.TempDir(),
			UploadConcurrency:    1,
			UploadRetryAttempts:  1,
			UploadRetryBaseDelay: time.Millisecond,
		})
		require.NoError(t, err)
		defer func() { _ = store.Close() }()
		pr, err := store.OpenPodRestart(PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-mix", RestartTimeMs: janitorCallTs})
		require.NoError(t, err)
		for seq := 0; seq < 5; seq++ {
			seedPendingParquet(t, store, pr.Key, seq, 100)
		}
		var phase atomic.Int32 // 0: 503 all; 1: accept first, 403 rest
		s3 := funcObjectStore{
			putFile: func(_ context.Context, key, _ string) error {
				if phase.Load() == 0 {
					return errors.New("503 outage")
				}
				if strings.HasSuffix(key, "pending-0.parquet") {
					return nil
				}
				return &PermanentUploadError{Err: errors.New("403 forbidden")}
			},
		}
		uploader := NewUploader(store, s3)
		pass := func() string {
			return log.CaptureAsString(func() {
				_, err := uploader.Pass(ctx)
				require.NoError(t, err)
			}, true)
		}
		require.Len(t, logLines(pass(), "ERROR", "uploads are failing"), 1)
		phase.Store(1)
		out := pass()
		assert.Len(t, logLines(out, "ERROR", "S3 rejected"), 4, "output:\n%s", out)
		assert.Empty(t, logLines(out, "INFO", "uploads recovered"), "output:\n%s", out)
	})
}

// The outage ERROR and live FailedPuts counters appear as soon as the first
// file exhausts its retries, even when the pass is cancelled before finishing
// the rest of the backlog.
func TestUploadOutageLogsImmediatelyAndUpdatesCountersLive(t *testing.T) {
	ctx, cancel := context.WithCancel(log.SetLevel(context.Background(), log.INFO))
	defer cancel()

	store, err := Open(Config{
		DataDir:              t.TempDir(),
		UploadConcurrency:    1,
		UploadRetryAttempts:  2,
		UploadRetryBaseDelay: time.Millisecond,
	})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	pr, err := store.OpenPodRestart(PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-live", RestartTimeMs: janitorCallTs})
	require.NoError(t, err)
	for seq := 0; seq < 3; seq++ {
		seedPendingParquet(t, store, pr.Key, seq, 100)
	}

	var uploader *Uploader
	var liveFailedPuts int64
	var calls atomic.Int32
	s3 := funcObjectStore{
		putFile: func(_ context.Context, _ string, _ string) error {
			n := calls.Add(1)
			if n == 3 {
				// File 1 exhausted its 2 attempts and file 2 just started:
				// CountersSnapshot must already see file 1's failed attempts.
				liveFailedPuts = uploader.CountersSnapshot().FailedPuts
				cancel()
			}
			return errors.New("503 slow down")
		},
	}
	uploader = NewUploader(store, s3)

	var passErr error
	out := log.CaptureAsString(func() {
		_, passErr = uploader.Pass(ctx)
	}, true)
	assert.ErrorIs(t, passErr, context.Canceled)
	assert.EqualValues(t, 2, liveFailedPuts, "FailedPuts must update live before Pass returns")
	errLines := logLines(out, "ERROR", "uploads are failing (3 pending files in pass)")
	if assert.Len(t, errLines, 1, "output:\n%s", out) {
		assert.Contains(t, errLines[0], "parquet/v1/short_clean/x/pending-0.parquet")
		assert.Contains(t, errLines[0], "503 slow down")
	}
}

// Cancelling the context during the first failing PUT or between files after
// an accepted PUT aborts Pass with context.Canceled and logs no transition.
func TestUploadCancelledPassAbortsWithoutTransition(t *testing.T) {
	t.Run("cancelled during first failing PUT", func(t *testing.T) {
		ctx, cancel := context.WithCancel(log.SetLevel(context.Background(), log.INFO))
		defer cancel()

		store, _, _ := outageUploader(t)
		s3 := funcObjectStore{
			putFile: func(_ context.Context, _ string, _ string) error {
				cancel()
				return errors.New("503")
			},
		}
		uploader := NewUploader(store, s3)

		var passErr error
		out := log.CaptureAsString(func() {
			_, passErr = uploader.Pass(ctx)
		}, true)
		assert.ErrorIs(t, passErr, context.Canceled)
		assert.NotContains(t, out, "uploads are failing")
		assert.NotContains(t, out, "uploads recovered")
	})

	t.Run("cancelled between files after one accepted PUT does not log recovery", func(t *testing.T) {
		baseCtx := log.SetLevel(context.Background(), log.INFO)
		store, err := Open(Config{
			DataDir:              t.TempDir(),
			UploadConcurrency:    1,
			UploadRetryAttempts:  1,
			UploadRetryBaseDelay: time.Millisecond,
		})
		require.NoError(t, err)
		defer func() { _ = store.Close() }()
		pr, err := store.OpenPodRestart(PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-mid-cancel", RestartTimeMs: janitorCallTs})
		require.NoError(t, err)
		for seq := 0; seq < 3; seq++ {
			seedPendingParquet(t, store, pr.Key, seq, 100)
		}

		var failing atomic.Bool
		failing.Store(true)
		ctx2, cancel2 := context.WithCancel(baseCtx)
		defer cancel2()
		var cancelAfterManifest atomic.Bool
		s3 := funcObjectStore{
			putFile: func(_ context.Context, _ string, _ string) error {
				if failing.Load() {
					return errors.New("503 outage")
				}
				return nil
			},
			putBytes: func(_ context.Context, _ string, _ []byte) error {
				if cancelAfterManifest.Swap(false) {
					// File 0 body and manifest both succeeded; cancel before file 1 runs.
					cancel2()
				}
				return nil
			},
		}
		uploader := NewUploader(store, s3)

		out := log.CaptureAsString(func() {
			_, err = uploader.Pass(baseCtx)
			require.NoError(t, err)
		}, true)
		require.Len(t, logLines(out, "ERROR", "uploads are failing"), 1, "pass 1 output:\n%s", out)

		failing.Store(false)
		cancelAfterManifest.Store(true)
		var pass2Err error
		out = log.CaptureAsString(func() {
			_, pass2Err = uploader.Pass(ctx2)
		}, true)
		assert.ErrorIs(t, pass2Err, context.Canceled)
		assert.NotContains(t, out, "uploads recovered", "aborted pass must not announce recovery")

		// Outage stays open until a full clean pass completes.
		out = log.CaptureAsString(func() {
			_, err = uploader.Pass(baseCtx)
			require.NoError(t, err)
		}, true)
		assert.Len(t, logLines(out, "INFO", "uploads recovered"), 1, "pass 3 output:\n%s", out)
	})
}

// parseRecoveryDuration extracts the duration from "uploads recovered after failing for <d>;".
func parseRecoveryDuration(t *testing.T, out string) time.Duration {
	t.Helper()
	lines := logLines(out, "INFO", "uploads recovered after failing for ")
	require.Len(t, lines, 1, "output:\n%s", out)
	_, rest, ok := strings.Cut(lines[0], "uploads recovered after failing for ")
	require.True(t, ok, "line: %s", lines[0])
	raw, _, ok := strings.Cut(rest, ";")
	require.True(t, ok, "line: %s", lines[0])
	d, err := time.ParseDuration(raw)
	require.NoError(t, err, "duration %q in %s", raw, lines[0])
	return d
}

// Outage duration counts from the first failed file (including the rest of the
// first failing pass) to the first accepted PUT (excluding the remaining drain
// of the recovering pass).
func TestUploadRecoveryDurationBounds(t *testing.T) {
	ctx := log.SetLevel(context.Background(), log.INFO)

	t.Run("includes time spent in the first failing pass after the first failure", func(t *testing.T) {
		store, err := Open(Config{
			DataDir:              t.TempDir(),
			UploadConcurrency:    1,
			UploadRetryAttempts:  1,
			UploadRetryBaseDelay: time.Millisecond,
		})
		require.NoError(t, err)
		defer func() { _ = store.Close() }()
		pr, err := store.OpenPodRestart(PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-d1", RestartTimeMs: janitorCallTs})
		require.NoError(t, err)
		for seq := 0; seq < 3; seq++ {
			seedPendingParquet(t, store, pr.Key, seq, 100)
		}
		var failing atomic.Bool
		failing.Store(true)
		s3 := funcObjectStore{
			putFile: func(_ context.Context, key, _ string) error {
				if failing.Load() {
					if !strings.HasSuffix(key, "pending-0.parquet") {
						time.Sleep(40 * time.Millisecond)
					}
					return errors.New("503 down")
				}
				return nil
			},
		}
		uploader := NewUploader(store, s3)
		_, err = uploader.Pass(ctx)
		require.NoError(t, err)

		failing.Store(false)
		out := log.CaptureAsString(func() {
			_, err = uploader.Pass(ctx)
			require.NoError(t, err)
		}, true)
		dur := parseRecoveryDuration(t, out)
		assert.GreaterOrEqual(t, dur, 70*time.Millisecond,
			"duration must include the ~80ms spent failing files 2 and 3 after file 1 failed")
	})

	t.Run("excludes draining remaining files after the first accepted PUT", func(t *testing.T) {
		store, err := Open(Config{
			DataDir:              t.TempDir(),
			UploadConcurrency:    1,
			UploadRetryAttempts:  1,
			UploadRetryBaseDelay: time.Millisecond,
		})
		require.NoError(t, err)
		defer func() { _ = store.Close() }()
		pr, err := store.OpenPodRestart(PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-d2", RestartTimeMs: janitorCallTs})
		require.NoError(t, err)
		for seq := 0; seq < 5; seq++ {
			seedPendingParquet(t, store, pr.Key, seq, 100)
		}
		var failing atomic.Bool
		failing.Store(true)
		s3 := funcObjectStore{
			putFile: func(_ context.Context, key, _ string) error {
				if failing.Load() {
					return errors.New("503 down")
				}
				if !strings.HasSuffix(key, "pending-0.parquet") {
					time.Sleep(60 * time.Millisecond)
				}
				return nil
			},
		}
		uploader := NewUploader(store, s3)
		_, err = uploader.Pass(ctx)
		require.NoError(t, err)

		failing.Store(false)
		var passElapsed time.Duration
		out := log.CaptureAsString(func() {
			start := time.Now()
			_, err = uploader.Pass(ctx)
			passElapsed = time.Since(start)
			require.NoError(t, err)
		}, true)
		dur := parseRecoveryDuration(t, out)
		require.GreaterOrEqual(t, passElapsed, 200*time.Millisecond)
		assert.Less(t, dur, passElapsed/2,
			"duration (%v) must stop at the first accepted PUT, well under the full pass (%v)", dur, passElapsed)
	})
}

// A transient failure on the pods-manifest PUT (with body PUTs succeeding)
// enters the failing state once with the manifest key and cause, and stays
// silent on the second failing pass.
func TestUploadManifestTransientFailureLogsTransition(t *testing.T) {
	ctx := log.SetLevel(context.Background(), log.INFO)
	store, _, _ := outageUploader(t)
	s3 := funcObjectStore{
		putBytes: func(context.Context, string, []byte) error {
			return errors.New("503 manifest")
		},
	}
	uploader := NewUploader(store, s3)
	pass := func() string {
		return log.CaptureAsString(func() {
			_, err := uploader.Pass(ctx)
			require.NoError(t, err)
		}, true)
	}

	out := pass()
	errLines := logLines(out, "ERROR", "uploads are failing")
	if assert.Len(t, errLines, 1, "pass 1 output:\n%s", out) {
		assert.Contains(t, errLines[0], "pods/v1/")
		assert.Contains(t, errLines[0], "503 manifest")
	}
	assert.Empty(t, pass(), "pass 2 while manifest PUT still fails")
}

// Local and pre-PUT failures (LocalUploadError from PutFile, unparseable
// pod_restart before manifest PUT) do not increment FailedPuts or open the S3
// outage state, stay visible at ERROR on each pass, and do not block healthy
// sibling files.
func TestUploadLocalErrorsDoNotCountAsS3Outage(t *testing.T) {
	ctx := log.SetLevel(context.Background(), log.INFO)

	t.Run("LocalUploadError from PutFile", func(t *testing.T) {
		store, _, _ := outageUploader(t)
		s3 := funcObjectStore{
			putFile: func(_ context.Context, key, _ string) error {
				if strings.HasSuffix(key, "pending-0.parquet") {
					return &LocalUploadError{Err: errors.New("open sealed parquet: permission denied")}
				}
				return nil
			},
		}
		uploader := NewUploader(store, s3)
		var stats UploadStats
		out := log.CaptureAsString(func() {
			var err error
			stats, err = uploader.Pass(ctx)
			require.NoError(t, err)
		}, true)
		assert.EqualValues(t, 4, stats.UploadedFiles)
		assert.Zero(t, uploader.CountersSnapshot().FailedPuts, "local error never reached S3")
		assert.Empty(t, logLines(out, "ERROR", "uploads are failing"), "output:\n%s", out)
		assert.Len(t, logLines(out, "ERROR", "cannot read local parquet"), 1, "output:\n%s", out)
		assert.Contains(t, out, "permission denied")
	})

	t.Run("pre-PUT manifest failure stays visible and leaves FailedPuts at zero", func(t *testing.T) {
		store, err := Open(Config{DataDir: t.TempDir()})
		require.NoError(t, err)
		defer func() { _ = store.Close() }()
		goodKey := PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-good", RestartTimeMs: janitorCallTs}
		require.NoError(t, store.db.UpsertPodRestart(goodKey, janitorCallTs))
		seedPendingParquet(t, store, goodKey, 0, 100)

		badPath := filepath.Join(store.cfg.DataDir, "bad-key.parquet")
		require.NoError(t, os.WriteFile(badPath, []byte("parquet"), 0o644))
		require.NoError(t, store.db.RecordSealedFile(parquetLocalRow{
			Path: badPath, PodRestart: "unparseable-key", TimeBucketMs: 0,
			RetentionClass: RetentionShortClean, Seq: 1, RowCount: 1,
			TimeMinMs: 1, TimeMaxMs: 2, FileSize: 100, SealedAtMs: janitorCallTs,
			S3Key: "parquet/v1/short_clean/x/bad-key.parquet",
		}, nil))

		uploader := NewUploader(store, funcObjectStore{})
		for passNum := 1; passNum <= 2; passNum++ {
			var stats UploadStats
			out := log.CaptureAsString(func() {
				var err error
				stats, err = uploader.Pass(ctx)
				require.NoError(t, err)
			}, true)
			if passNum == 1 {
				assert.EqualValues(t, 1, stats.UploadedFiles, "good file uploads past unparseable sibling")
			}
			assert.Zero(t, uploader.CountersSnapshot().FailedPuts)
			assert.Empty(t, logLines(out, "ERROR", "uploads are failing"), "pass %d output:\n%s", passNum, out)
			assert.Len(t, logLines(out, "ERROR", "failed locally"), 1, "pass %d output:\n%s", passNum, out)
		}
	})
}

// When moving a rejected parquet or saving a rejected manifest under
// upload-failed/ fails, the ERROR carries both the S3 rejection cause and the
// local filesystem error without claiming S3 uploads are failing.
func TestUploadQuarantineSaveFailurePreservesS3Cause(t *testing.T) {
	ctx := log.SetLevel(context.Background(), log.INFO)

	t.Run("rejected parquet with unusable upload-failed path", func(t *testing.T) {
		store, err := Open(Config{DataDir: t.TempDir(), UploadRetryAttempts: 1, UploadRetryBaseDelay: time.Millisecond})
		require.NoError(t, err)
		defer func() { _ = store.Close() }()
		key := PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-qf", RestartTimeMs: janitorCallTs}
		require.NoError(t, store.db.UpsertPodRestart(key, janitorCallTs))
		seedPendingParquet(t, store, key, 0, 100)
		// Block directory creation by putting a regular file at upload-failed.
		require.NoError(t, os.WriteFile(filepath.Join(store.cfg.DataDir, "upload-failed"), []byte("x"), 0o644))

		s3 := funcObjectStore{
			putFile: func(context.Context, string, string) error {
				return &PermanentUploadError{Err: errors.New("403 forbidden")}
			},
		}
		uploader := NewUploader(store, s3)
		out := log.CaptureAsString(func() {
			_, err := uploader.Pass(ctx)
			require.NoError(t, err)
		}, true)
		errLines := logLines(out, "ERROR", "moving it to upload-failed/ failed")
		if assert.Len(t, errLines, 1, "output:\n%s", out) {
			assert.Contains(t, errLines[0], "403 forbidden")
			assert.Contains(t, errLines[0], "upload-failed")
		}
	})

	t.Run("rejected parquet moved but catalog update fails", func(t *testing.T) {
		store, err := Open(Config{DataDir: t.TempDir(), UploadRetryAttempts: 1, UploadRetryBaseDelay: time.Millisecond})
		require.NoError(t, err)
		defer func() { _ = store.Close() }()
		key := PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-qdb", RestartTimeMs: janitorCallTs}
		require.NoError(t, store.db.UpsertPodRestart(key, janitorCallTs))
		origPath := seedPendingParquet(t, store, key, 0, 100)
		require.NoError(t, store.db.meta.Exec(`CREATE TRIGGER boom_q BEFORE UPDATE ON parquet_local
			BEGIN SELECT RAISE(ABORT, 'disk I/O error'); END`).Error)

		s3 := funcObjectStore{
			putFile: func(context.Context, string, string) error {
				return &PermanentUploadError{Err: errors.New("403 forbidden")}
			},
		}
		uploader := NewUploader(store, s3)
		var stats UploadStats
		out := log.CaptureAsString(func() {
			stats, err = uploader.Pass(ctx)
			require.NoError(t, err)
		}, true)
		dest := filepath.Join(store.cfg.DataDir, "upload-failed", filepath.FromSlash("parquet/v1/short_clean/x/pending-0.parquet"))
		assert.NoFileExists(t, origPath, "rename succeeded before catalog update failed")
		assert.FileExists(t, dest)
		assert.Zero(t, stats.QuarantinedFiles)
		assert.Empty(t, logLines(out, "ERROR", "moving it to upload-failed/ failed"), "output:\n%s", out)
		assert.Empty(t, logLines(out, "ERROR", "uploads are failing"), "output:\n%s", out)
		errLines := logLines(out, "ERROR", "recording quarantine in catalog failed")
		if assert.Len(t, errLines, 1, "output:\n%s", out) {
			assert.Contains(t, errLines[0], "403 forbidden")
			assert.Contains(t, errLines[0], dest)
			assert.Contains(t, errLines[0], origPath)
			assert.Contains(t, errLines[0], "disk I/O error")
		}
	})

	t.Run("rejected manifest with unusable upload-failed path", func(t *testing.T) {
		store, err := Open(Config{DataDir: t.TempDir(), UploadRetryAttempts: 1, UploadRetryBaseDelay: time.Millisecond})
		require.NoError(t, err)
		defer func() { _ = store.Close() }()
		key := PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-qmf", RestartTimeMs: janitorCallTs}
		require.NoError(t, store.db.UpsertPodRestart(key, janitorCallTs))
		seedPendingParquet(t, store, key, 0, 100)
		require.NoError(t, os.WriteFile(filepath.Join(store.cfg.DataDir, "upload-failed"), []byte("x"), 0o644))

		s3 := funcObjectStore{
			putBytes: func(context.Context, string, []byte) error {
				return &PermanentUploadError{Err: errors.New("403 forbidden")}
			},
		}
		uploader := NewUploader(store, s3)
		for passNum := 1; passNum <= 2; passNum++ {
			out := log.CaptureAsString(func() {
				_, err := uploader.Pass(ctx)
				require.NoError(t, err)
			}, true)
			assert.Empty(t, logLines(out, "ERROR", "uploads are failing"), "pass %d output:\n%s", passNum, out)
			errLines := logLines(out, "ERROR", "S3 rejected manifest")
			if assert.Len(t, errLines, 1, "pass %d output:\n%s", passNum, out) {
				assert.Contains(t, errLines[0], "403 forbidden")
				assert.Contains(t, errLines[0], "upload-failed")
			}
		}
	})

	t.Run("rejected manifest saved but catalog quarantine update fails preserves S3 cause", func(t *testing.T) {
		store, err := Open(Config{DataDir: t.TempDir(), UploadRetryAttempts: 1, UploadRetryBaseDelay: time.Millisecond})
		require.NoError(t, err)
		defer func() { _ = store.Close() }()
		key := PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-qmd", RestartTimeMs: janitorCallTs}
		require.NoError(t, store.db.UpsertPodRestart(key, janitorCallTs))
		seedPendingParquet(t, store, key, 0, 100)
		// Allow MarkBodyDurable (upload_failed_at IS NULL), fail QuarantineForManifest.
		require.NoError(t, store.db.meta.Exec(`CREATE TRIGGER boom_qm BEFORE UPDATE ON parquet_local
			WHEN NEW.upload_failed_at IS NOT NULL BEGIN SELECT RAISE(ABORT, 'disk I/O error'); END`).Error)

		var manifestKey string
		s3 := funcObjectStore{
			putBytes: func(_ context.Context, k string, _ []byte) error {
				manifestKey = k
				return &PermanentUploadError{Err: errors.New("403 forbidden")}
			},
		}
		uploader := NewUploader(store, s3)
		var stats UploadStats
		var passErr error
		out := log.CaptureAsString(func() {
			stats, passErr = uploader.Pass(ctx)
		}, true)
		require.Error(t, passErr)
		assert.Contains(t, passErr.Error(), "403 forbidden")
		assert.Contains(t, passErr.Error(), manifestKey)
		assert.Contains(t, passErr.Error(), "disk I/O error")
		assert.FileExists(t, filepath.Join(store.cfg.DataDir, "upload-failed", filepath.FromSlash(manifestKey)))
		assert.EqualValues(t, 1, stats.QuarantinedObjects)
		assert.Zero(t, stats.QuarantinedFiles)
		assert.Empty(t, logLines(out, "ERROR", "uploads are failing"), "output:\n%s", out)
	})
}

// Per-file upload and segment-sweep records stay quiet at INFO, and a
// permanently rejected manifest logs at WARNING naming
// PROFILER_QUARANTINE_RETEST_INTERVAL rather than ERROR.
func TestUploadPerFileAndManifestLogLevels(t *testing.T) {
	ctx := log.SetLevel(context.Background(), log.INFO)

	t.Run("deleted segment after upload is DEBUG only", func(t *testing.T) {
		store, err := Open(Config{DataDir: t.TempDir()})
		require.NoError(t, err)
		defer func() { _ = store.Close() }()
		key := PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-sw", RestartTimeMs: janitorCallTs}
		require.NoError(t, store.db.UpsertPodRestart(key, janitorCallTs))
		require.NoError(t, store.db.ClosePodRestart(key, janitorCallTs))
		segPath := filepath.Join(store.cfg.DataDir, "seg-000001.gz")
		require.NoError(t, os.WriteFile(segPath, []byte("seg"), 0o644))
		require.NoError(t, store.db.UpsertSegment(key.String(), StreamTrace, 1, segPath, janitorCallTs))
		require.NoError(t, store.db.FinalizeSegment(key.String(), StreamTrace, 1, 3, nil, nil))

		uploader := NewUploader(store, funcObjectStore{})
		var stats UploadStats
		out := log.CaptureAsString(func() {
			var err error
			stats, err = uploader.Pass(ctx)
			require.NoError(t, err)
		}, true)
		assert.EqualValues(t, 1, stats.SegmentsDeleted)
		assert.NotContains(t, out, "deleted segment")
	})

	t.Run("rejected manifest logs WARNING naming retest setting and no ERROR", func(t *testing.T) {
		store, err := Open(Config{DataDir: t.TempDir(), UploadRetryAttempts: 1, UploadRetryBaseDelay: time.Millisecond})
		require.NoError(t, err)
		defer func() { _ = store.Close() }()
		pr, err := store.OpenPodRestart(PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod-mr", RestartTimeMs: janitorCallTs})
		require.NoError(t, err)
		seedPendingParquet(t, store, pr.Key, 0, 100)

		s3 := funcObjectStore{
			putBytes: func(context.Context, string, []byte) error {
				return &PermanentUploadError{Err: errors.New("403 forbidden")}
			},
		}
		uploader := NewUploader(store, s3)
		out := log.CaptureAsString(func() {
			_, err := uploader.Pass(ctx)
			require.NoError(t, err)
		}, true)
		assert.Empty(t, logLines(out, "ERROR", ""), "output:\n%s", out)
		assert.Len(t, logLines(out, "WARNING", "PROFILER_QUARANTINE_RETEST_INTERVAL"), 1, "output:\n%s", out)
	})
}
