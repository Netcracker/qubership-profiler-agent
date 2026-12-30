package metrics

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/protocol/data"
	"github.com/Netcracker/qubership-profiler-backend/libs/collector/hotstore"
	"github.com/Netcracker/qubership-profiler-backend/libs/collector/ingest"
	"github.com/Netcracker/qubership-profiler-backend/libs/maintain"
	"github.com/Netcracker/qubership-profiler-backend/libs/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRegisterCollectSeries pins the metric-name contract: dashboards and the
// PrometheusRule alerts reference these names, so a rename must fail a test.
func TestRegisterCollectSeries(t *testing.T) {
	store, err := hotstore.Open(hotstore.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	reg := NewRegistry()
	RegisterCollect(reg, store, hotstore.NewUploader(store, nil))

	families, err := reg.Gather()
	require.NoError(t, err)
	names := make(map[string]bool, len(families))
	for _, mf := range families {
		names[mf.GetName()] = true
	}
	for _, want := range []string{
		"profiler_seal_rows_total",
		"profiler_seal_files_total",
		"profiler_seal_truncated_rows_total",
		"profiler_upload_uploaded_files_total",
		"profiler_upload_put_failures_total",
		"profiler_upload_quarantined_files_total",
		"profiler_janitor_partitions_dropped_total",
		"profiler_janitor_segments_evicted_total",
		"profiler_hotstore_segments_disk_bytes",
		"profiler_hotstore_segments_disk_budget_bytes",
		"profiler_hotstore_hot_window_lag_seconds",
		"profiler_hotstore_quarantine_objects",
		"profiler_hotstore_quarantine_oldest_age_seconds",
		"profiler_hotstore_evicted_segment_chunk_refs",
		// Focus V additions (finding №14): loop-error counters, queue/backlog
		// gauges, and the single-total quarantine gauge.
		"profiler_seal_loop_errors_total",
		"profiler_upload_loop_errors_total",
		"profiler_janitor_loop_errors_total",
		"profiler_store_pods_size",
		"profiler_seal_queue_depth",
		"profiler_upload_backlog",
		"profiler_upload_lag_seconds",
		"profiler_quarantine_size",
		// Focus B additions (№1, №2): the mem budget, the pending-upload
		// budget with its two gates, and the quarantine retest/cap counters.
		"profiler_hotstore_inram_bytes",
		"profiler_hotstore_mem_budget_bytes",
		"profiler_hotstore_pending_parquet_bytes",
		"profiler_hotstore_partitions_disk_bytes",
		"profiler_hotstore_pending_budget_bytes",
		"profiler_backpressure_seal_paused",
		"profiler_backpressure_ingest_paused",
		"profiler_upload_requeued_files_total",
		"profiler_janitor_quarantine_dropped_total",
		"profiler_janitor_dicts_unloaded_total",
		"profiler_janitor_chunk_indexes_released_total",
		// Focus C additions (№7, №8, §6.1 trigger 3): lost big values, skipped
		// poisoned buckets, and mem-pressure early seals.
		"profiler_seal_lost_big_values_total",
		"profiler_seal_skipped_buckets_total",
		"profiler_janitor_mem_pressure_seals_total",
		// Re-review cleanup (findings 4, 7): the WAL share of the ingest gate
		// and the janitor orphan sweep.
		"profiler_hotstore_wal_disk_bytes",
		"profiler_janitor_orphan_parquet_removed_total",
		// The near-empty fast-path purge (03 §3.9 step 18a).
		"profiler_janitor_wals_fast_purged_total",
		// Issue #955: PUT attempts, loop pass denominators, and WAL bytes read.
		"profiler_upload_put_attempts_total",
		"profiler_seal_passes_total",
		"profiler_upload_passes_total",
		"profiler_janitor_passes_total",
		"profiler_seal_wal_bytes_read_total",
	} {
		assert.True(t, names[want], "missing series %s", want)
	}
}

// TestRegisterCollectPutSeriesMaterialized pins that every object and
// failure reason exists at zero before the first PUT, so an alert over the
// ratio never waits for a series to appear mid-incident.
func TestRegisterCollectPutSeriesMaterialized(t *testing.T) {
	store, err := hotstore.Open(hotstore.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	reg := NewRegistry()
	RegisterCollect(reg, store, hotstore.NewUploader(store, nil))

	assert.Equal(t, map[string]float64{
		"profiler_upload_put_attempts_total{object=manifest}":                  0,
		"profiler_upload_put_attempts_total{object=parquet}":                   0,
		"profiler_upload_put_failures_total{object=manifest,reason=permanent}": 0,
		"profiler_upload_put_failures_total{object=manifest,reason=transient}": 0,
		"profiler_upload_put_failures_total{object=parquet,reason=permanent}":  0,
		"profiler_upload_put_failures_total{object=parquet,reason=transient}":  0,
	}, putSeries(gatherValues(t, reg)))
}

// putSeries keeps the PUT attempt and failure series of values.
func putSeries(values map[string]float64) map[string]float64 {
	out := map[string]float64{}
	for name, value := range values {
		if strings.HasPrefix(name, "profiler_upload_put_") {
			out[name] = value
		}
	}
	return out
}

// scriptedStore fails the PUTs of each object kind with the errors queued for
// it, one per call, and accepts every PUT after them.
type scriptedStore struct {
	parquet, manifest []error
}

func (s *scriptedStore) PutFile(context.Context, string, string) error  { return next(&s.parquet) }
func (s *scriptedStore) PutBytes(context.Context, string, []byte) error { return next(&s.manifest) }

func next(queue *[]error) error {
	if len(*queue) == 0 {
		return nil
	}
	err := (*queue)[0]
	*queue = (*queue)[1:]
	return err
}

// sealOneCall writes one call and seals it, so the next upload pass has one
// parquet body and one manifest to PUT.
func sealOneCall(t *testing.T, store *hotstore.Store) {
	t.Helper()
	pr, err := store.OpenPodRestart(hotstore.PodRestartKey{Namespace: "ns", Service: "svc", PodName: "pod", RestartTimeMs: 1_000})
	require.NoError(t, err)
	require.NoError(t, pr.AppendCall(1_700_000_000_000, data.Call{ThreadName: "main", Duration: 10, TraceFileIndex: 1}))
	sealed, err := store.SealDue(context.Background(), time.Now().UnixMilli())
	require.NoError(t, err)
	require.Positive(t, sealed, "SealDue files")
}

// TestRegisterCollectPutSeriesCarryCounters pins which series each PUT outcome
// moves. The counts differ, so a series that reads another kind or reason
// shows up.
func TestRegisterCollectPutSeriesCarryCounters(t *testing.T) {
	transient, permanent := errors.New("503"), &hotstore.PermanentUploadError{Err: errors.New("403")}
	for _, tc := range []struct {
		name  string
		store *scriptedStore
		want  map[string]float64
	}{
		{
			name:  "parquet retried four times, manifest rejected after two retries",
			store: &scriptedStore{parquet: []error{transient, transient, transient, transient}, manifest: []error{transient, transient, permanent}},
			want: map[string]float64{
				"profiler_upload_put_attempts_total{object=parquet}":                   5,
				"profiler_upload_put_attempts_total{object=manifest}":                  3,
				"profiler_upload_put_failures_total{object=parquet,reason=transient}":  4,
				"profiler_upload_put_failures_total{object=parquet,reason=permanent}":  0,
				"profiler_upload_put_failures_total{object=manifest,reason=transient}": 2,
				"profiler_upload_put_failures_total{object=manifest,reason=permanent}": 1,
			},
		},
		{
			name:  "parquet rejected at once",
			store: &scriptedStore{parquet: []error{permanent}},
			want: map[string]float64{
				"profiler_upload_put_attempts_total{object=parquet}":                   1,
				"profiler_upload_put_attempts_total{object=manifest}":                  0,
				"profiler_upload_put_failures_total{object=parquet,reason=transient}":  0,
				"profiler_upload_put_failures_total{object=parquet,reason=permanent}":  1,
				"profiler_upload_put_failures_total{object=manifest,reason=transient}": 0,
				"profiler_upload_put_failures_total{object=manifest,reason=permanent}": 0,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, err := hotstore.Open(hotstore.Config{DataDir: t.TempDir(), UploadRetryBaseDelay: time.Millisecond})
			require.NoError(t, err)
			defer func() { _ = store.Close() }()
			sealOneCall(t, store)
			uploader := hotstore.NewUploader(store, tc.store)
			_, err = uploader.Pass(context.Background())
			require.NoError(t, err)

			reg := NewRegistry()
			RegisterCollect(reg, store, uploader)
			values := gatherValues(t, reg)
			assert.Equal(t, tc.want, putSeries(values))
			assert.Equal(t, float64(store.SealCountersSnapshot().WalBytesRead), values["profiler_seal_wal_bytes_read_total"])
			assert.Positive(t, values["profiler_seal_wal_bytes_read_total"])
		})
	}
}

// TestRegisterCollectPassSeriesCarryCounters runs one loop at a time and pins
// that only the series of that loop moves.
func TestRegisterCollectPassSeriesCarryCounters(t *testing.T) {
	const seal, upload, janitor = "profiler_seal_passes_total", "profiler_upload_passes_total", "profiler_janitor_passes_total"
	for _, tc := range []struct {
		series string
		run    func(*hotstore.Store, *hotstore.Uploader) func(context.Context, time.Duration) error
	}{
		{seal, func(s *hotstore.Store, _ *hotstore.Uploader) func(context.Context, time.Duration) error {
			return s.RunSealLoop
		}},
		{upload, func(_ *hotstore.Store, u *hotstore.Uploader) func(context.Context, time.Duration) error { return u.Run }},
		{janitor, func(s *hotstore.Store, _ *hotstore.Uploader) func(context.Context, time.Duration) error {
			return s.RunJanitorLoop
		}},
	} {
		t.Run(tc.series, func(t *testing.T) {
			store, err := hotstore.Open(hotstore.Config{DataDir: t.TempDir()})
			require.NoError(t, err)
			defer func() { _ = store.Close() }()
			uploader := hotstore.NewUploader(store, &scriptedStore{})
			reg := NewRegistry()
			RegisterCollect(reg, store, uploader)

			ctx, cancel := context.WithCancel(context.Background())
			exited := make(chan struct{})
			go func() {
				defer close(exited)
				_ = tc.run(store, uploader)(ctx, time.Millisecond)
			}()
			defer func() {
				cancel()
				<-exited
			}()
			require.Eventually(t, func() bool {
				return store.SealPasses()+uploader.Passes()+store.JanitorPasses() >= 1
			}, 10*time.Second, time.Millisecond, "the loop counted no pass")

			values := gatherValues(t, reg)
			for _, series := range []string{seal, upload, janitor} {
				if series == tc.series {
					assert.Positive(t, values[series], series)
				} else {
					assert.Zero(t, values[series], series)
				}
			}
		})
	}
}

// TestRegisterIngestSeries pins the ingest metric names, including the
// re-review additions: refused bytes (finding 1, read by the
// ProfilerIngestRefused alert) and failed dictionary appends (finding 3).
func TestRegisterIngestSeries(t *testing.T) {
	store, err := hotstore.Open(hotstore.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	reg := NewRegistry()
	RegisterIngest(reg, ingest.NewListener(store))

	families, err := reg.Gather()
	require.NoError(t, err)
	names := make(map[string]bool, len(families))
	for _, mf := range families {
		names[mf.GetName()] = true
	}
	for _, want := range []string{
		"profiler_ingest_commands_total",
		"profiler_ingest_command_errors_total",
		"profiler_ingest_bytes_total",
		"profiler_ingest_decoder_errors_total",
		"profiler_ingest_refused_bytes_total",
		"profiler_ingest_dict_append_errors_total",
		"profiler_ingest_connects_total",
		"profiler_ingest_disconnects_total",
		"profiler_ingest_active_connections",
	} {
		assert.True(t, names[want], "missing series %s", want)
	}
}

// TestRegisterS3Series pins that the shared cdt_minio_* series land on a
// subcommand's own registry (finding №14): before this, they only registered
// on the Prometheus default registry, so no subcommand's /metrics exposed them.
func TestRegisterS3Series(t *testing.T) {
	reg := NewRegistry()
	s3.RegisterMetrics(reg)
	// A second call must be a no-op, not a panic: several MinioClients share one
	// process registry.
	s3.RegisterMetrics(reg)

	families, err := reg.Gather()
	require.NoError(t, err)
	names := make(map[string]bool, len(families))
	for _, mf := range families {
		names[mf.GetName()] = true
	}
	for _, want := range []string{
		"cdt_minio_operation_latency_seconds",
		"cdt_minio_operation_objects_count",
		"cdt_minio_operation_errors_count",
	} {
		assert.True(t, names[want], "missing series %s", want)
	}
}

// TestRegisterMaintainObserve pins that per-pass stats accumulate into the
// counters, including the labelled families.
func TestRegisterMaintainObserve(t *testing.T) {
	reg := NewRegistry()
	m := RegisterMaintain(reg)
	m.Observe(maintain.Stats{CompactedGroups: 2, TTLParquetDeleted: 3, SkippedUnsettled: 1})
	m.Observe(maintain.Stats{CompactedGroups: 1})

	families, err := reg.Gather()
	require.NoError(t, err)
	value := func(name string, labels map[string]string) float64 {
		for _, mf := range families {
			if mf.GetName() != name {
				continue
			}
		metric:
			for _, met := range mf.GetMetric() {
				for k, v := range labels {
					found := false
					for _, lp := range met.GetLabel() {
						if lp.GetName() == k && lp.GetValue() == v {
							found = true
						}
					}
					if !found {
						continue metric
					}
				}
				return met.GetCounter().GetValue()
			}
		}
		return -1
	}
	assert.EqualValues(t, 3, value("profiler_maintain_compacted_groups_total", nil))
	assert.EqualValues(t, 2, value("profiler_maintain_passes_total", nil))
	assert.EqualValues(t, 3, value("profiler_maintain_ttl_deleted_objects_total", map[string]string{"kind": "parquet"}))
	assert.EqualValues(t, 1, value("profiler_maintain_skipped_groups_total", map[string]string{"reason": "unsettled"}))
}
