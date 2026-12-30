package metrics

import (
	"context"
	"time"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/log"
	"github.com/Netcracker/qubership-profiler-backend/libs/collector/hotstore"
	"github.com/Netcracker/qubership-profiler-backend/libs/collector/ingest"
	"github.com/prometheus/client_golang/prometheus"
)

// truncatedReasons materializes every truncated_reason series up front so
// dashboards see a stable zero instead of a series that appears mid-incident.
var truncatedReasons = []string{
	hotstore.TruncDictMiss,
	hotstore.TruncDiskBudget,
	hotstore.TruncIdleTimeout,
	hotstore.TruncMemPressure,
}

// RegisterCollect wires the collect-process series over the store and
// uploader snapshots. Everything reads a cheap snapshot at scrape time — no
// collector holds a store lock across I/O. uploader may be nil (no object
// store composed); its series are simply absent then.
func RegisterCollect(reg prometheus.Registerer, store *hotstore.Store, uploader *hotstore.Uploader) {
	counter := func(subsystem, name, help string, value func() int64, labels prometheus.Labels) {
		reg.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: subsystem, Name: name, Help: help, ConstLabels: labels,
		}, func() float64 { return float64(value()) }))
	}
	gauge := func(subsystem, name, help string, value func() float64, labels prometheus.Labels) {
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: subsystem, Name: name, Help: help, ConstLabels: labels,
		}, value))
	}

	counter("seal", "rows_total", "Calls sealed into parquet rows (01 §6.5).",
		func() int64 { return store.SealCountersSnapshot().Rows }, nil)
	counter("seal", "files_total", "Parquet files produced by seal passes.",
		func() int64 { return store.SealCountersSnapshot().Files }, nil)
	counter("seal", "loop_errors_total",
		"Failed seal passes (the loop logged and retried on the next tick). A sustained rate means sealing is wedged.",
		func() int64 { return store.SealLoopErrors() }, nil)
	counter("seal", "lost_big_values_total",
		"Big-parameter values a seal could not resolve because their value segment was evicted or torn (№7); each loss truncates its row with disk_budget.",
		func() int64 { return store.SealCountersSnapshot().LostBigValues }, nil)
	counter("seal", "skipped_buckets_total",
		"Pod-restart buckets a seal pass skipped after a failure (№8). Retried every pass; a sustained rate marks a poisoned bucket.",
		func() int64 { return store.SealSkippedBuckets() }, nil)
	for _, reason := range truncatedReasons {
		reason := reason
		counter("seal", "truncated_rows_total",
			"Rows sealed with trace_blob = NULL, by truncated_reason (01 §5.2).",
			func() int64 { return store.SealCountersSnapshot().Truncated[reason] },
			prometheus.Labels{"reason": reason})
	}

	if uploader != nil {
		upload := func(name, help string, value func(hotstore.UploadStats) int64) {
			counter("upload", name, help,
				func() int64 { return value(uploader.CountersSnapshot()) }, nil)
		}
		upload("uploaded_files_total", "Parquet files confirmed in S3 (01 §6.2).",
			func(s hotstore.UploadStats) int64 { return s.UploadedFiles })
		upload("put_failures_total", "Failed S3 PUT attempts, transient or permanent — the upload-failure alert reads this rate.",
			func(s hotstore.UploadStats) int64 { return s.FailedPuts })
		upload("retried_puts_total", "PUT attempts a retry followed (in-pass backoff, 01 §6.2).",
			func(s hotstore.UploadStats) int64 { return s.RetriedPuts })
		upload("quarantined_files_total", "Parquet files moved to upload-failed/ on a permanent rejection (01 §8).",
			func(s hotstore.UploadStats) int64 { return s.QuarantinedFiles })
		upload("quarantined_objects_total", "Manifest bodies parked under upload-failed/ (01 §8).",
			func(s hotstore.UploadStats) int64 { return s.QuarantinedObjects })
		upload("manifest_puts_total", "pods/v1 manifest upserts (01 §3.6).",
			func(s hotstore.UploadStats) int64 { return s.ManifestPuts })
		upload("swept_segments_total", "Refcount-0 segments unlinked by the post-upload sweep (03 §3.7 step 14).",
			func(s hotstore.UploadStats) int64 { return s.SegmentsDeleted })
		upload("requeued_files_total", "Quarantined parquet files re-queued by the slow re-test (№2).",
			func(s hotstore.UploadStats) int64 { return s.RequeuedFiles })
		counter("upload", "loop_errors_total",
			"Failed upload passes (whole-pass failures the loop retried), distinct from per-file put_failures_total.",
			func() int64 { return uploader.LoopErrors() }, nil)
	}

	janitor := func(name, help string, value func(hotstore.JanitorStats) int64) {
		counter("janitor", name, help,
			func() int64 { return value(store.JanitorCountersSnapshot()) }, nil)
	}
	janitor("parquet_deleted_total", "Aged local parquet files deleted past hot retention (01 §6.3).",
		func(s hotstore.JanitorStats) int64 { return s.ParquetDeleted })
	janitor("partitions_dropped_total", "Call-index partitions dropped from the hot tier (02 §4.2).",
		func(s hotstore.JanitorStats) int64 { return s.PartitionsDropped })
	janitor("wals_purged_total", "Pod-restarts whose WAL files were purged (03 §3.9 step 18).",
		func(s hotstore.JanitorStats) int64 { return s.WalsPurged })
	janitor("wals_fast_purged_total",
		"The wals_purged_total subset purged by the near-empty fast path (03 §3.9): freed after the grace without waiting for the partition drop.",
		func(s hotstore.JanitorStats) int64 { return s.WalsFastPurged })
	janitor("segments_evicted_total", "Segments evicted under the disk budget (01 §4.6).",
		func(s hotstore.JanitorStats) int64 { return s.SegmentsEvicted })
	janitor("evicted_bytes_total", "Bytes freed by disk-budget evictions.",
		func(s hotstore.JanitorStats) int64 { return s.EvictedBytes })
	janitor("quarantine_dropped_total",
		"Quarantined parquet files dropped by the age/size cap (№2) — bounded, logged data loss that unpins the WAL purge.",
		func(s hotstore.JanitorStats) int64 { return s.QuarantineDropped })
	janitor("dicts_unloaded_total",
		"Closed pod-restarts whose dictionary maps the mem budget unloaded (№1); they reload from the WAL on demand.",
		func(s hotstore.JanitorStats) int64 { return s.DictionariesUnloaded })
	janitor("chunk_indexes_released_total",
		"Fully-sealed closed pod-restarts whose chunk index the mem budget released (№1); hot trace reads fall through to cold.",
		func(s hotstore.JanitorStats) int64 { return s.ChunkIndexesReleased })
	janitor("mem_pressure_seals_total",
		"Pod-restart buckets early-sealed by the mem budget (01 §6.1 trigger 3) to unpin their chunk indexes.",
		func(s hotstore.JanitorStats) int64 { return s.MemPressureSeals })
	janitor("orphan_parquet_removed_total",
		"Sealed parquet files with no catalog row (a crash between the seal rename and its commit) removed by the janitor sweep; their rows re-seal from the watermark.",
		func(s hotstore.JanitorStats) int64 { return s.OrphanParquetRemoved })
	counter("janitor", "loop_errors_total",
		"Failed janitor passes (the loop logged and retried on the next tick). A sustained rate means retention/eviction is wedged.",
		func() int64 { return store.JanitorLoopErrors() }, nil)
	// Without the janitor loop no pass ever runs, and a constant 0 would keep
	// ProfilerJanitorStalled firing.
	if store.Config().JanitorCheckInterval > 0 {
		gauge("janitor", "last_success_timestamp_seconds",
			"Unix time of the last janitor pass that completed every step; 0 until the first one. Absent when PROFILER_JANITOR_CHECK_INTERVAL is 0. A later pass that failed partway may have refreshed some of the janitor gauges since.",
			func() float64 { return float64(store.JanitorLastSuccessMs()) / 1000 }, nil)
	}
	gauge("backpressure", "last_refresh_timestamp_seconds",
		"Unix time of the last completed backpressure refresh; 0 until the first one. The gauges measured \"as of the last backpressure refresh\" date from it.",
		func() float64 { return float64(store.BackpressureLastRefreshMs()) / 1000 }, nil)

	gauge("hotstore", "segments_disk_bytes",
		"On-disk bytes of the hot-store segment files, as of the last janitor pass that measured it.",
		func() float64 { bytes, _ := store.SegmentsDiskUsage(); return float64(bytes) }, nil)
	gauge("hotstore", "segments_disk_budget_bytes",
		"Configured segment disk budget (PROFILER_CHUNKS_STAGING_MAX_BYTES).",
		func() float64 { _, budget := store.SegmentsDiskUsage(); return float64(budget) }, nil)
	gauge("hotstore", "evicted_segment_chunk_refs",
		"In-RAM chunk-index entries pointing at evicted segments (risk B-3), as of the last janitor pass that measured it.",
		func() float64 { return float64(store.EvictedChunkRefs()) }, nil)
	gauge("hotstore", "inram_bytes",
		"In-RAM pod-restart state (dictionaries, chunk indexes, pause mirrors), as of the last janitor mem-budget step (№1).",
		func() float64 { bytes, _ := store.MemUsage(); return float64(bytes) }, nil)
	gauge("hotstore", "mem_budget_bytes",
		"Configured in-RAM budget (PROFILER_MEM_BUDGET).",
		func() float64 { _, budget := store.MemUsage(); return float64(budget) }, nil)
	gauge("hotstore", "pending_parquet_bytes",
		"Sealed parquet bytes not confirmed in S3 (pending + quarantined), as of the last backpressure refresh (№2); see profiler_backpressure_last_refresh_timestamp_seconds for its age.",
		func() float64 { parquet, _, _ := store.PendingUploadUsage(); return float64(parquet) }, nil)
	gauge("hotstore", "partitions_disk_bytes",
		"On-disk bytes of the live call-index partitions, as of the last backpressure refresh (№2); see profiler_backpressure_last_refresh_timestamp_seconds for its age.",
		func() float64 { _, partitions, _ := store.PendingUploadUsage(); return float64(partitions) }, nil)
	gauge("hotstore", "wal_disk_bytes",
		"WAL bytes of the tracked pod-restarts, as of the last backpressure refresh — the third component of the ingest gate (finding 4); see profiler_backpressure_last_refresh_timestamp_seconds for its age.",
		func() float64 { return float64(store.WalBytes()) }, nil)
	gauge("hotstore", "pending_budget_bytes",
		"Configured pending-upload budget (PROFILER_PENDING_UPLOAD_MAX_BYTES): sealing pauses once pending parquet reaches half of it, ingest once the whole backlog (parquet + partitions + WALs) reaches it.",
		func() float64 { _, _, budget := store.PendingUploadUsage(); return float64(budget) }, nil)
	gauge("backpressure", "seal_paused",
		"1 while the seal loop is paused by the pending-upload budget (№2).",
		func() float64 { return boolGauge(store.SealPaused()) }, nil)
	gauge("backpressure", "ingest_paused",
		"1 while ingest refuses agent data with ACK_ERROR under the pending-upload budget (№2). The agent drops the refused window and reconnects — see ingest_refused_bytes_total.",
		func() float64 { return boolGauge(store.IngestPaused()) }, nil)

	gauge("store", "pods_size",
		"Pod-restarts the hot store tracks in RAM. The mem budget (№1) bounds each entry's footprint; the entry itself lives until the WAL purge, so sustained growth past the purge horizon still signals a leak.",
		func() float64 { return float64(store.PodsSize()) }, nil)

	gauge("seal", "queue_depth",
		"Pod-restart buckets waiting to be sealed, as of the last SealDue pass. Grows while backpressure pauses sealing (№2).",
		func() float64 { return float64(store.SealQueueDepth()) }, nil)

	reg.MustRegister(&quarantineCollector{store: store})
	reg.MustRegister(&backlogCollector{store: store})
	reg.MustRegister(&hotWindowCollector{store: store})
}

func boolGauge(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// RegisterIngest wires the agent-ingest counters (№21) onto the same registry.
// Every value reads an atomic snapshot at scrape time — no lock is held. These
// replace the no-op metric stubs the ingest listener carried before.
func RegisterIngest(reg prometheus.Registerer, listener *ingest.Listener) {
	if listener == nil {
		return
	}
	counter := func(name, help string, value func(ingest.IngestStats) int64) {
		reg.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "ingest", Name: name, Help: help,
		}, func() float64 { return float64(value(listener.IngestStatsSnapshot())) }))
	}
	counter("commands_total", "Agent commands dispatched to the ingest listener.",
		func(s ingest.IngestStats) int64 { return int64(s.CommandsReceived) })
	counter("command_errors_total", "Agent commands the listener failed (unknown command, decode error, pre-handshake data).",
		func(s ingest.IngestStats) int64 { return int64(s.CommandErrors) })
	counter("bytes_total", "RCV_DATA payload bytes routed into stream files.",
		func(s ingest.IngestStats) int64 { return int64(s.BytesRead) })
	counter("decoder_errors_total", "Streams a decoder rejected as malformed or gzip-wrapped; the agent resends from scratch (06 §6).",
		func(s ingest.IngestStats) int64 { return int64(s.DecoderErrors) })
	counter("refused_bytes_total",
		"RCV_DATA payload bytes refused with ACK_ERROR by the backpressure gate before writing (№2, finding 1). The agent drops the refused window and reconnects, so a non-zero rate is data loss happening now — the ProfilerIngestRefused alert reads this.",
		func(s ingest.IngestStats) int64 { return int64(s.RefusedBytes) })
	counter("dict_append_errors_total",
		"Dictionary words whose WAL append failed (finding 3); each failure also fails its stream so the agent re-sends the dictionary with resetRequired.",
		func(s ingest.IngestStats) int64 { return int64(s.DictAppendErrors) })
	counter("connects_total",
		"Agent connections that completed the handshake and registered a pod-restart (load-testing plan §6.4).",
		func(s ingest.IngestStats) int64 { return int64(s.ConnectsTotal) })
	counter("disconnects_total",
		"Registered agent connections that ended, shutdown included; connections dropped before the handshake move neither this nor connects_total.",
		func(s ingest.IngestStats) int64 { return int64(s.DisconnectsTotal) })
	reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: namespace, Subsystem: "ingest", Name: "active_connections",
		Help: "Registered agent connections currently held (connects_total − disconnects_total); the RAM-per-connection denominator of the T3 ceiling runs.",
	}, func() float64 { return float64(listener.IngestStatsSnapshot().ActiveConnections) }))
}

// backlogCollector emits the upload-backlog gauges from ONE UploadBacklog read
// per scrape (a single COUNT/MIN query), instead of one query per series.
type backlogCollector struct {
	store *hotstore.Store
}

var (
	uploadBacklogDesc = prometheus.NewDesc(
		namespace+"_upload_backlog",
		"Sealed parquet files still owed to S3 (uploaded_at IS NULL, not quarantined). Sustained growth means the upload loop cannot keep up.",
		nil, nil)
	uploadLagDesc = prometheus.NewDesc(
		namespace+"_upload_lag_seconds",
		"Age of the oldest pending upload (now - sealed_at); 0 when the queue is empty.",
		nil, nil)
)

func (c *backlogCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- uploadBacklogDesc
	ch <- uploadLagDesc
}

func (c *backlogCollector) Collect(ch chan<- prometheus.Metric) {
	count, oldestSealedMs, err := c.store.UploadBacklog()
	if err != nil {
		// Emit nothing rather than a fake zero: an absent series marks a broken
		// read, a zero would silently clear a backlog alert.
		log.Error(context.Background(), err, "metrics: cannot read upload backlog")
		return
	}
	ch <- prometheus.MustNewConstMetric(uploadBacklogDesc, prometheus.GaugeValue, float64(count))
	lag := 0.0
	if oldestSealedMs != nil {
		lag = time.Since(time.UnixMilli(*oldestSealedMs)).Seconds()
	}
	ch <- prometheus.MustNewConstMetric(uploadLagDesc, prometheus.GaugeValue, lag)
}

// quarantineCollector emits the four stuck-quarantine gauges from ONE
// QuarantineStats read per scrape (two SQLite queries), instead of one read
// per series.
type quarantineCollector struct {
	store *hotstore.Store
}

var (
	quarantineObjectsDesc = prometheus.NewDesc(
		namespace+"_hotstore_quarantine_objects",
		"Objects stuck in quarantine awaiting a human: parquet files under upload-failed/ (01 §8). Shrinks only on manual intervention.",
		[]string{"kind"}, nil)
	quarantineAgeDesc = prometheus.NewDesc(
		namespace+"_hotstore_quarantine_oldest_age_seconds",
		"Age of the oldest quarantined object of each kind; 0 when the kind is empty.",
		[]string{"kind"}, nil)
	quarantineSizeDesc = prometheus.NewDesc(
		namespace+"_quarantine_size",
		"Total objects stuck in quarantine. A single non-zero alerting signal over the per-kind breakdown.",
		nil, nil)
)

func (c *quarantineCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- quarantineObjectsDesc
	ch <- quarantineAgeDesc
	ch <- quarantineSizeDesc
}

func (c *quarantineCollector) Collect(ch chan<- prometheus.Metric) {
	stats, err := c.store.QuarantineStats()
	if err != nil {
		// Emit nothing rather than a fake zero: an absent series marks a broken
		// read, a zero would silently clear the stuck-quarantine alert.
		log.Error(context.Background(), err, "metrics: cannot read quarantine stats")
		return
	}
	age := func(oldestMs *int64) float64 {
		if oldestMs == nil {
			return 0
		}
		return time.Since(time.UnixMilli(*oldestMs)).Seconds()
	}
	ch <- prometheus.MustNewConstMetric(quarantineObjectsDesc, prometheus.GaugeValue,
		float64(stats.ParquetCount), "parquet")
	ch <- prometheus.MustNewConstMetric(quarantineAgeDesc, prometheus.GaugeValue,
		age(stats.ParquetOldestMs), "parquet")
	ch <- prometheus.MustNewConstMetric(quarantineSizeDesc, prometheus.GaugeValue,
		float64(stats.ParquetCount))
}

// hotWindowCollector emits hot_window_lag_seconds, or nothing when the hot
// index cannot be read.
type hotWindowCollector struct {
	store *hotstore.Store
}

var hotWindowLagDesc = prometheus.NewDesc(
	namespace+"_hotstore_hot_window_lag_seconds",
	"Age of the oldest row still in the hot index (now - hot_window_oldest_ms); 0 with an empty hot window. Sustained growth past hot retention means the hot→cold handoff is stuck. Absent when the hot index cannot be read.",
	nil, nil)

func (c *hotWindowCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- hotWindowLagDesc
}

func (c *hotWindowCollector) Collect(ch chan<- prometheus.Metric) {
	oldest, ok, err := c.store.HotWindowOldestMs()
	if err != nil {
		// A zero would read as an empty hot window. ProfilerHotWindowLagHigh is
		// silent for an absent series too. ProfilerJanitorStalled reports a
		// failure that also fails the janitor pass, such as an unreadable
		// catalog or partition file; any other one is only logged here.
		log.Error(context.Background(), err, "metrics: cannot read hot window")
		return
	}
	lag := 0.0
	if ok {
		lag = time.Since(time.UnixMilli(oldest)).Seconds()
	}
	ch <- prometheus.MustNewConstMetric(hotWindowLagDesc, prometheus.GaugeValue, lag)
}
