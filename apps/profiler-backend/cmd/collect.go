package cmd

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/log"
	"github.com/Netcracker/qubership-profiler-agent/libs/wire/server"
	appenv "github.com/Netcracker/qubership-profiler-backend/apps/profiler-backend/pkg/envconfig"
	"github.com/Netcracker/qubership-profiler-backend/apps/profiler-backend/pkg/health"
	"github.com/Netcracker/qubership-profiler-backend/apps/profiler-backend/pkg/metrics"
	"github.com/Netcracker/qubership-profiler-backend/libs/collector"
	"github.com/Netcracker/qubership-profiler-backend/libs/collector/hotread"
	"github.com/Netcracker/qubership-profiler-backend/libs/collector/hotstore"
	"github.com/Netcracker/qubership-profiler-backend/libs/s3"
	"github.com/oklog/run"
	pkgerrors "github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/cobra"
)

// recoveryProgressInterval is how often the RECOVERY readiness details and
// the INFO log report what recovery is doing.
const recoveryProgressInterval = 10 * time.Second

var collectCmd = &cobra.Command{
	Use:          "collect",
	Short:        "Run the collector write path: agent TCP, seal and upload loops, /internal/v1",
	RunE:         runCollect,
	SilenceUsage: true,
}

func init() {
	rootCmd.AddCommand(collectCmd)
}

func runCollect(cmd *cobra.Command, _ []string) error {
	ctx := cmd.Context()
	cfg, err := appenv.ParseCollect()
	if err != nil {
		return err
	}
	ctx, err = log.SetLevelString(ctx, cfg.LogLevel)
	if err != nil {
		return err
	}

	// Bind the internal port before any heavy lifting so probes read
	// LOADING/RECOVERY instead of connection-refused (03-lifecycle.md §2);
	// the agent TCP listener stays down until recovery finishes. /metrics
	// rides the same port outside the gate, so a scrape works mid-recovery.
	gate := health.NewGate("/internal/v1")
	reg := metrics.NewRegistry()
	// The cdt_minio_* series register on the Prometheus default registry inside
	// s3.NewClient; expose them on this subcommand's own registry too, or a
	// scrape of /metrics would never see them.
	s3.RegisterMetrics(reg)
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.InternalAPIPort))
	if err != nil {
		return pkgerrors.Wrap(err, "bind internal API")
	}
	internal := &http.Server{Handler: metrics.Mux(reg, gate, cfg.PprofEnabled)}
	serveErr := make(chan error, 1)
	go func() { serveErr <- internal.Serve(ln) }()

	fatal := func(stage string, err error) error {
		gate.Set(health.StateFatal, stage+": "+err.Error())
		_ = internal.Close()
		return pkgerrors.Wrap(err, stage)
	}

	gate.Set(health.StateLoading, "connecting to S3")
	s3params, err := cfg.S3.Params()
	if err != nil {
		return fatal("resolve S3 credentials", err)
	}
	mc, err := s3.NewClientWithRetry(ctx, s3params, s3.RetryConfig{}, func(attempt int, delay time.Duration, retryErr error) {
		gate.Set(health.StateLoading, fmt.Sprintf("connecting to S3 (attempt %d failed, retrying in %v)", attempt, delay))
		s3.LogRetry(ctx, "connect to S3")(attempt, delay, retryErr)
	})
	if err != nil {
		return fatal("connect to S3", err)
	}

	replica := cfg.Replica
	if replica == "" {
		replica = os.Getenv("HOSTNAME") // the pod name under k8s (04 §3.2)
	}

	svc, err := recoverCollector(ctx, reg, gate, recoveryProgressInterval, collector.Options{
		Store: hotstore.Config{
			DataDir:               cfg.DataDir,
			TimeBucket:            cfg.TimeBucket,
			TimeBucketGrace:       cfg.TimeBucketGrace,
			DictFsyncRecords:      cfg.DictFsyncRecords,
			DictFsyncInterval:     cfg.DictFsyncInterval,
			DurationThresholds:    cfg.DurationThresholds,
			Replica:               replica,
			SealCheckInterval:     cfg.SealCheckInterval,
			SealConcurrency:       cfg.SealConcurrency,
			UploadCheckInterval:   cfg.UploadCheckInterval,
			JanitorCheckInterval:  cfg.JanitorCheckInterval,
			HotRetention:          cfg.HotRetention,
			ChunksStagingMaxBytes: int64(cfg.ChunksStagingMaxBytes),
			WalPurgeGrace:         cfg.WalPurgeGrace,
			WalPurgeFastMaxBytes:  int64(cfg.WalPurgeFastMaxBytes),
			MemBudgetBytes:        int64(cfg.MemBudget),
			PendingUploadMaxBytes: int64(cfg.PendingUploadMaxBytes),

			QuarantineRetestInterval: cfg.QuarantineRetestInterval,
			QuarantineMaxAge:         time.Duration(cfg.QuarantineMaxAge),
			QuarantineMaxBytes:       int64(cfg.QuarantineMaxBytes),
			UploadConcurrency:        cfg.UploadConcurrency,
			UploadPutTimeout:         cfg.UploadPutTimeout,
		},
		Server: server.ConnectionOpts{
			ProtocolPort:         cfg.AgentPort,
			Timeout:              server.DefaultAgentTimeout,
			RequiredRotationSize: uint64(cfg.SegmentRotationSize),
		},
		ObjectStore: collector.NewS3ObjectStore(mc, cfg.S3.PathPrefix),
	})
	if err != nil {
		return fatal("recover the hot store", err)
	}

	metrics.RegisterCollect(reg, svc.Store(), svc.Uploader())
	metrics.RegisterIngest(reg, svc.Ingest())
	gate.Mount(hotread.New(svc.Store()).Handler())
	gate.Set(health.StateReady, "")
	log.Info(ctx, "collector ready: agent :%d, internal API :%d, data dir %s",
		cfg.AgentPort, cfg.InternalAPIPort, cfg.DataDir)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var gr run.Group
	gr.Add(func() error {
		return svc.Run(runCtx)
	}, func(error) {
		gate.Set(health.StateTerminating, "finalizing pod-restarts")
		cancel()
	})
	gr.Add(func() error {
		select {
		case err := <-serveErr:
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		case <-runCtx.Done():
			return nil
		}
	}, func(error) {
		shCtx, shCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shCancel()
		_ = internal.Shutdown(shCtx)
	})
	gr.Add(signalActor(runCtx, gate, cfg.ShutdownDrainGrace))
	return gr.Run()
}

// recoverCollector builds the collector service, which recovers the hot store,
// with the gate in RECOVERY. While recovery runs, reg serves the
// profiler_recovery_* series and the gate details carry the progress, refreshed
// every progressInterval. The caller moves the gate on.
func recoverCollector(ctx context.Context, reg prometheus.Registerer, gate *health.Gate, progressInterval time.Duration, opts collector.Options) (*collector.Service, error) {
	recovery := &hotstore.RecoveryStats{}
	opts.Store.Recovery = recovery
	metrics.RegisterRecovery(reg, recovery, opts.Store.DataDir)
	gate.Set(health.StateRecovery, recovery.Progress())
	stopProgress := gate.TrackProgress(ctx, health.StateRecovery, progressInterval, recovery.Progress)
	svc, err := collector.New(ctx, opts)
	stopProgress()
	if err != nil {
		return nil, err
	}
	log.Info(ctx, "recovery: %d pod-restarts found, %d quarantined, %d orphan parquet files removed, %d pending parquet files lost (their calls re-seal), %d index rows dropped past a torn calls.wal, %d index rows dropped with quarantined pod-restarts",
		recovery.PodRestartsFound.Load(), recovery.QuarantinedPodRestarts.Load(), recovery.OrphanParquetRemoved.Load(),
		recovery.LostPendingParquet.Load(), recovery.DroppedIndexRowsTornTail.Load(), recovery.DroppedIndexRowsQuarantine.Load())
	return svc, nil
}
