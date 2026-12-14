// Package profilerdumps is the profiler_dumps Collector extension: an HTTP
// listener for diagtools dump uploads that forwards each upload to the dump
// store or discards it, per rules. The request handling lives in
// internal/dumps; this package builds it from the Collector config and runs
// it in the extension lifecycle.
package profilerdumps

import (
	"context"
	"errors"
	"net"
	"net/http"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componentstatus"
	"go.opentelemetry.io/collector/extension"
	"go.uber.org/zap"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/dumps"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/ruleswatch"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
)

const scope = "github.com/Netcracker/qubership-profiler-agent/apps/gateway/extension/profilerdumps"

// NewFactory returns the factory of the profiler_dumps extension. Creating
// an extension opens no socket and starts no goroutine; Start does both.
func NewFactory() extension.Factory {
	return extension.NewFactory(
		component.MustNewType("profiler_dumps"),
		func() component.Config { return createDefaultConfig() },
		create,
		component.StabilityLevelDevelopment,
	)
}

type dumpsExtension struct {
	cfg     *Config
	logger  *zap.Logger
	policy  *rules.Policy
	metrics *telemetry.Shared
	srv     *dumps.Server

	ln      net.Listener
	watcher *rules.Watcher
	served  chan struct{} // closed when the serve goroutine returns
}

func create(_ context.Context, set extension.Settings, c component.Config) (extension.Extension, error) {
	cfg := c.(*Config)
	inline, err := rules.Inline(cfg.Rules, rules.Dumps)
	if err != nil {
		return nil, err
	}
	shared, err := telemetry.New(set.MeterProvider, scope, string(rules.Dumps))
	if err != nil {
		return nil, err
	}
	upstream := cfg.upstreamURL()
	policy := rules.NewPolicy(cfg.Mode, inline, upstream != nil,
		func() { shared.PassthroughWithoutUpstream(context.Background()) })
	srv, err := dumps.New(dumps.Config{
		Upstream:              upstream,
		PathPrefix:            cfg.PathPrefix,
		AllowedMethods:        cfg.AllowedMethods,
		StaticPathPrefixes:    cfg.StaticPathPrefixes,
		ConnectTimeout:        cfg.ConnectTimeout,
		ReadHeaderTimeout:     cfg.ReadHeaderTimeout,
		IdleTimeout:           cfg.IdleTimeout,
		ResponseHeaderTimeout: cfg.ResponseHeaderTimeout,
		SlotWaitTimeout:       cfg.SlotWaitTimeout,
		DrainTimeout:          cfg.DrainTimeout,
		MaxBodySize:           cfg.MaxBodySize,
		MaxBodySizePerType:    cfg.MaxBodySizePerType,
		MaxConcurrentUploads:  cfg.MaxConcurrentUploads,
		Policy:                policy,
		Metrics:               shared,
		MeterProvider:         set.MeterProvider,
		Scope:                 scope,
		Logger:                set.Logger,
	})
	if err != nil {
		return nil, err
	}
	return &dumpsExtension{cfg: cfg, logger: set.Logger, policy: policy, metrics: shared, srv: srv}, nil
}

// Start loads the rules file, then binds the endpoint, then serves on a
// goroutine. A failed rules load does not fail Start; a failed bind does. A
// serve failure after the bind is logged and reported as a permanent error,
// which leaves the rest of the Collector running.
func (e *dumpsExtension) Start(_ context.Context, host component.Host) error {
	if e.cfg.RulesFile != "" {
		w, err := ruleswatch.Start(ruleswatch.Options{
			Path: e.cfg.RulesFile, Surface: rules.Dumps, Policy: e.policy,
			Host: host, Logger: e.logger, Metrics: e.metrics,
		})
		if err != nil {
			return err
		}
		e.watcher = w
	}
	ln, err := net.Listen("tcp", e.cfg.Endpoint)
	if err != nil {
		return errors.Join(err, e.closeWatcher())
	}
	e.ln = ln
	e.served = make(chan struct{})
	go func() {
		defer close(e.served)
		if err := e.srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			e.logger.Error("The dumps listener stopped serving", zap.Error(err))
			componentstatus.ReportStatus(host, componentstatus.NewPermanentErrorEvent(err))
		}
	}()
	upstream := ""
	if u := e.cfg.upstreamURL(); u != nil {
		upstream = u.Redacted()
	}
	e.logger.Info("Serving", zap.String("endpoint", ln.Addr().String()), zap.String("mode", string(e.cfg.Mode)),
		zap.String("upstream", upstream), zap.String("rules_file", e.cfg.RulesFile))
	return nil
}

// Shutdown drains active uploads for up to drain_timeout, closes the
// connections that remain, and stops watching the rules file. It returns the
// joined error of the drain, the close, and the watcher.
func (e *dumpsExtension) Shutdown(ctx context.Context) error {
	err := e.srv.Shutdown(ctx)
	if e.served != nil {
		<-e.served
	}
	return errors.Join(err, e.closeWatcher())
}

func (e *dumpsExtension) closeWatcher() error {
	if e.watcher == nil {
		return nil
	}
	return e.watcher.Close()
}
