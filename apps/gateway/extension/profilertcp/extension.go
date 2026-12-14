// Package profilertcp is the profiler_tcp Collector extension. It accepts
// profiler agent connections and, per source and by rules, relays each one
// to the upstream collector or discards it. internal/tcp holds the listener;
// this package wires it into the Collector.
package profilertcp

import (
	"context"
	"errors"
	"net"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/extension"
	"go.uber.org/zap"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/server"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/ruleswatch"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/tcp"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
)

var componentType = component.MustNewType("profiler_tcp")

// NewFactory returns the profiler_tcp extension factory.
func NewFactory() extension.Factory {
	return extension.NewFactory(componentType, func() component.Config { return createDefaultConfig() }, create,
		component.StabilityLevelDevelopment)
}

// create builds the discard server. It opens no socket and starts no
// goroutine; Start does both.
func create(_ context.Context, set extension.Settings, cfg component.Config) (extension.Extension, error) {
	c := cfg.(*Config)
	shared, err := telemetry.New(set.MeterProvider, tcp.Scope, string(rules.TCP))
	if err != nil {
		return nil, err
	}
	d := tcp.NewDiscarder(c.Discard.RotationPeriod, uint64(c.Discard.RequiredRotationSize), shared, set.Logger)
	return &tcpExtension{cfg: c, set: set, shared: shared, discarder: d}, nil
}

type tcpExtension struct {
	cfg       *Config
	set       extension.Settings
	shared    *telemetry.Shared
	discarder *server.Service
	watcher   *rules.Watcher
	srv       *tcp.Server
}

// Start loads the rules file, then binds the endpoint and serves it in the
// background. Only a bind failure or an unwatchable rules directory fails
// Start; a rules file that fails to load reports a recoverable error status.
func (e *tcpExtension) Start(_ context.Context, host component.Host) error {
	cfg, logger, shared := e.cfg, e.set.Logger, e.shared
	inline, err := rules.Inline(cfg.Rules, rules.TCP)
	if err != nil {
		return err
	}
	policy := rules.NewPolicy(cfg.Mode, inline, cfg.Upstream != "", func() {
		shared.PassthroughWithoutUpstream(context.Background())
	})
	srv, err := tcp.New(tcp.Config{
		Upstream:             cfg.Upstream,
		ConnectTimeout:       cfg.ConnectTimeout,
		HandshakeTimeout:     cfg.HandshakeTimeout,
		UpstreamReplyTimeout: cfg.UpstreamReplyTimeout,
		IdleTimeout:          cfg.IdleTimeout,
		UpstreamWriteTimeout: cfg.UpstreamWriteTimeout,
		HalfCloseTimeout:     cfg.HalfCloseTimeout,
		MaxConnections:       cfg.MaxConnections,
		CopyBufferSize:       int(cfg.CopyBufferSize),
	}, policy, e.discarder, shared, e.set.MeterProvider, logger)
	if err != nil {
		return err
	}
	if cfg.RulesFile != "" {
		// A connection lives as long as its pod, so a rules change must reach
		// the open sessions too.
		e.watcher, err = ruleswatch.Start(ruleswatch.Options{Path: cfg.RulesFile, Surface: rules.TCP, Policy: policy,
			Host: host, Logger: logger, Metrics: shared, AfterLoad: srv.Reevaluate})
		if err != nil {
			return err
		}
	}
	ln, err := net.Listen("tcp", cfg.Endpoint)
	if err != nil {
		if e.watcher != nil {
			err = errors.Join(err, e.watcher.Close())
			e.watcher = nil
		}
		return err
	}
	e.srv = srv
	go func() {
		if err := srv.Serve(ln); err != nil {
			logger.Error("Stopped accepting profiler agent connections", zap.Error(err))
		}
	}()
	logger.Info("Serving", zap.Stringer("endpoint", ln.Addr()), zap.String("mode", string(cfg.Mode)),
		zap.String("upstream", cfg.Upstream), zap.String("rules_file", cfg.RulesFile))
	return nil
}

// Shutdown closes the rules watcher, stops accepting, resets every session,
// and stops the discard server. It waits for all of them or for ctx.
func (e *tcpExtension) Shutdown(ctx context.Context) error {
	var err error
	if e.watcher != nil {
		err = e.watcher.Close()
	}
	if e.srv != nil {
		err = errors.Join(err, e.srv.Shutdown(ctx))
	}
	return err
}
