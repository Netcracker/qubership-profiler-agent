package tcp

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/common"
	"github.com/Netcracker/qubership-profiler-agent/libs/wire/log"
	protocol "github.com/Netcracker/qubership-profiler-agent/libs/wire/protocol"
	"github.com/Netcracker/qubership-profiler-agent/libs/wire/server"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
)

// NewDiscarder returns the libs/wire server that serves discarded sessions.
// It runs the whole collector protocol with the collector's own deadlines,
// so the agent gets its version reply, its stream handles, and every ack,
// and stores nothing. Every byte it reads, the replayed handshake included,
// adds to the discarded bytes. rotationPeriod and rotationSize go to the
// agent in the INIT_STREAM_V2 reply; rotationPeriod is cut to whole
// milliseconds. The server's records go to logger at their own level.
func NewDiscarder(rotationPeriod time.Duration, rotationSize uint64, mp metric.MeterProvider,
	logger *zap.Logger) (*server.Service, error) {
	shared, err := telemetry.New(mp, Scope, string(rules.TCP))
	if err != nil {
		return nil, err
	}
	return server.PrepareServer(context.Background(), server.ConnectionOpts{
		Timeout:              server.DefaultAgentTimeout,
		RotationPeriod:       uint64(rotationPeriod.Milliseconds()),
		RequiredRotationSize: rotationSize,
		Logger:               zapLogger{logger},
	}, discardListener{shared}), nil
}

// discardListener is a server.Listener that keeps nothing and counts every
// byte read as discarded.
type discardListener struct{ shared *telemetry.Shared }

func (discardListener) RegisterPod(*server.ConnectedPod) error { return nil }

func (discardListener) AppendData(_ context.Context, _ *server.ConnectedPod, _ common.Uuid, chunk string) (int,
	error) {
	return len(chunk), nil
}

func (discardListener) RegisterStream(context.Context, *server.ConnectedPod, common.Uuid, string, int, int, int,
	uint64, uint64) error {
	return nil
}

func (discardListener) PodDisconnected(context.Context, *server.ConnectedPod)                   {}
func (discardListener) ReceivedCommand(context.Context, protocol.Command, time.Duration, error) {}
func (discardListener) Write(context.Context, int, time.Duration, error)                        {}
func (discardListener) PrintDebug(context.Context)                                              {}
func (discardListener) Close(context.Context)                                                   {}

func (l discardListener) Read(ctx context.Context, n int, _ time.Duration, _ error) {
	if n > 0 {
		l.shared.Discarded(ctx, int64(n))
	}
}

// zapLogger is the libs/wire log.Logger that writes to a zap logger, whose
// level decides which records pass. ERROR maps to Error, WARNING to Warn,
// INFO to Info, and every other level to Debug. Each record carries the
// namespace, service, and pod from the context.
type zapLogger struct{ l *zap.Logger }

func zapLevel(level log.Level) zapcore.Level {
	switch level {
	case log.ERROR:
		return zapcore.ErrorLevel
	case log.WARNING:
		return zapcore.WarnLevel
	case log.INFO:
		return zapcore.InfoLevel
	}
	return zapcore.DebugLevel
}

func (z zapLogger) Enabled(_ context.Context, level log.Level) bool {
	return z.l.Core().Enabled(zapLevel(level))
}

func (z zapLogger) Log(ctx context.Context, level log.Level, msg string) {
	ce := z.l.Check(zapLevel(level), msg)
	if ce == nil {
		return
	}
	if c, ok := log.ConnectionFrom(ctx); ok {
		ce.Write(zap.String("namespace", c.Namespace), zap.String("service", c.Service), zap.String("pod", c.Pod))
		return
	}
	ce.Write()
}
