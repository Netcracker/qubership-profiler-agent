package log

import (
	"context"
	"fmt"
)

// Logger receives log records from a component whose host owns the log
// level. The caller checks Enabled before it formats a record and passes the
// formatted message to Log. ctx carries the connection fields that
// WithConnection stores. Implementations must be safe for concurrent use.
type Logger interface {
	Enabled(ctx context.Context, level Level) bool
	Log(ctx context.Context, level Level, msg string)
}

// Stdout is the Logger that writes to standard output with the level stored
// in the context by SetLevel, the same way the package-level functions do.
var Stdout Logger = stdoutLogger{}

type stdoutLogger struct{}

func (stdoutLogger) Enabled(ctx context.Context, level Level) bool {
	switch level {
	case ERROR:
		return IsErrorEnabled(ctx)
	case WARNING:
		return IsWarningEnabled(ctx)
	case INFO:
		return IsInfoEnabled(ctx)
	case DEBUG:
		return IsDebugEnabled(ctx)
	case TRACE:
		return IsTraceEnabled(ctx)
	default:
		return IsExtraTraceEnabled(ctx)
	}
}

// Log writes msg with the caller two frames above it as the source: the
// frame that called the component's own logging helper.
func (stdoutLogger) Log(ctx context.Context, level Level, msg string) {
	fmt.Printf(header(ctx, 3, level, "%s"), msg)
}

// Connection holds the identity an agent sends in its handshake.
type Connection struct {
	Namespace, Service, Pod string
}

const connectionKey = ctxKeyType("connection")

// WithConnection returns a context that carries the agent's identity for the
// records logged under it.
func WithConnection(ctx context.Context, c Connection) context.Context {
	return context.WithValue(ctx, connectionKey, c)
}

// ConnectionFrom returns the identity stored by WithConnection.
func ConnectionFrom(ctx context.Context) (Connection, bool) {
	c, ok := ctx.Value(connectionKey).(Connection)
	return c, ok
}
