// Package tcp is the profiler agent listener. It reads the handshake of each
// agent connection, decides the mode from the rules, and then either relays
// the connection to the upstream collector or hands it to a discard server.
// It imports nothing from the Collector.
//
// Every end the gateway causes resets the agent leg, except the end of an
// established discard session and an agent that finished first while the
// upstream ended cleanly. A FIN makes the agent wait out its 30-second read
// timeout; a reset makes it retry after its 10-second restart interval.
package tcp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
)

// Scope is the instrumentation scope of the metrics, the import path of the
// extension that runs the listener.
const Scope = "github.com/Netcracker/qubership-profiler-agent/apps/gateway/extension/profilertcp"

// Metric names of the families only this surface reports.
const (
	ConnectionsActive = "profiler_gateway_connections_active"
	ConnectionsTotal  = "profiler_gateway_connections_total"
	ConnectionsClosed = "profiler_gateway_connections_closed_total"
)

// agentReadTimeout is the Java agent's socket read timeout. An upstream that
// ends a relaying session after the agent sent nothing for this long ended a
// session the agent had already abandoned.
const agentReadTimeout = 30 * time.Second

// Config holds the parsed listener settings.
type Config struct {
	// Upstream is the collector's host:port, empty when the surface has none.
	Upstream string
	// ConnectTimeout bounds the dial state.
	ConnectTimeout time.Duration
	// HandshakeTimeout bounds the handshake state.
	HandshakeTimeout time.Duration
	// UpstreamReplyTimeout bounds the upstream_reply state, from the replay
	// of the handshake to the first upstream byte.
	UpstreamReplyTimeout time.Duration
	// IdleTimeout bounds a write to the agent in the relay state from its
	// start, and the relay state without progress while no write is pending.
	IdleTimeout time.Duration
	// UpstreamWriteTimeout bounds a write to the upstream in the relay state
	// from its start.
	UpstreamWriteTimeout time.Duration
	// HalfCloseTimeout bounds the half_close state, from the agent's EOF to
	// the upstream's.
	HalfCloseTimeout time.Duration
	// MaxConnections is the number of sessions open at once. A connection
	// over it is reset on accept.
	MaxConnections int
	// CopyBufferSize is the size of the buffer each copy direction uses.
	CopyBufferSize int
}

// Discarder serves the sessions the rules discard. *server.Service from
// libs/wire implements it.
type Discarder interface {
	// ServeConn serves c, which delivers the agent's stream from its first
	// byte, and closes c before it returns.
	ServeConn(ctx context.Context, c net.Conn)
	// Stop ends every connection ServeConn serves and waits for them.
	Stop()
}

// Server accepts agent connections and runs one session for each.
type Server struct {
	cfg       Config
	policy    *rules.Policy
	discarder Discarder
	logger    *zap.Logger

	shared                       *telemetry.Shared
	active                       metric.Int64UpDownCounter
	total, closed                metric.Int64Counter
	passthroughMode, discardMode metric.MeasurementOption

	// sem holds one token per open session.
	sem  chan struct{}
	bufs sync.Pool

	// dial opens the upstream leg. It has no timeout of its own: the session
	// watchdog cancels its context.
	dial func(ctx context.Context, network, address string) (net.Conn, error)
	// agentSilence is the agent silence after which an upstream end in relay
	// is blamed on the agent.
	agentSilence time.Duration
	// onEnd, when set, runs after a session's close claim with its reason.
	onEnd func(reason string)

	handshakeLog limiter

	mu       sync.Mutex
	ln       net.Listener
	shutdown bool
	done     chan struct{}
	sessions map[*session]struct{}
	wg       sync.WaitGroup
}

// New returns a server that has not started accepting. discarder is
// required, because a rules file loaded later can discard any session.
func New(cfg Config, policy *rules.Policy, discarder Discarder, mp metric.MeterProvider,
	logger *zap.Logger) (*Server, error) {
	switch {
	case policy == nil || discarder == nil:
		return nil, errors.New("tcp: the policy and the discarder are required")
	case policy.HasUpstream() != (cfg.Upstream != ""):
		return nil, errors.New("tcp: the policy and the config disagree on whether there is an upstream")
	case cfg.MaxConnections <= 0 || cfg.CopyBufferSize <= 0:
		return nil, fmt.Errorf("tcp: max connections %d and copy buffer size %d must be positive",
			cfg.MaxConnections, cfg.CopyBufferSize)
	}
	shared, err := telemetry.New(mp, Scope, string(rules.TCP))
	if err != nil {
		return nil, err
	}
	m := mp.Meter(Scope)
	var errs [3]error
	s := &Server{
		cfg:             cfg,
		policy:          policy,
		discarder:       discarder,
		logger:          logger,
		shared:          shared,
		passthroughMode: metric.WithAttributeSet(attribute.NewSet(attribute.String("mode", string(rules.Passthrough)))),
		discardMode:     metric.WithAttributeSet(attribute.NewSet(attribute.String("mode", string(rules.Discard)))),
		sem:             make(chan struct{}, cfg.MaxConnections),
		dial:            (&net.Dialer{}).DialContext,
		agentSilence:    agentReadTimeout,
		done:            make(chan struct{}),
		sessions:        map[*session]struct{}{},
	}
	s.active, errs[0] = m.Int64UpDownCounter(ConnectionsActive, metric.WithDescription(
		"Agent sessions open now, by mode."))
	s.total, errs[1] = m.Int64Counter(ConnectionsTotal, metric.WithDescription(
		"Agent sessions started, by mode. A discard session starts after a valid handshake, a passthrough "+
			"session after a successful dial."))
	s.closed, errs[2] = m.Int64Counter(ConnectionsClosed, metric.WithDescription(
		"Agent connections ended, by reason and by the state they ended in."))
	if err := errors.Join(errs[:]...); err != nil {
		return nil, err
	}
	// Both series exist from the start, so a dashboard shows 0 rather than no data.
	s.active.Add(context.Background(), 0, s.passthroughMode)
	s.active.Add(context.Background(), 0, s.discardMode)
	s.bufs.New = func() any {
		b := make([]byte, cfg.CopyBufferSize)
		return &b
	}
	return s, nil
}

// Serve accepts connections on l until Shutdown closes it, and then returns
// nil. It retries every other accept error with a backoff, and returns an
// error only when l was closed by someone else.
func (s *Server) Serve(l net.Listener) error {
	s.mu.Lock()
	if s.shutdown {
		s.mu.Unlock()
		return l.Close()
	}
	s.ln = l
	s.mu.Unlock()

	var (
		backoff  time.Duration
		failures int
		failLog  limiter
	)
	for {
		c, err := l.Accept()
		if err != nil {
			if s.isShutdown() {
				return nil
			}
			if errors.Is(err, net.ErrClosed) {
				return err
			}
			failures++
			if n, ok := failLog.allow(); ok {
				s.logger.Warn("Accept failed; retrying with a backoff", zap.Error(err), zap.Int("failures", n))
			}
			backoff = min(max(2*backoff, 5*time.Millisecond), time.Second)
			select {
			case <-time.After(backoff):
			case <-s.done:
				return nil
			}
			continue
		}
		if failures > 0 {
			s.logger.Info("Accept recovered", zap.Int("failures", failures))
			failures, backoff = 0, 0
			failLog.reset()
		}
		s.admit(c)
	}
}

func (s *Server) isShutdown() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.shutdown
}

// admit takes a slot for c and starts its session, or resets c when every
// slot is taken.
func (s *Server) admit(c net.Conn) {
	select {
	case s.sem <- struct{}{}:
	default:
		s.closedOnAccept(c, reasonRefused)
		s.logger.Debug("Reset an agent connection over max_connections",
			zap.Stringer("remote", c.RemoteAddr()), zap.Int("max_connections", s.cfg.MaxConnections))
		return
	}
	// The shutdown check comes before newSession arms the watchdog, so an
	// expiry never releases the slot this branch releases.
	s.mu.Lock()
	if s.shutdown {
		s.mu.Unlock()
		<-s.sem
		s.closedOnAccept(c, reasonShutdown)
		return
	}
	ss := newSession(s, c)
	s.sessions[ss] = struct{}{}
	s.wg.Add(1)
	s.mu.Unlock()
	go s.run(ss)
}

func (s *Server) closedOnAccept(c net.Conn, reason string) {
	s.closed.Add(context.Background(), 1, metric.WithAttributes(
		attribute.String("reason", reason), attribute.String("state", admission.String())))
	reset(c)
	if s.onEnd != nil {
		s.onEnd(reason)
	}
}

// Shutdown stops accepting, resets every session, stops the discarder, and
// waits for all of them or for ctx. It returns the listener close error,
// joined with the context error when ctx ends first.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	var err error
	if !s.shutdown {
		s.shutdown = true
		close(s.done)
		if s.ln != nil {
			err = s.ln.Close()
		}
	}
	s.mu.Unlock()

	for _, ss := range s.tracked() {
		ss.endWith(ending{reason: reasonShutdown})
	}
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		s.discarder.Stop()
		close(done)
	}()
	select {
	case <-done:
		return err
	case <-ctx.Done():
		return errors.Join(err, ctx.Err())
	}
}

// Reevaluate evaluates the current rules for every session that has left
// the handshake state and resets, with reason reload, each one whose mode
// differs from the mode it runs in. The agent then reconnects into the new
// mode. A session still in the handshake state reads the current rules
// when it leaves that state. Without an upstream every session is
// discarded, so nothing changes.
func (s *Server) Reevaluate() {
	if !s.policy.HasUpstream() {
		return
	}
	for _, ss := range s.tracked() {
		ss.end(func(st state) (ending, bool) {
			return ending{reason: reasonReload}, st != handshake && s.policy.Eval(ss.id) != ss.mode
		})
	}
}

// tracked returns the sessions open now.
func (s *Server) tracked() []*session {
	s.mu.Lock()
	defer s.mu.Unlock()
	sessions := make([]*session, 0, len(s.sessions))
	for ss := range s.sessions {
		sessions = append(sessions, ss)
	}
	return sessions
}

// limiter lets one event through per minute and counts the rest.
type limiter struct {
	mu   sync.Mutex
	last time.Time
	n    int
}

// allow counts one event. It reports whether to log it and, if so, the
// number of events since the previous record, this one included.
func (l *limiter) allow() (int, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.n++
	now := time.Now()
	if !l.last.IsZero() && now.Sub(l.last) < time.Minute {
		return 0, false
	}
	n := l.n
	l.n, l.last = 0, now
	return n, true
}

// reset forgets the previous record, so the next event is logged.
func (l *limiter) reset() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.n, l.last = 0, time.Time{}
}

// reset closes c with a TCP reset instead of a FIN.
func reset(c net.Conn) {
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetLinger(0)
	}
	_ = c.Close()
}
