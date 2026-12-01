package tcp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	wireio "github.com/Netcracker/qubership-profiler-agent/libs/wire/io"
	protocol "github.com/Netcracker/qubership-profiler-agent/libs/wire/protocol"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
)

// state is the position of a session in its state machine. Its name is the
// value of the state metric label.
type state uint8

const (
	admission state = iota
	handshake
	dial
	upstreamReply
	relay
	halfClose
	discard
)

var stateNames = [...]string{"admission", "handshake", "dial", "upstream_reply", "relay", "half_close", "discard"}

func (st state) String() string { return stateNames[st] }

// Reasons a session ends, the values of the reason metric label.
const (
	reasonRefused        = "refused"
	reasonBadHandshake   = "bad_handshake"
	reasonExpired        = "expired"
	reasonDialFailed     = "dial_failed"
	reasonUpstreamClosed = "upstream_closed"
	reasonUpstreamError  = "upstream_error"
	reasonAgentSilent    = "agent_silent"
	reasonAgentError     = "agent_error"
	reasonAgentClosed    = "agent_closed"
	reasonReload         = "reload"
	reasonShutdown       = "shutdown"
	reasonDiscardEnded   = "discard_ended"
)

// Reasons and States list the values of the reason and state labels.
var (
	Reasons = []string{reasonRefused, reasonBadHandshake, reasonExpired, reasonDialFailed, reasonUpstreamClosed,
		reasonUpstreamError, reasonAgentSilent, reasonAgentError, reasonAgentClosed, reasonReload, reasonShutdown,
		reasonDiscardEnded}
	States = stateNames[:]
)

// ending is how a session ends.
type ending struct {
	reason string
	// fin closes the agent leg with a FIN instead of a reset.
	fin bool
	// upstreamError adds one upstream error.
	upstreamError bool
	// zeroBytes marks a bad handshake from an agent that sent nothing.
	zeroBytes bool
	err       error
}

// session is one agent connection and, in passthrough, its upstream leg.
type session struct {
	srv    *Server
	agent  net.Conn
	start  time.Time
	ctx    context.Context
	cancel context.CancelFunc

	// progress is the time of the last completed read or write on either
	// leg, and agentSent the time of the last byte read from the agent. Both
	// are offsets from start, so they use the monotonic clock.
	progress, agentSent atomic.Int64
	// upWriteStart and agentWriteStart are the start of the pending write to
	// that leg, as an offset from start, or -1 while no write is pending.
	upWriteStart, agentWriteStart atomic.Int64
	// replied is set by the first byte read from the upstream.
	replied   atomic.Bool
	forwarded atomic.Int64

	// mu guards the fields below and serializes the close claim.
	mu      sync.Mutex
	state   state
	entered time.Duration
	closed  bool
	// timer is the session watchdog. It runs expire.
	timer *time.Timer
	up    net.Conn
	hs    protocol.Handshake
	id    rules.Identity
	mode  rules.Mode
	// activeMode is the mode attribute the session was counted active with,
	// nil until it was counted.
	activeMode metric.MeasurementOption
}

func newSession(s *Server, c net.Conn) *session {
	ss := &session{srv: s, agent: c, start: time.Now(), state: handshake}
	ss.ctx, ss.cancel = context.WithCancel(context.Background())
	ss.upWriteStart.Store(-1)
	ss.agentWriteStart.Store(-1)
	ss.mu.Lock()
	ss.timer = time.AfterFunc(s.cfg.HandshakeTimeout, ss.expire)
	ss.mu.Unlock()
	return ss
}

func (ss *session) now() time.Duration { return time.Since(ss.start) }

// end is the close claim. Under the session lock, the first caller that
// finds the session open gets the ending from decide, records it, and closes
// both legs. decide runs with the current state and may decline to end the
// session by returning false. Later callers return without effect.
func (ss *session) end(decide func(st state) (ending, bool)) {
	ss.mu.Lock()
	if ss.closed {
		ss.mu.Unlock()
		return
	}
	st := ss.state
	e, ok := decide(st)
	if !ok {
		ss.mu.Unlock()
		return
	}
	ss.closed = true
	ss.timer.Stop()
	ss.cancel()
	// The record comes before the close, so a peer that sees the close also
	// sees the counters. discard_ended is the exception: ServeConn has already
	// closed the agent socket when the record runs.
	ss.record(st, e)
	if ss.up != nil {
		_ = ss.up.Close()
	}
	if e.fin {
		_ = ss.agent.Close()
	} else {
		reset(ss.agent)
	}
	ss.mu.Unlock()
	if ss.srv.onEnd != nil {
		ss.srv.onEnd(e.reason)
	}
}

func (ss *session) endWith(e ending) {
	ss.end(func(state) (ending, bool) { return e, true })
}

// record releases the slot, counts the end, and logs it. The caller holds mu.
func (ss *session) record(st state, e ending) {
	s := ss.srv
	<-s.sem
	ctx := context.Background()
	s.closed.Add(ctx, 1, metric.WithAttributes(
		attribute.String("reason", e.reason), attribute.String("state", st.String())))
	if ss.activeMode != nil {
		s.active.Add(ctx, -1, ss.activeMode)
	}
	if e.upstreamError {
		s.shared.UpstreamError(ctx)
	}

	level := zapcore.DebugLevel
	fields := []zap.Field{zap.String("reason", e.reason), zap.Stringer("state", st),
		zap.Stringer("remote", ss.agent.RemoteAddr())}
	switch e.reason {
	case reasonBadHandshake:
		if !e.zeroBytes {
			n, ok := s.handshakeLog.allow()
			if !ok {
				return
			}
			level = zapcore.InfoLevel
			fields = append(fields, zap.Int("count", n))
		}
	case reasonExpired:
		level = zapcore.InfoLevel
		if e.upstreamError {
			level = zapcore.WarnLevel
		}
	case reasonDialFailed, reasonUpstreamClosed, reasonUpstreamError:
		level = zapcore.WarnLevel
	case reasonReload:
		level = zapcore.InfoLevel
	}
	ce := s.logger.Check(level, "Agent connection ended")
	if ce == nil {
		return
	}
	if st > handshake {
		fields = append(fields, zap.String("namespace", ss.hs.Namespace), zap.String("service", ss.hs.Service),
			zap.String("pod", ss.hs.Pod), zap.Int64("bytes", ss.forwarded.Load()))
	}
	if e.err != nil {
		fields = append(fields, zap.Error(e.err))
	}
	ce.Write(fields...)
}

// enter moves the session to st and arms the watchdog with its budget. The
// caller holds mu.
func (ss *session) enter(st state) {
	ss.state, ss.entered = st, ss.now()
	cfg := &ss.srv.cfg
	switch st {
	case dial:
		ss.timer.Reset(cfg.ConnectTimeout)
	case upstreamReply:
		ss.timer.Reset(cfg.UpstreamReplyTimeout)
	case relay:
		ss.timer.Reset(min(cfg.IdleTimeout, cfg.UpstreamWriteTimeout))
	case halfClose:
		ss.timer.Reset(cfg.HalfCloseTimeout)
	default:
		ss.timer.Stop()
	}
}

// expire runs when the watchdog fires. A budget that has not run out re-arms
// the timer; one that has ends the session with reason expired.
//
// In relay a pending write expires its budget after the write started,
// whatever the other leg does: the upstream_write_timeout for a write to the
// upstream, and the idle_timeout for a write to the agent. With no write
// pending, the idle_timeout runs from the last progress. A write starts after
// the timer was armed, and its budget is at least the shorter of the two, so
// re-arming at most the shorter budget ahead never fires late.
func (ss *session) expire() {
	ss.end(func(st state) (ending, bool) {
		cfg := &ss.srv.cfg
		var due, step time.Duration
		upstreamErr := true
		switch st {
		case handshake:
			due, upstreamErr = ss.entered+cfg.HandshakeTimeout, false
		case dial:
			due = ss.entered + cfg.ConnectTimeout
		case upstreamReply:
			due = ss.entered + cfg.UpstreamReplyTimeout
		case halfClose:
			due = ss.entered + cfg.HalfCloseTimeout
		case relay:
			const none = time.Duration(math.MaxInt64)
			upDue, agentDue := none, none
			if s := ss.upWriteStart.Load(); s >= 0 {
				upDue = time.Duration(s) + cfg.UpstreamWriteTimeout
			}
			if s := ss.agentWriteStart.Load(); s >= 0 {
				agentDue = time.Duration(s) + cfg.IdleTimeout
			}
			switch {
			case agentDue < upDue:
				// The agent stopped reading; the upstream is not to blame.
				due, upstreamErr = agentDue, false
			case upDue < none:
				due = upDue
			default:
				due = time.Duration(ss.progress.Load()) + cfg.IdleTimeout
			}
			step = min(cfg.IdleTimeout, cfg.UpstreamWriteTimeout)
		default:
			return ending{}, false
		}
		if now := ss.now(); now < due {
			d := due - now
			if step > 0 {
				d = min(d, step)
			}
			ss.timer.Reset(d)
			return ending{}, false
		}
		return ending{reason: reasonExpired, upstreamError: upstreamErr}, true
	})
}

// run serves one session from its handshake to its end.
func (s *Server) run(ss *session) {
	defer s.wg.Done()
	defer func() {
		s.mu.Lock()
		delete(s.sessions, ss)
		s.mu.Unlock()
	}()

	// The replay buffer receives every byte read from the socket, the
	// reader's read-ahead included, so the replay followed by the socket is
	// the agent's stream.
	var replay bytes.Buffer
	h, err := protocol.ReadHandshake(ss.ctx, wireio.PrepareTcpReader(io.TeeReader(ss.agent, &replay)))
	if err != nil {
		e := ending{reason: reasonBadHandshake, zeroBytes: replay.Len() == 0, err: err}
		if ne := net.Error(nil); errors.As(err, &ne) {
			e = ending{reason: reasonAgentError, err: err}
		}
		ss.endWith(e)
		return
	}
	mode, ok := ss.decide(h)
	if !ok {
		return
	}
	if s.logger.Core().Enabled(zapcore.DebugLevel) {
		s.logger.Debug("Agent connected", zap.String("namespace", h.Namespace), zap.String("service", h.Service),
			zap.String("pod", h.Pod), zap.String("mode", string(mode)))
	}
	if mode == rules.Discard {
		s.discarder.ServeConn(context.Background(), &replayConn{Conn: ss.agent,
			r: io.MultiReader(bytes.NewReader(replay.Bytes()), ss.agent)})
		ss.endWith(ending{reason: reasonDiscardEnded, fin: true})
		return
	}
	s.passthrough(ss, replay.Bytes())
}

// decide evaluates the rules for the handshake and leaves the handshake
// state, in one step under the session lock, so a concurrent rules reload
// either sees the session decided or has already swapped the rules this
// evaluation reads. It reports false when the session has already ended.
func (ss *session) decide(h protocol.Handshake) (rules.Mode, bool) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.closed {
		return "", false
	}
	now := int64(ss.now())
	ss.progress.Store(now)
	ss.agentSent.Store(now)
	ss.hs = h
	ss.id = rules.Identity{Namespace: rules.Some(h.Namespace), Service: rules.Some(h.Service), Pod: rules.PodOf(h.Pod)}
	ss.mode = ss.srv.policy.Eval(ss.id)
	if ss.mode == rules.Discard {
		ss.count(ss.srv.discardMode)
		ss.enter(discard)
	} else {
		ss.enter(dial)
	}
	return ss.mode, true
}

// count counts the session as started and active. The caller holds mu.
func (ss *session) count(mode metric.MeasurementOption) {
	ctx := context.Background()
	ss.srv.total.Add(ctx, 1, mode)
	ss.srv.active.Add(ctx, 1, mode)
	ss.activeMode = mode
}

// passthrough dials the upstream, replays the handshake to it, and copies
// both directions until the session ends.
func (s *Server) passthrough(ss *session, replay []byte) {
	up, err := s.dial(ss.ctx, "tcp", s.cfg.Upstream)
	if err != nil {
		ss.endWith(ending{reason: reasonDialFailed, upstreamError: true, err: err})
		return
	}
	ss.mu.Lock()
	if ss.closed {
		// The session ended during the dial; the upstream never sees the replay.
		ss.mu.Unlock()
		_ = up.Close()
		return
	}
	ss.up = up
	ss.count(s.passthroughMode)
	ss.enter(upstreamReply)
	ss.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		ss.agentToUpstream(up, replay)
	}()
	ss.upstreamToAgent(up)
	<-done
}

func (ss *session) agentToUpstream(up net.Conn, replay []byte) {
	w := &legWriter{ss: ss, c: up, writeStart: &ss.upWriteStart, forward: true}
	if _, err := w.Write(replay); err != nil {
		ss.upstreamEnded(err)
		return
	}
	r := &legReader{ss: ss, c: ss.agent, agent: true}
	err := ss.srv.copy(w, r)
	switch {
	case r.err != nil:
		ss.endWith(ending{reason: reasonAgentError, err: r.err})
	case err != nil:
		ss.upstreamEnded(err)
	default:
		ss.agentEOF(up)
	}
}

func (ss *session) upstreamToAgent(up net.Conn) {
	w := &legWriter{ss: ss, c: ss.agent, writeStart: &ss.agentWriteStart}
	r := &legReader{ss: ss, c: up}
	err := ss.srv.copy(w, r)
	if w.err != nil {
		ss.endWith(ending{reason: reasonAgentError, err: w.err})
		return
	}
	ss.upstreamEnded(err)
}

// agentEOF half-closes the upstream leg after the agent finished sending.
// The state changes first, so an upstream that closes in answer finds the
// session in half_close.
func (ss *session) agentEOF(up net.Conn) {
	ss.mu.Lock()
	if ss.closed {
		ss.mu.Unlock()
		return
	}
	ss.enter(halfClose)
	ss.mu.Unlock()
	if err := up.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
		ss.upstreamEnded(err)
	}
}

// upstreamEnded ends the session after the upstream leg ended, with a nil
// err for a clean EOF. An upstream EOF after the agent's own EOF ends the
// session cleanly. In relay, an agent that sent nothing for agentSilence had
// abandoned the session, so the agent is blamed.
func (ss *session) upstreamEnded(err error) {
	ss.end(func(st state) (ending, bool) {
		switch {
		case st == halfClose && err == nil:
			return ending{reason: reasonAgentClosed, fin: true}, true
		case st == relay && ss.now()-time.Duration(ss.agentSent.Load()) >= ss.srv.agentSilence:
			return ending{reason: reasonAgentSilent, err: err}, true
		case err == nil:
			return ending{reason: reasonUpstreamClosed, upstreamError: true}, true
		}
		return ending{reason: reasonUpstreamError, upstreamError: true, err: err}, true
	})
}

// enterRelay leaves upstream_reply after the first upstream byte.
func (ss *session) enterRelay() {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if !ss.closed && ss.state == upstreamReply {
		ss.enter(relay)
	}
}

// copy copies src to dst through a pooled buffer of copy_buffer_size. dst
// and src hide the WriterTo and ReaderFrom of net.TCPConn, which would make
// io.CopyBuffer ignore the buffer.
func (s *Server) copy(dst *legWriter, src *legReader) error {
	buf := s.bufs.Get().(*[]byte)
	defer s.bufs.Put(buf)
	_, err := io.CopyBuffer(dst, src, *buf)
	return err
}

// legReader reads one leg and records progress. err keeps the read error,
// io.EOF excluded.
type legReader struct {
	ss    *session
	c     net.Conn
	agent bool
	err   error
}

func (r *legReader) Read(p []byte) (int, error) {
	n, err := r.c.Read(p)
	if n > 0 {
		now := int64(r.ss.now())
		r.ss.progress.Store(now)
		if r.agent {
			r.ss.agentSent.Store(now)
		} else if !r.ss.replied.Swap(true) {
			r.ss.enterRelay()
		}
	}
	if err != nil && err != io.EOF {
		r.err = err
	}
	return n, err
}

// legWriter writes one leg, stores the start of the write in writeStart while
// it blocks, and records progress. forward counts the bytes as forwarded
// upstream. err keeps the write error.
type legWriter struct {
	ss         *session
	c          net.Conn
	writeStart *atomic.Int64
	forward    bool
	err        error
}

func (w *legWriter) Write(p []byte) (int, error) {
	w.writeStart.Store(int64(w.ss.now()))
	n, err := w.c.Write(p)
	// Progress is stored first, so expire never sees no pending write and a
	// stale progress time.
	w.ss.progress.Store(int64(w.ss.now()))
	w.writeStart.Store(-1)
	if w.forward && n > 0 {
		w.ss.forwarded.Add(int64(n))
		w.ss.srv.shared.Forwarded(context.Background(), int64(n))
	}
	w.err = err
	return n, err
}

// replayConn returns the bytes read during the handshake before the rest of
// the socket.
type replayConn struct {
	net.Conn
	r io.Reader
}

func (c *replayConn) Read(p []byte) (int, error) { return c.r.Read(p) }
