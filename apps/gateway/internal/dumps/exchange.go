package dumps

import (
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptrace"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
)

var errStopped = errors.New("the gateway stopped forwarding the upload")

// leg is the timer state of one leg of an exchange. The timer runs only
// while the exchange waits on that leg.
type leg struct {
	timer    *time.Timer
	phase    string
	deadline time.Time
	running  bool
}

// exchange is one upload or static download. Its mutex guards the record
// and both legs; the watchdog is the pair of leg timers.
type exchange struct {
	s       *Server
	req     *http.Request
	rc      *http.ResponseController
	headers time.Duration // budget of the response_headers phase
	ctx     context.Context
	cancel  context.CancelFunc
	pr      *io.PipeReader // nil when the request has no body to forward

	mu               sync.Mutex
	rec              record
	client, upstream leg
	pumpBlocked      bool // bytes or EOF wait in the pipe for the transport
	finished         bool // finish froze the record; only the respond timer acts
	done             bool
}

func (s *Server) newExchange(w http.ResponseWriter, r *http.Request, headers time.Duration) *exchange {
	x := &exchange{s: s, req: r, rc: http.NewResponseController(w), headers: headers}
	x.ctx, x.cancel = context.WithCancel(r.Context())
	return x
}

// arm starts or re-arms the timer of l for phase. The caller holds mu.
func (x *exchange) arm(l *leg, phase string, d time.Duration) {
	if l == &x.upstream && (x.rec.stopped || x.rec.upstreamFault != "") {
		return
	}
	l.phase, l.deadline, l.running = phase, time.Now().Add(d), true
	if l.timer == nil {
		l.timer = time.AfterFunc(d, func() { x.expire(l) })
	} else {
		l.timer.Reset(d)
	}
}

// disarm stops the timer of l and keeps its phase. The caller holds mu.
func (x *exchange) disarm(l *leg) {
	l.running = false
	if l.timer != nil {
		l.timer.Stop()
	}
}

// expire runs when the timer of l fires. A timer re-armed or stopped since
// it was scheduled does nothing.
func (x *exchange) expire(l *leg) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.done || !l.running || time.Now().Before(l.deadline) {
		return
	}
	l.running = false
	if l == &x.client {
		// Unblock a pending client read or answer write.
		now := time.Now()
		_ = x.rc.SetReadDeadline(now)
		_ = x.rc.SetWriteDeadline(now)
		if !x.finished && x.rec.clientFault == "" {
			x.rec.clientFault = l.phase
			x.stopLocked()
		}
		return
	}
	if !x.finished {
		x.faultLocked(l.phase)
	}
}

// stopLocked ends the upstream leg for a reason the gateway caused, so no
// later upstream error counts as a fault.
func (x *exchange) stopLocked() {
	x.rec.stopped = true
	x.closeUpstreamLocked()
}

// faultLocked records an upstream failure in phase and ends the upstream
// leg. An error after the gateway stopped the leg is not a fault, and an
// error after the client left is a client fault.
func (x *exchange) faultLocked(phase string) {
	if x.rec.stopped || x.rec.upstreamFault != "" {
		return
	}
	if x.req.Context().Err() != nil {
		x.rec.clientFault = x.client.phase
		if x.rec.clientFault == "" {
			x.rec.clientFault = phaseRespond
		}
		x.stopLocked()
		return
	}
	x.rec.upstreamFault = phase
	x.closeUpstreamLocked()
}

func (x *exchange) closeUpstreamLocked() {
	x.disarm(&x.upstream)
	if x.pr != nil {
		_ = x.pr.CloseWithError(errStopped)
	}
	x.cancel()
}

// gotConn moves the upstream leg out of the dial phase.
func (x *exchange) gotConn(httptrace.GotConnInfo) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.upstream.phase != phaseDial || x.rec.stopped || x.rec.upstreamFault != "" {
		return
	}
	switch {
	case x.rec.handedOver:
		x.arm(&x.upstream, phaseResponseHeaders, x.headers)
	case x.pumpBlocked:
		x.arm(&x.upstream, phaseRequestBody, x.s.cfg.IdleTimeout)
	default:
		x.upstream.phase = phaseRequestBody
		x.disarm(&x.upstream)
	}
}

// upload runs the request flow of an upload, then finishes it.
func (s *Server) upload(w http.ResponseWriter, r *http.Request) {
	x := s.newExchange(w, r, s.cfg.ResponseHeaderTimeout)
	id, typ := identify(r.URL.Path, s.cfg.PathPrefix)
	limit, capKey := int64(s.cfg.MaxBodySize), "max_body_size"
	if v, ok := s.cfg.MaxBodySizePerType[typ]; ok {
		limit, capKey = int64(v), "max_body_size_per_type["+typ+"]"
	}
	x.rec.method, x.rec.dumpType, x.rec.id, x.rec.capKey = r.Method, typ, id, capKey

	d := dropNone
	switch {
	case s.cfg.Policy.Eval(id) == rules.Discard:
		d = dropRule
	case s.cfg.Upstream == nil:
		d = dropNoUpstream
	case r.Method == http.MethodDelete:
		s.forward(x, r, math.MaxInt64)
	case r.ContentLength > limit:
		d = dropCapDeclared
	case !s.acquire(r.Context()):
		if r.Context().Err() != nil {
			x.mu.Lock()
			x.rec.clientFault = phaseSlotWait
			x.mu.Unlock()
			break
		}
		d = dropConcurrency
	default:
		func() {
			defer s.release()
			s.forward(x, r, limit)
		}()
	}
	x.mu.Lock()
	x.rec.drop = d
	x.mu.Unlock()
	if d != dropNone && (d != dropConcurrency || typ != "hprof") {
		x.pump(r.Body, nil, limit)
	}
	x.finish(w)
}

// acquire takes a slot, waiting up to SlotWaitTimeout without reading the
// client. The wait also ends when ctx ends.
func (s *Server) acquire(ctx context.Context) bool {
	select {
	case s.slots <- struct{}{}:
	default:
		if s.cfg.SlotWaitTimeout <= 0 {
			return false
		}
		t := time.NewTimer(s.cfg.SlotWaitTimeout)
		defer t.Stop()
		select {
		case s.slots <- struct{}{}:
		case <-t.C:
			return false
		case <-ctx.Done():
			return false
		}
	}
	s.inFlight.Add(context.Background(), 1)
	return true
}

func (s *Server) release() {
	s.inFlight.Add(context.Background(), -1)
	<-s.slots
}

// forward sends the upload to the upstream: the pump feeds the client body
// through a pipe, and the round trip runs on this goroutine. It returns when
// both legs have ended.
func (s *Server) forward(x *exchange, r *http.Request, limit int64) {
	var body io.ReadCloser = http.NoBody
	var pw *io.PipeWriter
	if r.ContentLength != 0 {
		x.pr, pw = io.Pipe()
		body = pipeBody{x}
	} else {
		x.rec.handedOver = true
	}
	ctx := httptrace.WithClientTrace(x.ctx, &httptrace.ClientTrace{GotConn: x.gotConn})
	out, err := http.NewRequestWithContext(ctx, r.Method, s.target(r.URL), body)
	done := make(chan struct{})
	go func() {
		defer close(done)
		x.pump(r.Body, pw, limit)
	}()
	if err != nil {
		x.mu.Lock()
		x.faultLocked(phaseDial)
		x.mu.Unlock()
	} else {
		if r.ContentLength > 0 {
			out.ContentLength = r.ContentLength
		}
		out.Header = cleanHeader(r.Header, "Expect")
		if _, ok := out.Header["User-Agent"]; !ok {
			out.Header.Set("User-Agent", "") // keep net/http from adding its own
		}
		x.roundTrip(out)
	}
	<-done
}

// pipeBody is the request body the transport reads. It counts forwarded
// bytes, re-arms the upstream timer on progress, and marks the hand-over at
// EOF.
type pipeBody struct{ x *exchange }

func (b pipeBody) Read(p []byte) (int, error) {
	x := b.x
	n, err := x.pr.Read(p)
	x.mu.Lock()
	defer x.mu.Unlock()
	x.rec.forwarded += int64(n)
	if n > 0 && x.pumpBlocked && x.upstream.phase == phaseRequestBody {
		x.arm(&x.upstream, phaseRequestBody, x.s.cfg.IdleTimeout)
	}
	if errors.Is(err, io.EOF) {
		x.rec.handedOver = true
		x.pumpBlocked = false
		if x.upstream.phase == phaseRequestBody {
			x.arm(&x.upstream, phaseResponseHeaders, x.headers)
		}
	}
	return n, err
}

func (b pipeBody) Close() error { return b.x.pr.Close() }

var bufPool = sync.Pool{New: func() any { b := make([]byte, 32<<10); return &b }}

// pump is the only reader of the client body. It counts and caps the body
// and writes it to pw while forwarding lasts; after that, or with a nil pw,
// it reads the body to its end and discards it.
func (x *exchange) pump(body io.Reader, pw *io.PipeWriter, limit int64) {
	bp := bufPool.Get().(*[]byte)
	defer bufPool.Put(bp)
	buf := *bp
	forwarding := pw != nil
	for {
		phase := phaseDrain
		if forwarding {
			phase = phaseRequestBody
		}
		x.mu.Lock()
		x.arm(&x.client, phase, x.s.cfg.IdleTimeout)
		x.mu.Unlock()

		n, err := body.Read(buf)

		x.mu.Lock()
		x.disarm(&x.client)
		x.rec.received += int64(n)
		if x.rec.received > limit && !x.rec.overCap {
			x.rec.overCap = true
			x.stopLocked()
		}
		switch {
		case errors.Is(err, io.EOF):
			x.rec.complete = true
		case err != nil:
			if x.rec.clientFault == "" {
				x.rec.clientFault = phase
			}
			x.stopLocked()
		}
		forwarding = forwarding && !x.rec.stopped && x.rec.upstreamFault == ""
		send := forwarding && n > 0
		// Until the transport reads them, the bytes, or the EOF the pipe
		// gets below, keep the exchange waiting on the upstream.
		if send || forwarding && err != nil {
			x.pumpBlocked = true
			if x.upstream.phase == phaseRequestBody {
				x.arm(&x.upstream, phaseRequestBody, x.s.cfg.IdleTimeout)
			}
		}
		x.mu.Unlock()

		if send {
			_, werr := pw.Write(buf[:n])
			x.mu.Lock()
			if err == nil || werr != nil {
				x.pumpBlocked = false
				if x.upstream.phase == phaseRequestBody {
					x.disarm(&x.upstream)
				}
			}
			x.mu.Unlock()
			if werr != nil {
				forwarding = false
			}
		}
		if err != nil {
			break
		}
	}
	if pw != nil {
		_ = pw.Close()
	}
}

// roundTrip sends out and reads up to maxCapture bytes of the response. It
// returns when the upstream leg has ended.
func (x *exchange) roundTrip(out *http.Request) {
	x.mu.Lock()
	x.arm(&x.upstream, phaseDial, x.s.cfg.ConnectTimeout)
	x.mu.Unlock()
	resp, err := x.s.uploads.RoundTrip(out)
	x.mu.Lock()
	if err != nil {
		x.faultLocked(x.upstream.phase)
		x.mu.Unlock()
		return
	}
	x.disarm(&x.upstream)
	x.rec.status, x.rec.early, x.rec.header = resp.StatusCode, !x.rec.handedOver, resp.Header
	x.mu.Unlock()

	var data []byte
	cut := false
	if resp.StatusCode >= 200 {
		data, err = io.ReadAll(io.LimitReader(upstreamBody{resp.Body, x}, maxCapture+1))
		cut = err != nil || len(data) > maxCapture
		data = data[:min(len(data), maxCapture)]
	}
	_ = resp.Body.Close()
	x.mu.Lock()
	x.rec.body, x.rec.cut = data, cut
	// An early answer stops forwarding here, and the pump drains the rest.
	x.stopLocked()
	x.mu.Unlock()
}

// upstreamBody runs the upstream timer in the response_body phase while a
// read waits, and records a failed read as an upstream fault.
type upstreamBody struct {
	io.ReadCloser
	x *exchange
}

func (b upstreamBody) Read(p []byte) (int, error) {
	x := b.x
	x.mu.Lock()
	x.arm(&x.upstream, phaseResponseBody, x.s.cfg.IdleTimeout)
	x.mu.Unlock()
	n, err := b.ReadCloser.Read(p)
	x.mu.Lock()
	x.disarm(&x.upstream)
	if err != nil && !errors.Is(err, io.EOF) {
		x.faultLocked(phaseResponseBody)
	}
	x.mu.Unlock()
	return n, err
}

// finish decides the upload once both legs have ended, writes the answer,
// and then records the metrics and one log record. An answer that cannot be
// written turns the outcome into client_aborted.
func (x *exchange) finish(w http.ResponseWriter) {
	x.mu.Lock()
	x.finished = true
	x.disarm(&x.upstream)
	x.disarm(&x.client)
	rec := x.rec
	x.mu.Unlock()

	v := decide(rec)
	if !v.abort && !x.answer(w, v) {
		rec.clientFault = phaseRespond
		v = decide(rec)
	}
	s, ctx := x.s, context.Background()
	s.uploadBytes.Add(ctx, rec.received, s.byOutcome[[2]string{rec.dumpType, v.outcome}])
	s.cfg.Metrics.Forwarded(ctx, rec.forwarded)
	s.cfg.Metrics.Discarded(ctx, rec.received-rec.forwarded)
	if v.upstreamError {
		s.cfg.Metrics.UpstreamError(ctx)
	}
	phase := rec.upstreamFault
	if rec.clientFault != "" {
		phase = rec.clientFault
	}
	s.cfg.Logger.Log(v.level, v.msg, zap.String("method", rec.method), zap.String("dump_type", rec.dumpType),
		zap.String("namespace", rec.id.Namespace.S), zap.String("pod", rec.id.Pod.S),
		zap.String("outcome", v.outcome), zap.String("phase", phase), zap.Int64("bytes", rec.received),
		zap.Int("status", rec.status))
	x.end()
	if v.abort {
		panic(http.ErrAbortHandler)
	}
}

// answer writes the status, headers, and body of v under the respond
// budget. It reports whether the client received them.
func (x *exchange) answer(w http.ResponseWriter, v verdict) bool {
	if x.req.Context().Err() != nil {
		return false // the client closed the connection after its body
	}
	h := w.Header()
	for k, vs := range v.header {
		h[k] = vs
	}
	if v.closeConn {
		_ = x.rc.SetReadDeadline(time.Now().Add(x.s.cfg.ReadHeaderTimeout))
		h.Set("Connection", "close")
	}
	x.mu.Lock()
	x.arm(&x.client, phaseRespond, x.s.cfg.IdleTimeout)
	x.mu.Unlock()
	w.WriteHeader(v.status)
	_, err := w.Write(v.body)
	if err == nil {
		err = x.rc.Flush()
	}
	x.mu.Lock()
	x.disarm(&x.client)
	x.mu.Unlock()
	return err == nil
}

// end stops both timers for good.
func (x *exchange) end() {
	x.mu.Lock()
	x.done = true
	x.disarm(&x.client)
	x.disarm(&x.upstream)
	x.mu.Unlock()
	x.cancel()
}
