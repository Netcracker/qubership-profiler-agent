package dumps

import (
	"context"
	"net/http"
	"net/http/httptrace"

	"go.uber.org/zap"
)

type exchangeKey struct{}

// serveStatic proxies a GET or HEAD download to the upstream. It takes no
// slot, runs no rules, and reads no response body ahead. A request with a
// body, declared or chunked, gets 400: the transport would read that body
// with no budget.
func (s *Server) serveStatic(w http.ResponseWriter, r *http.Request) {
	if r.ContentLength != 0 {
		s.reject(w, http.StatusBadRequest)
		return
	}
	if s.cfg.Upstream == nil {
		s.reject(w, http.StatusNotFound)
		return
	}
	x := s.newExchange(w, r, s.cfg.IdleTimeout)
	x.rec.handedOver = true
	x.mu.Lock()
	x.arm(&x.upstream, phaseDial, s.cfg.ConnectTimeout)
	x.mu.Unlock()
	ctx := context.WithValue(x.ctx, exchangeKey{}, x)
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: x.gotConn})
	defer func() {
		p := recover()
		if p != nil && p != http.ErrAbortHandler {
			panic(p)
		}
		x.finishStatic(w, p != nil)
	}()
	sw := &staticWriter{w, x}
	s.proxy.ServeHTTP(sw, r.WithContext(ctx))
	// net/http writes the bytes it still buffers after the handler returns,
	// with no deadline, so they are flushed here under the client timer. A
	// response that has no headers yet is the 502 finishStatic writes.
	x.mu.Lock()
	answered := x.rec.status != 0
	x.mu.Unlock()
	if answered {
		_ = sw.FlushError()
	}
}

// modifyStaticResponse records the status and puts the response body under
// the upstream timer.
func modifyStaticResponse(resp *http.Response) error {
	x := resp.Request.Context().Value(exchangeKey{}).(*exchange)
	x.mu.Lock()
	x.disarm(&x.upstream)
	x.rec.status = resp.StatusCode
	x.mu.Unlock()
	resp.Body = upstreamBody{resp.Body, x}
	return nil
}

// staticError records a round trip that failed before the headers. The
// answer is left to finishStatic.
func staticError(_ http.ResponseWriter, r *http.Request, _ error) {
	x := r.Context().Value(exchangeKey{}).(*exchange)
	x.mu.Lock()
	x.faultLocked(x.upstream.phase)
	x.mu.Unlock()
}

// staticWriter runs the client timer in the respond phase while a write to
// the client waits, and records a failed write as a client fault.
type staticWriter struct {
	http.ResponseWriter
	x *exchange
}

func (w *staticWriter) Write(p []byte) (int, error) {
	w.wait()
	n, err := w.ResponseWriter.Write(p)
	w.done(err)
	return n, err
}

// FlushError flushes under the same budget as Write.
func (w *staticWriter) FlushError() error {
	w.wait()
	err := http.NewResponseController(w.ResponseWriter).Flush()
	w.done(err)
	return err
}

// Unwrap returns the wrapped writer for http.ResponseController.
func (w *staticWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *staticWriter) wait() {
	w.x.mu.Lock()
	w.x.arm(&w.x.client, phaseRespond, w.x.s.cfg.IdleTimeout)
	w.x.mu.Unlock()
}

func (w *staticWriter) done(err error) {
	x := w.x
	x.mu.Lock()
	defer x.mu.Unlock()
	x.disarm(&x.client)
	if err != nil && x.rec.clientFault == "" {
		x.rec.clientFault = phaseRespond
		x.stopLocked()
	}
}

// finishStatic decides a download once the proxy has returned, writes a 502
// when no headers arrived, and then records the metric and one log record.
func (x *exchange) finishStatic(w http.ResponseWriter, aborted bool) {
	x.mu.Lock()
	x.finished = true
	x.disarm(&x.upstream)
	x.disarm(&x.client)
	rec := x.rec
	x.mu.Unlock()

	v := decideStatic(rec, aborted)
	if !v.abort && rec.status == 0 {
		w.WriteHeader(v.status)
	}
	if v.upstreamError {
		x.s.cfg.Metrics.UpstreamError(context.Background())
	}
	phase := rec.upstreamFault
	if rec.clientFault != "" {
		phase = rec.clientFault
	}
	x.s.cfg.Logger.Log(v.level, v.msg, zap.String("path", x.req.URL.Path), zap.Int("status", max(v.status, rec.status)),
		zap.String("phase", phase))
	x.end()
	if v.abort {
		panic(http.ErrAbortHandler)
	}
}
