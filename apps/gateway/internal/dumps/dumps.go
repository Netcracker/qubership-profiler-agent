// Package dumps serves the profiler_dumps surface: dump uploads from
// diagtools, which it forwards to an upstream store or discards per rules,
// and static downloads, which it proxies to the same upstream.
//
// Every upload the gateway admits is read to its end before it is answered.
// One watchdog per exchange owns every budget of that exchange, and one
// decision per exchange writes the answer, counts the metrics, and logs.
package dumps

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/units"
)

// Metric names of the families only the dumps surface reports.
const (
	UploadBytes     = "profiler_gateway_upload_bytes_total"
	UploadsInFlight = "profiler_gateway_uploads_in_flight"
)

// Config holds the parsed and validated settings of a Server.
type Config struct {
	// Upstream is the store uploads and static downloads go to. Nil means
	// no upstream: every upload is discarded and the static route answers
	// 404.
	Upstream *url.URL
	// PathPrefix selects uploads: the prefix itself or a path below it.
	PathPrefix string
	// AllowedMethods are the upload methods; any other gets 405.
	AllowedMethods []string
	// StaticPathPrefixes select GET and HEAD downloads; each ends with "/".
	StaticPathPrefixes []string

	ConnectTimeout        time.Duration
	ReadHeaderTimeout     time.Duration
	IdleTimeout           time.Duration
	ResponseHeaderTimeout time.Duration
	// SlotWaitTimeout is how long an upload waits for a free slot; 0 means
	// no wait.
	SlotWaitTimeout time.Duration
	// DrainTimeout bounds the graceful part of Shutdown.
	DrainTimeout time.Duration

	MaxBodySize units.ByteSize
	// MaxBodySizePerType replaces MaxBodySize for its dump type.
	MaxBodySizePerType   map[string]units.ByteSize
	MaxConcurrentUploads int

	// Policy selects passthrough or discard per upload. Its upstream flag
	// must match Upstream.
	Policy *rules.Policy
	// Metrics records the families both surfaces share. It must report the
	// dumps surface.
	Metrics *telemetry.Shared
	// MeterProvider and Scope create the dumps-only families.
	MeterProvider metric.MeterProvider
	Scope         string
	Logger        *zap.Logger
}

// Server is the profiler_dumps HTTP server.
type Server struct {
	cfg     Config
	srv     *http.Server
	uploads *http.Transport
	static  *http.Transport
	proxy   *httputil.ReverseProxy
	slots   chan struct{}

	uploadBytes metric.Int64Counter
	inFlight    metric.Int64UpDownCounter
	byOutcome   map[[2]string]metric.MeasurementOption

	mu      sync.Mutex
	closed  bool
	serving sync.WaitGroup
}

// New returns a server for cfg. It binds nothing; call Serve.
func New(cfg Config) (*Server, error) {
	s := &Server{cfg: cfg, slots: make(chan struct{}, cfg.MaxConcurrentUploads)}
	// The watchdog owns the dial budget and decides the answer. The transport
	// does not cancel a pending dial or TLS handshake when its request is
	// canceled, so the dialer and the transports carry the same budget to end
	// an abandoned one.
	dialer := &net.Dialer{Timeout: cfg.ConnectTimeout, KeepAlive: 30 * time.Second}
	s.uploads = &http.Transport{DialContext: dialer.DialContext, TLSHandshakeTimeout: cfg.ConnectTimeout,
		DisableKeepAlives: true, DisableCompression: true}
	s.static = &http.Transport{DialContext: dialer.DialContext, TLSHandshakeTimeout: cfg.ConnectTimeout,
		MaxIdleConnsPerHost: 4, DisableCompression: true}
	s.proxy = &httputil.ReverseProxy{
		Rewrite:        func(pr *httputil.ProxyRequest) { pr.SetURL(cfg.Upstream) },
		Transport:      s.static,
		ModifyResponse: modifyStaticResponse,
		ErrorHandler:   staticError,
		ErrorLog:       log.New(io.Discard, "", 0),
	}
	s.srv = &http.Server{
		Handler:           s,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		ErrorLog:          zap.NewStdLog(cfg.Logger),
	}

	m := cfg.MeterProvider.Meter(cfg.Scope)
	var err1, err2 error
	s.uploadBytes, err1 = m.Int64Counter(UploadBytes, metric.WithDescription(
		"Bytes of dump uploads received from clients, by dump type and outcome."))
	s.inFlight, err2 = m.Int64UpDownCounter(UploadsInFlight, metric.WithDescription(
		"Uploads that hold one of the max_concurrent_uploads slots now."))
	s.byOutcome = map[[2]string]metric.MeasurementOption{}
	for _, t := range rules.DumpTypes {
		for _, o := range Outcomes {
			s.byOutcome[[2]string{t, o}] = metric.WithAttributeSet(attribute.NewSet(
				attribute.String("dump_type", t), attribute.String("outcome", o)))
		}
	}
	return s, errors.Join(err1, err2)
}

// Serve accepts connections on l until Shutdown. It returns
// http.ErrServerClosed after Shutdown, and closes l when called after it.
func (s *Server) Serve(l net.Listener) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = l.Close()
		return http.ErrServerClosed
	}
	s.serving.Add(1)
	s.mu.Unlock()
	defer s.serving.Done()
	return s.srv.Serve(l)
}

// Shutdown stops accepting connections and waits up to DrainTimeout, or
// until ctx ends, for active exchanges to finish. Then it closes the
// connections that remain, waits for Serve to return, and closes idle
// static upstream connections. It returns the joined error of the graceful
// shutdown and of the close.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, s.cfg.DrainTimeout)
	defer cancel()
	err := s.srv.Shutdown(ctx)
	if err != nil {
		err = errors.Join(err, s.srv.Close())
	}
	s.serving.Wait()
	s.static.CloseIdleConnections()
	return err
}

// ServeHTTP routes a request to the static route, the upload exchange, or
// the reject path.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Path
	switch {
	case !canonical(r.URL):
		s.reject(w, http.StatusBadRequest)
	case (r.Method == http.MethodGet || r.Method == http.MethodHead) &&
		slices.ContainsFunc(s.cfg.StaticPathPrefixes, func(sp string) bool { return strings.HasPrefix(p, sp) }):
		s.serveStatic(w, r)
	case p != s.cfg.PathPrefix && !strings.HasPrefix(p, s.cfg.PathPrefix+"/"):
		s.reject(w, http.StatusNotFound)
	case !slices.Contains(s.cfg.AllowedMethods, r.Method):
		w.Header().Set("Allow", strings.Join(s.cfg.AllowedMethods, ", "))
		s.reject(w, http.StatusMethodNotAllowed)
	default:
		s.upload(w, r)
	}
}

// reject answers before the body is read. net/http reads an unread body
// after the handler returns and the server has no body deadline, so the
// read deadline bounds that read, and the connection closes after it.
func (s *Server) reject(w http.ResponseWriter, status int) {
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(s.cfg.ReadHeaderTimeout))
	w.Header().Set("Connection", "close")
	w.WriteHeader(status)
}

// canonical reports whether u's path is in the form nginx normalizes it to,
// so the rules and the upstream read the same segments. A trailing slash is
// allowed. net/url sets a raw path when the client escaped a character, such
// as the space in "core%20(2)", or left one unescaped, such as "(". Each raw
// segment must unescape to the matching segment of the path, and an escaped
// "/" is rejected because the path would then hold one segment more than the
// raw path the upstream reads.
func canonical(u *url.URL) bool {
	if u.RawPath != "" {
		seg := strings.Split(u.RawPath, "/")
		for i, s := range seg {
			d, err := url.PathUnescape(s)
			if err != nil || strings.Contains(d, "/") {
				return false
			}
			seg[i] = d
		}
		if strings.Join(seg, "/") != u.Path {
			return false
		}
	}
	c := path.Clean(u.Path)
	return u.Path == c || u.Path == c+"/"
}

// target returns the upstream URL for an incoming request URL: the
// upstream's base path followed by the incoming path and query.
func (s *Server) target(in *url.URL) string {
	u := *s.cfg.Upstream
	u.Path = strings.TrimSuffix(u.Path, "/") + in.Path
	u.RawPath = strings.TrimSuffix(s.cfg.Upstream.EscapedPath(), "/") + in.EscapedPath()
	u.RawQuery = in.RawQuery
	return u.String()
}

// dumpPathSegments is the segment count of a diagtools upload path after
// the prefix: {namespace}/{yyyy}/{MM}/{dd}/{HH}/{mm}/{ss}/{pod}/{file}.
const dumpPathSegments = 9

// identify returns the identity and dump type of an upload path below
// prefix. One trailing slash is ignored. Namespace and pod are absent unless
// the path has nine segments.
func identify(p, prefix string) (rules.Identity, string) {
	seg := strings.Split(strings.TrimSuffix(strings.TrimPrefix(p[len(prefix):], "/"), "/"), "/")
	t := dumpType(seg[len(seg)-1])
	id := rules.Identity{DumpType: rules.Some(t)}
	if len(seg) == dumpPathSegments {
		id.Namespace = rules.Some(seg[0])
		id.Pod = rules.PodOf(seg[7])
	}
	return id, t
}

// dumpType classifies a file by the names diagtools gives it.
func dumpType(file string) string {
	switch {
	case strings.Contains(file, ".hprof"):
		return "hprof"
	case strings.HasSuffix(file, ".td.txt"):
		return "td"
	case file == "gc.log" || strings.HasPrefix(file, "gc.log."):
		return "gc"
	default:
		return "other"
	}
}

// hopHeaders are removed from forwarded requests and copied responses.
var hopHeaders = []string{"Connection", "Keep-Alive", "Te", "Trailer", "Transfer-Encoding", "Upgrade"}

// cleanHeader returns a copy of h without hop-by-hop headers, the headers
// named in Connection, Proxy-* headers, and the extra names.
func cleanHeader(h http.Header, extra ...string) http.Header {
	out := h.Clone()
	if out == nil {
		out = http.Header{}
	}
	for _, f := range h.Values("Connection") {
		for tok := range strings.SplitSeq(f, ",") {
			out.Del(strings.TrimSpace(tok))
		}
	}
	for k := range out {
		if strings.HasPrefix(k, "Proxy-") {
			delete(out, k)
		}
	}
	for _, k := range append(hopHeaders, extra...) {
		out.Del(k)
	}
	return out
}
