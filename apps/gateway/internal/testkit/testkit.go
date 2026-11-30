// Package testkit holds the helpers the gateway tests share. A helper that
// runs work on another goroutine reports through a channel and never calls
// t.Fatal from that goroutine.
package testkit

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/log"
)

// End is how a connection ends for its reader.
type End int

const (
	// EOF is an orderly close: the peer sent a FIN.
	EOF End = iota
	// RST is a reset: the read fails with ECONNRESET.
	RST
)

func (e End) String() string {
	if e == RST {
		return "RST"
	}
	return "EOF"
}

// RequireEnd reads conn until it ends and fails the test unless it ends
// with want within d.
func RequireEnd(t testing.TB, conn net.Conn, want End, d time.Duration) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(d)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	_, err := io.Copy(io.Discard, conn)
	got := EOF
	switch {
	case err == nil:
	case errors.Is(err, syscall.ECONNRESET):
		got = RST
	case errors.Is(err, os.ErrDeadlineExceeded):
		t.Fatalf("the connection did not end within %v; want %v", d, want)
	default:
		t.Fatalf("read ended with %v; want %v", err, want)
	}
	if got != want {
		t.Fatalf("the connection ended with %v; want %v", got, want)
	}
}

// Result is what a function run by Do returned.
type Result[T any] struct {
	V   T
	Err error
}

// Do runs f on a new goroutine and sends its result on the returned channel,
// which has room for it.
func Do[T any](f func() (T, error)) <-chan Result[T] {
	ch := make(chan Result[T], 1)
	go func() {
		v, err := f()
		ch <- Result[T]{v, err}
	}()
	return ch
}

// Await returns the result from ch, or fails the test after d.
func Await[T any](t testing.TB, ch <-chan Result[T], d time.Duration) Result[T] {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(d):
		t.Fatalf("no result within %v", d)
		return Result[T]{}
	}
}

// RequireMetric collects from reader and fails the test unless the int64 sum
// called name has a data point whose labels are exactly labels and whose
// value is want. A data point of name with a different label set fails it too.
func RequireMetric(t testing.TB, reader *sdkmetric.ManualReader, name string, labels map[string]string, want int64) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	kvs := make([]attribute.KeyValue, 0, len(labels))
	for k, v := range labels {
		kvs = append(kvs, attribute.String(k, v))
	}
	wantSet := attribute.NewSet(kvs...)
	wantKeys := keys(wantSet)
	var seen []string
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("metric %s is %T; want an int64 sum", name, m.Data)
			}
			for _, dp := range sum.DataPoints {
				if !slices.Equal(keys(dp.Attributes), wantKeys) {
					t.Fatalf("metric %s has a data point with labels %v; want the label set %v",
						name, dp.Attributes.ToSlice(), wantKeys)
				}
				if dp.Attributes.Equals(&wantSet) {
					if dp.Value != want {
						t.Fatalf("metric %s%v = %d; want %d", name, labels, dp.Value, want)
					}
					return
				}
				seen = append(seen, dp.Attributes.Encoded(attribute.DefaultEncoder()))
			}
		}
	}
	t.Fatalf("metric %s%v not found; data points of %s: %v", name, labels, name, seen)
}

func keys(s attribute.Set) []string {
	var ks []string
	for _, kv := range s.ToSlice() {
		ks = append(ks, string(kv.Key))
	}
	return ks
}

// Body is a request body at a size boundary.
type Body struct {
	Name string
	Data []byte
	// Declared tells the client to send a Content-Length. Otherwise the body
	// goes chunked.
	Declared bool
}

// Reader returns a reader of the body that hides its length from net/http
// when the body is not declared.
func (b Body) Reader() io.Reader {
	if b.Declared {
		return bytes.NewReader(b.Data)
	}
	return io.MultiReader(bytes.NewReader(b.Data))
}

// Boundary returns bodies of exactly limit bytes and of limit+1 bytes, each
// declared and chunked.
func Boundary(limit int) []Body {
	at, over := bytes.Repeat([]byte{'a'}, limit), bytes.Repeat([]byte{'a'}, limit+1)
	return []Body{
		{"at the cap, declared", at, true},
		{"at the cap, chunked", at, false},
		{"one byte over, declared", over, true},
		{"one byte over, chunked", over, false},
	}
}

// NewLogger returns a zap logger at level and the entries it records, with
// their level, message, and fields.
func NewLogger(level zapcore.Level) (*zap.Logger, *observer.ObservedLogs) {
	core, logs := observer.New(level)
	return zap.New(core), logs
}

// WireRecord is one record a WireLogger received.
type WireRecord struct {
	Level      log.Level
	Msg        string
	Connection log.Connection
}

// WireLogger is a libs/wire log.Logger that records what it receives. It
// enables the levels in Levels, or every level when Levels is nil.
type WireLogger struct {
	Levels []log.Level

	mu      sync.Mutex
	records []WireRecord
}

// Enabled reports whether level is one of l.Levels.
func (l *WireLogger) Enabled(_ context.Context, level log.Level) bool {
	return l.Levels == nil || slices.Contains(l.Levels, level)
}

// Log records the message with the connection stored in ctx.
func (l *WireLogger) Log(ctx context.Context, level log.Level, msg string) {
	c, _ := log.ConnectionFrom(ctx)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, WireRecord{level, msg, c})
}

// Records returns a copy of the records so far.
func (l *WireLogger) Records() []WireRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.records)
}
