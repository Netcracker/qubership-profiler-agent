//go:build smoke_gateway

package gateway

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// The senders below each post one span over one trace protocol. They encode
// the payloads by hand, so the root module needs no OTLP, Jaeger, or Thrift
// packages. Each returns an error unless the receiver accepted the span.

// spanSenders lists one sender per trace protocol, by the container port it
// sends to.
var spanSenders = []struct {
	protocol, port string
	send           func(addr string) error
}{
	{"otlp-grpc", "4317", sendOTLPGRPC},
	{"otlp-http", "4318", sendOTLPHTTP},
	{"jaeger-grpc", "14250", sendJaegerGRPC},
	{"jaeger-thrift-http", "14268", sendJaegerThrift},
	{"zipkin", "9411", sendZipkin},
}

func newIDs() (trace [16]byte, span [8]byte) {
	_, _ = rand.Read(trace[:])
	_, _ = rand.Read(span[:])
	return
}

func post(url, contentType string, body []byte) error {
	resp, err := http.Post(url, contentType, bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	msg, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("POST %s: %s: %s", url, resp.Status, msg)
	}
	return nil
}

func sendOTLPHTTP(addr string) error {
	trace, span := newIDs()
	now := time.Now().UnixNano()
	body := fmt.Sprintf(`{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":%q,"spanId":%q,"name":"smoke",`+
		`"startTimeUnixNano":"%d","endTimeUnixNano":"%d"}]}]}]}`,
		hex.EncodeToString(trace[:]), hex.EncodeToString(span[:]), now, now+1000)
	return post("http://"+addr+"/v1/traces", "application/json", []byte(body))
}

func sendZipkin(addr string) error {
	trace, span := newIDs()
	body := fmt.Sprintf(`[{"traceId":%q,"id":%q,"name":"smoke","timestamp":%d,"duration":1,`+
		`"localEndpoint":{"serviceName":"gateway-smoke"}}]`,
		hex.EncodeToString(trace[:]), hex.EncodeToString(span[:]), time.Now().UnixMicro())
	return post("http://"+addr+"/api/v2/spans", "application/json", []byte(body))
}

// Protocol Buffers wire format: a field is a varint tag, then a varint, a
// fixed64, or a length-prefixed byte string.

func pbBytes(b []byte, field int, v []byte) []byte {
	b = binary.AppendUvarint(b, uint64(field<<3|2))
	b = binary.AppendUvarint(b, uint64(len(v)))
	return append(b, v...)
}

func pbVarint(b []byte, field int, v uint64) []byte {
	return binary.AppendUvarint(binary.AppendUvarint(b, uint64(field<<3)), v)
}

func pbFixed64(b []byte, field int, v uint64) []byte {
	return binary.LittleEndian.AppendUint64(binary.AppendUvarint(b, uint64(field<<3|1)), v)
}

// sendOTLPGRPC sends an ExportTraceServiceRequest with one span.
func sendOTLPGRPC(addr string) error {
	trace, id := newIDs()
	now := uint64(time.Now().UnixNano())
	span := pbBytes(nil, 1, trace[:])
	span = pbBytes(span, 2, id[:])
	span = pbBytes(span, 5, []byte("smoke"))
	span = pbFixed64(span, 7, now)
	span = pbFixed64(span, 8, now+1000)
	scopeSpans := pbBytes(nil, 2, span)
	resourceSpans := pbBytes(nil, 2, scopeSpans)
	return grpcCall(addr, "/opentelemetry.proto.collector.trace.v1.TraceService/Export", pbBytes(nil, 1, resourceSpans))
}

// sendJaegerGRPC sends a jaeger.api_v2 PostSpansRequest with one span.
func sendJaegerGRPC(addr string) error {
	trace, id := newIDs()
	now := time.Now()
	start := pbVarint(nil, 1, uint64(now.Unix()))
	start = pbVarint(start, 2, uint64(now.Nanosecond()))
	span := pbBytes(nil, 1, trace[:])
	span = pbBytes(span, 2, id[:])
	span = pbBytes(span, 3, []byte("smoke"))
	span = pbBytes(span, 6, start)
	span = pbBytes(span, 7, pbVarint(nil, 2, 1000))
	process := pbBytes(nil, 1, []byte("gateway-smoke"))
	batch := pbBytes(pbBytes(nil, 1, span), 2, process)
	return grpcCall(addr, "/jaeger.api_v2.CollectorService/PostSpans", pbBytes(nil, 1, batch))
}

// h2c speaks HTTP/2 without TLS, which is what a plaintext gRPC client does.
var h2c = func() *http.Client {
	tr := &http.Transport{Protocols: new(http.Protocols)}
	tr.Protocols.SetUnencryptedHTTP2(true)
	return &http.Client{Transport: tr, Timeout: 10 * time.Second}
}()

// grpcCall makes one unary gRPC call with an encoded request message and
// returns an error unless grpc-status is 0.
func grpcCall(addr, method string, msg []byte) error {
	frame := make([]byte, 5, 5+len(msg))
	binary.BigEndian.PutUint32(frame[1:], uint32(len(msg)))
	req, err := http.NewRequest(http.MethodPost, "http://"+addr+method, bytes.NewReader(append(frame, msg...)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/grpc")
	req.Header.Set("TE", "trailers")
	resp, err := h2c.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	// A response with no message carries the status in its headers.
	status, message := resp.Trailer.Get("Grpc-Status"), resp.Trailer.Get("Grpc-Message")
	if status == "" {
		status, message = resp.Header.Get("Grpc-Status"), resp.Header.Get("Grpc-Message")
	}
	if resp.StatusCode != http.StatusOK || status != "0" {
		return fmt.Errorf("gRPC %s: HTTP %d, grpc-status %q: %s", method, resp.StatusCode, status, message)
	}
	return nil
}

// thrift writes the Thrift binary protocol.
type thrift struct{ bytes.Buffer }

const (
	thriftI32    = 8
	thriftI64    = 10
	thriftString = 11
	thriftStruct = 12
	thriftList   = 15
)

func (w *thrift) field(typ byte, id int16) {
	w.WriteByte(typ)
	_ = binary.Write(w, binary.BigEndian, id)
}
func (w *thrift) i32(v int32)  { _ = binary.Write(w, binary.BigEndian, v) }
func (w *thrift) i64(v int64)  { _ = binary.Write(w, binary.BigEndian, v) }
func (w *thrift) str(s string) { w.i32(int32(len(s))); w.WriteString(s) }
func (w *thrift) stop()        { w.WriteByte(0) }

// sendJaegerThrift posts a jaeger.thrift Batch with one span to the
// collector's HTTP endpoint.
func sendJaegerThrift(addr string) error {
	trace, id := newIDs()
	var w thrift
	w.field(thriftStruct, 1) // process
	w.field(thriftString, 1) // serviceName
	w.str("gateway-smoke")
	w.stop()
	w.field(thriftList, 2) // spans
	w.WriteByte(thriftStruct)
	w.i32(1)
	w.field(thriftI64, 1) // traceIdLow
	w.i64(int64(binary.BigEndian.Uint64(trace[8:])))
	w.field(thriftI64, 2) // traceIdHigh
	w.i64(int64(binary.BigEndian.Uint64(trace[:8])))
	w.field(thriftI64, 3) // spanId
	w.i64(int64(binary.BigEndian.Uint64(id[:])))
	w.field(thriftI64, 4) // parentSpanId
	w.i64(0)
	w.field(thriftString, 5) // operationName
	w.str("smoke")
	w.field(thriftI32, 7) // flags
	w.i32(1)
	w.field(thriftI64, 8) // startTime, microseconds
	w.i64(time.Now().UnixMicro())
	w.field(thriftI64, 9) // duration, microseconds
	w.i64(1)
	w.stop()
	w.stop()
	return post("http://"+addr+"/api/traces", "application/x-thrift", w.Bytes())
}

// sendSpans sends one span per protocol to the gateway container short.
func sendSpans(s *stack, short string) error {
	var errs []string
	for _, ss := range spanSenders {
		if err := ss.send(s.addr(short, ss.port)); err != nil {
			errs = append(errs, ss.protocol+": "+err.Error())
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return nil
}
