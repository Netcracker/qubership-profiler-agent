package dumps

import (
	"net/http"
	"slices"

	"go.uber.org/zap/zapcore"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
)

// Outcomes of an upload. The set is closed.
const (
	outcomeForwarded        = "forwarded"
	outcomeUpstreamRejected = "upstream_rejected"
	outcomeUpstreamError    = "upstream_error"
	outcomeDiscarded        = "discarded"
	outcomeOverCap          = "over_cap"
	outcomeOverConcurrency  = "over_concurrency"
	outcomeClientAborted    = "client_aborted"
)

// Outcomes lists the values of the outcome label of the upload bytes metric.
var Outcomes = []string{
	outcomeForwarded, outcomeUpstreamRejected, outcomeUpstreamError, outcomeDiscarded,
	outcomeOverCap, outcomeOverConcurrency, outcomeClientAborted,
}

// Phases of the two legs of an exchange. Each selects a budget.
const (
	phaseDial            = "dial"
	phaseRequestBody     = "request_body"
	phaseResponseHeaders = "response_headers"
	phaseResponseBody    = "response_body"
	phaseDrain           = "drain"
	phaseRespond         = "respond"
	// phaseSlotWait has no leg: a local timer in the slot wait owns its
	// budget. It names a client fault only, for a client that left during
	// the wait.
	phaseSlotWait = "slot_wait"
)

// drop is why the gateway chose not to forward an upload.
type drop uint8

const (
	dropNone drop = iota
	dropRule
	dropNoUpstream
	dropCapDeclared
	dropConcurrency
)

// maxCapture is how much of an upstream response body the gateway reads
// before it answers.
const maxCapture = 64 << 10

// record is what one exchange observed. The request flow, the pump, the
// round trip, and the watchdog fill it under the exchange mutex; decide reads
// a copy.
type record struct {
	method   string
	dumpType string
	id       rules.Identity
	drop     drop
	capKey   string // the setting that sets the size cap

	received   int64 // bytes read from the client
	forwarded  int64 // bytes the transport read from the pipe
	complete   bool  // the client body reached EOF
	handedOver bool  // the transport read EOF from the pipe
	overCap    bool  // the body passed the cap

	clientFault   string // phase of a client failure, or ""
	upstreamFault string // phase of an upstream failure, or ""
	stopped       bool   // the gateway stopped the upstream leg; later errors are its own

	status int  // upstream status, 0 when none arrived
	early  bool // the status arrived before the body was handed over
	header http.Header
	body   []byte // up to maxCapture bytes of the upstream body
	cut    bool   // body is shorter than what the upstream sent
}

// verdict is what finish applies to an exchange.
type verdict struct {
	abort     bool // close the connection with no answer
	status    int
	header    http.Header
	body      []byte
	closeConn bool // answer through the reject path
	outcome   string

	upstreamError bool
	level         zapcore.Level
	msg           string
}

// decide returns the verdict for an upload record. The first matching case
// wins.
func decide(r record) verdict {
	upstreamFault := r.upstreamFault != ""
	refused := r.drop == dropConcurrency && r.dumpType == "hprof" // answered before any body read
	switch {
	case r.clientFault != "" || !r.complete && !refused:
		return verdict{abort: true, outcome: outcomeClientAborted, upstreamError: upstreamFault,
			level: zapcore.InfoLevel, msg: "The client did not finish the upload, so it gets no answer"}
	case r.drop == dropRule || r.drop == dropNoUpstream:
		return verdict{status: http.StatusNoContent, outcome: outcomeDiscarded,
			level: zapcore.DebugLevel, msg: "Discarded the upload"}
	case r.drop == dropConcurrency && refused:
		return verdict{status: http.StatusServiceUnavailable, closeConn: true, outcome: outcomeOverConcurrency,
			level: zapcore.WarnLevel, msg: "Answered 503 to a heap dump: every max_concurrent_uploads slot " +
				"stayed taken for slot_wait_timeout"}
	case r.drop == dropConcurrency:
		return verdict{status: http.StatusNoContent, outcome: outcomeOverConcurrency,
			level: zapcore.WarnLevel, msg: "Discarded the upload: every max_concurrent_uploads slot " +
				"stayed taken for slot_wait_timeout"}
	case r.drop == dropCapDeclared || r.overCap:
		return verdict{status: http.StatusNoContent, outcome: outcomeOverCap, upstreamError: upstreamFault,
			level: zapcore.WarnLevel, msg: "Discarded the upload: its size passed " + r.capKey}
	case r.status < 200:
		return verdict{status: http.StatusBadGateway, outcome: outcomeUpstreamError, upstreamError: true,
			level: zapcore.WarnLevel, msg: "Answered 502: the upstream failed before a final status"}
	case r.early && r.status < 300:
		return verdict{status: http.StatusBadGateway, outcome: outcomeUpstreamError, upstreamError: true,
			level: zapcore.WarnLevel, msg: "Answered 502: the upstream answered 2xx before it read the whole body"}
	}
	h := cleanHeader(r.header)
	if r.cut {
		h.Del("Content-Length")
	}
	v := verdict{status: r.status, header: h, body: r.body, outcome: outcomeForwarded, upstreamError: upstreamFault,
		level: zapcore.DebugLevel, msg: "Forwarded the upload"}
	if !accepted(r.method, r.status) {
		v.outcome, v.level, v.msg = outcomeUpstreamRejected, zapcore.WarnLevel, "The upstream rejected the upload"
	}
	return v
}

// accepted reports whether diagtools treats status as success for method.
func accepted(method string, status int) bool {
	if method == http.MethodDelete {
		return slices.Contains([]int{200, 204, 404, 405}, status)
	}
	return slices.Contains([]int{200, 201, 204}, status)
}

// decideStatic returns the verdict for a static download. aborted reports
// that the proxy abandoned the response after its headers.
func decideStatic(r record, aborted bool) verdict {
	switch {
	case r.clientFault != "":
		return verdict{abort: true, level: zapcore.DebugLevel, msg: "The client left the download"}
	case r.status == 0:
		return verdict{status: http.StatusBadGateway, upstreamError: true, level: zapcore.WarnLevel,
			msg: "Answered 502 to a download: the upstream failed before its headers"}
	case r.upstreamFault != "" || aborted:
		return verdict{abort: true, upstreamError: true, level: zapcore.WarnLevel,
			msg: "Cut a download: the upstream failed after its headers"}
	}
	return verdict{status: r.status, level: zapcore.DebugLevel, msg: "Proxied a download"}
}
