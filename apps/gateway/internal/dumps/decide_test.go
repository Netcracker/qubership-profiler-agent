package dumps

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
)

// The scenario factors of the decide table. simulate turns a scenario into
// the record the request flow, pump, round trip, and watchdog would fill;
// expect states the outcome table in terms of the scenario.
var (
	upstreams = []string{"200", "201", "204", "302", "404", "405", "413", "500", "early 201", "early 413",
		"final 101", "dial failure", "TLS stall", "header timeout", "stall after 2xx", "stall after 500"}
	clientEnds    = []string{"complete", "abort mid-body", "abort after EOF", "stall"}
	sizes         = []string{"under", "at", "over", "per-type above", "per-type below"}
	concurrencies = []string{"slot", "no slot, hprof", "no slot, td"}
	methods       = []string{http.MethodPut, http.MethodPost, http.MethodDelete}
)

type scenario struct {
	upstream, client, size, concurrency, method string
	declared                                    bool
}

const globalCap = 100

func (sc scenario) dumpType() string {
	if sc.concurrency == "no slot, hprof" {
		return "hprof"
	}
	return "td"
}

// limit returns the cap and the size of the body.
func (sc scenario) limit() (cap, size int64, key string) {
	cap, key = globalCap, "max_body_size"
	switch sc.size {
	case "per-type above":
		cap, key = 2*globalCap, "max_body_size_per_type["+sc.dumpType()+"]"
		return cap, globalCap + 50, key
	case "per-type below":
		cap, key = globalCap/2, "max_body_size_per_type["+sc.dumpType()+"]"
		return cap, globalCap/2 + 1, key
	case "at":
		return cap, globalCap, key
	case "over":
		return cap, globalCap + 1, key
	}
	return cap, globalCap - 1, key
}

func (sc scenario) overCap() bool {
	cap, size, _ := sc.limit()
	return sc.method != http.MethodDelete && size > cap
}

func (sc scenario) declaredOverCap() bool { return sc.overCap() && sc.declared }

func (sc scenario) clientFails() bool { return sc.client != "complete" }

func (sc scenario) noSlot() bool { return sc.method != http.MethodDelete && sc.concurrency != "slot" }

func simulate(sc scenario) record {
	_, size, key := sc.limit()
	r := record{method: sc.method, dumpType: sc.dumpType(), capKey: key}
	read := func() {
		switch sc.client {
		case "complete":
			r.received, r.complete = size, true
		case "abort after EOF":
			r.received, r.complete, r.clientFault = size, true, phaseRespond
		default:
			r.received, r.clientFault = size/2, phaseRequestBody
		}
	}
	switch {
	case sc.declaredOverCap():
		r.drop = dropCapDeclared
		read()
		return r
	case sc.noSlot():
		r.drop = dropConcurrency
		if sc.dumpType() == "hprof" {
			if sc.client == "abort after EOF" {
				r.clientFault = phaseRespond
			}
		} else {
			read()
		}
		return r
	}
	read()
	if sc.overCap() {
		r.overCap, r.stopped = true, true
	}
	bodyEnd := r.complete && !r.overCap // the upstream saw the body's end
	switch u := sc.upstream; u {
	case "dial failure", "TLS stall":
		r.upstreamFault = phaseDial
	case "early 201", "early 413":
		r.status, r.early, r.forwarded = 201, true, size/2
		if u == "early 413" {
			r.status = 413
		}
	default:
		if !bodyEnd || r.clientFault != "" {
			r.forwarded = r.received / 2
			return r // the gateway stopped the upstream leg before it answered
		}
		r.forwarded, r.handedOver = size, true
		switch u {
		case "header timeout":
			r.upstreamFault = phaseResponseHeaders
		case "final 101":
			r.status = 101
		case "stall after 2xx", "stall after 500":
			r.status, r.upstreamFault, r.cut, r.body = 201, phaseResponseBody, true, []byte("part")
			r.header = http.Header{"Content-Length": {"10"}}
			if u == "stall after 500" {
				r.status = 500
			}
		default:
			_, _ = fmt.Sscan(u, &r.status)
			r.header = http.Header{"Content-Length": {"2"}, "Connection": {"keep-alive"}}
			r.body = []byte("ok")
		}
	}
	return r
}

type expectation struct {
	abort         bool
	status        int
	outcome       string
	upstreamError bool
}

func expect(sc scenario) expectation {
	faultBeforeBodyEnd := sc.upstream == "dial failure" || sc.upstream == "TLS stall"
	if sc.noSlot() && !sc.declaredOverCap() {
		if sc.dumpType() == "hprof" {
			if sc.client == "abort after EOF" {
				return expectation{abort: true, outcome: outcomeClientAborted}
			}
			return expectation{status: 503, outcome: outcomeOverConcurrency}
		}
		if sc.clientFails() {
			return expectation{abort: true, outcome: outcomeClientAborted}
		}
		return expectation{status: 204, outcome: outcomeOverConcurrency}
	}
	passthrough := !sc.declaredOverCap()
	if sc.clientFails() {
		return expectation{abort: true, outcome: outcomeClientAborted, upstreamError: passthrough && faultBeforeBodyEnd}
	}
	if sc.overCap() {
		return expectation{status: 204, outcome: outcomeOverCap, upstreamError: passthrough && faultBeforeBodyEnd}
	}
	ok := []int{200, 201, 204}
	if sc.method == http.MethodDelete {
		ok = []int{200, 204, 404, 405}
	}
	status := func(s int, upstreamError bool) expectation {
		o := outcomeUpstreamRejected
		if slices.Contains(ok, s) {
			o = outcomeForwarded
		}
		return expectation{status: s, outcome: o, upstreamError: upstreamError}
	}
	switch u := sc.upstream; u {
	case "dial failure", "TLS stall", "header timeout", "final 101", "early 201":
		return expectation{status: 502, outcome: outcomeUpstreamError, upstreamError: true}
	case "early 413":
		return status(413, false)
	case "stall after 2xx":
		return status(201, true)
	case "stall after 500":
		return status(500, true)
	default:
		var s int
		_, _ = fmt.Sscan(u, &s)
		return status(s, false)
	}
}

func TestDecideCoversTheCrossProduct(t *testing.T) {
	n := 0
	for _, u := range upstreams {
		for _, c := range clientEnds {
			for _, sz := range sizes {
				for _, declared := range []bool{true, false} {
					for _, cc := range concurrencies {
						for _, m := range methods {
							sc := scenario{u, c, sz, cc, m, declared}
							rec := simulate(sc)
							v := decide(rec)
							want := expect(sc)
							got := expectation{v.abort, v.status, v.outcome, v.upstreamError}
							if got != want {
								t.Fatalf("%+v: got %+v; want %+v (record %+v)", sc, got, want, rec)
							}
							checkInvariants(t, sc, rec, v)
							n++
						}
					}
				}
			}
		}
	}
	t.Logf("%d scenarios", n)
}

func checkInvariants(t *testing.T, sc scenario, r record, v verdict) {
	t.Helper()
	if !slices.Contains(Outcomes, v.outcome) {
		t.Fatalf("%+v: outcome %q is outside the closed set", sc, v.outcome)
	}
	if v.abort != (v.status == 0) {
		t.Fatalf("%+v: abort %v with status %d", sc, v.abort, v.status)
	}
	refused := v.status == 503 && r.drop == dropConcurrency
	if !v.abort && !refused && !r.complete {
		t.Fatalf("%+v: answered %d before the body ended", sc, v.status)
	}
	if v.status >= 200 && v.status < 300 && r.drop == dropNone && !r.overCap && (!r.handedOver || r.early) {
		t.Fatalf("%+v: answered %d to a body the upstream did not get in full first", sc, v.status)
	}
	if r.upstreamFault != "" && !v.upstreamError {
		t.Fatalf("%+v: upstream fault %q not counted", sc, r.upstreamFault)
	}
	if r.cut && v.header.Get("Content-Length") != "" {
		t.Fatalf("%+v: a cut body kept its Content-Length", sc)
	}
	if v.header.Get("Connection") != "" {
		t.Fatalf("%+v: a hop-by-hop header was copied", sc)
	}
	if v.outcome == outcomeOverCap {
		_, _, key := sc.limit()
		if !strings.Contains(v.msg, key) {
			t.Fatalf("%+v: message %q does not name %s", sc, v.msg, key)
		}
	}
}

func TestDecideRulesAndMissingUpstreamDiscard(t *testing.T) {
	for _, d := range []drop{dropRule, dropNoUpstream} {
		v := decide(record{method: http.MethodPut, dumpType: "hprof", drop: d, complete: true, overCap: true})
		if v.status != 204 || v.outcome != outcomeDiscarded || v.upstreamError {
			t.Fatalf("drop %d: got %+v", d, v)
		}
	}
}

func TestDecideStaticRows(t *testing.T) {
	for _, tc := range []struct {
		name    string
		rec     record
		aborted bool
		want    expectation
	}{
		{"upstream status", record{status: 206}, false, expectation{status: 206}},
		{"fault before headers", record{upstreamFault: phaseResponseHeaders}, false,
			expectation{status: 502, upstreamError: true}},
		{"fault after headers", record{status: 200, upstreamFault: phaseResponseBody}, true,
			expectation{abort: true, upstreamError: true}},
		{"client fault", record{status: 200, clientFault: phaseRespond}, true, expectation{abort: true}},
	} {
		v := decideStatic(tc.rec, tc.aborted)
		if got := (expectation{v.abort, v.status, "", v.upstreamError}); got != tc.want {
			t.Errorf("%s: got %+v; want %+v", tc.name, got, tc.want)
		}
	}
}

// A timer that fires after finish froze the record changes nothing.
func TestLateUpstreamTimerLeavesTheRecordUnchanged(t *testing.T) {
	r := httptest.NewRequest(http.MethodPut, "/diagnostic/x", nil)
	x := (&Server{}).newExchange(httptest.NewRecorder(), r, time.Second)
	x.rec = record{status: 201, handedOver: true, complete: true}
	before := x.rec
	x.finished = true
	x.upstream = leg{phase: phaseResponseBody, running: true, deadline: time.Now().Add(-time.Second)}
	x.expire(&x.upstream)
	if x.rec.upstreamFault != before.upstreamFault || x.rec.stopped || x.ctx.Err() != nil {
		t.Fatalf("a late upstream timer changed the exchange: %+v", x.rec)
	}
	if v := decide(x.rec); v.status != 201 || v.outcome != outcomeForwarded || v.upstreamError {
		t.Fatalf("got %+v", v)
	}
}

func TestIdentityNeedsNineSegments(t *testing.T) {
	id, typ := identify("/diagnostic/ns/2026/11/30/10/00/00/pod-1_1732924800000/heap.hprof.zip", "/diagnostic")
	want := rules.Identity{Namespace: rules.Some("ns"), Pod: rules.Some("pod-1"), DumpType: rules.Some("hprof")}
	if id != want || typ != "hprof" {
		t.Fatalf("got %+v %s", id, typ)
	}
	if id, typ := identify("/diagnostic/ns/2026/11/30/10/00/00/pod-1_1732924800000/heap.hprof.zip/",
		"/diagnostic"); id != want || typ != "hprof" {
		t.Fatalf("a trailing slash: got %+v %s", id, typ)
	}
	id, _ = identify("/diagnostic/ns/2026/11/30/10/00/pod/gc.log", "/diagnostic")
	if id.Namespace.Present || id.Pod.Present || id.DumpType != rules.Some("gc") {
		t.Fatalf("eight segments: got %+v", id)
	}
	for file, want := range map[string]string{"a.td.txt": "td", "gc.log.0.current": "gc", "core.1": "other",
		"hs_err_pid1.log": "other", "x.hprof": "hprof"} {
		if got := dumpType(file); got != want {
			t.Errorf("dumpType(%q) = %q; want %q", file, got, want)
		}
	}
}
