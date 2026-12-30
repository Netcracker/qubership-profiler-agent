package insight

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/Netcracker/qubership-profiler-backend/libs/clock"
	"github.com/Netcracker/qubership-profiler-backend/libs/query/model"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// reply is one canned answer of the replay server: a status, an optional
// Retry-After, and a fixture file from testdata.
type reply struct {
	status     int
	retryAfter string
	fixture    string
	body       []byte // used instead of fixture when set
}

// replay serves canned answers in order and records every request. Fixtures
// are synthetic; they follow the shapes of 02-read-contract §2.3, §2.7, §8.
// /config is answered apart, from config (404 when nil), and counted in
// configReqs, so a test of another route does not script the capability
// check.
type replay struct {
	t          *testing.T
	mu         sync.Mutex
	replies    []reply
	reqs       []*http.Request
	reqTimes   []time.Time // when each of reqs arrived
	config     []byte
	configReqs int
}

// currentConfig is the /config body of a query service that implements the
// filter model.
func currentConfig(t *testing.T) []byte {
	body, err := json.Marshal(map[string]any{
		"dumps_collector_url": "", "links": []any{}, "filter_capabilities": model.Capabilities(),
	})
	require.NoError(t, err)
	return body
}

func (r *replay) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if req.URL.Path == BasePath+"/config" {
		r.configReqs++
		if r.config == nil {
			http.NotFound(w, req) // a query service that predates /config
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(r.config)
		return
	}
	r.reqs = append(r.reqs, req.Clone(context.Background()))
	r.reqTimes = append(r.reqTimes, time.Now())
	require.NotEmpty(r.t, r.replies, "unexpected request %s", req.URL)
	next := r.replies[0]
	r.replies = r.replies[1:]
	body := next.body
	if body == nil {
		var err error
		body, err = os.ReadFile(filepath.Join("testdata", next.fixture))
		require.NoError(r.t, err)
	}
	if next.status == http.StatusOK {
		w.Header().Set("Content-Type", "application/json")
	} else {
		w.Header().Set("Content-Type", "application/problem+json")
	}
	if next.retryAfter != "" {
		w.Header().Set("Retry-After", next.retryAfter)
	}
	w.WriteHeader(next.status)
	_, _ = w.Write(body)
}

func newReplay(t *testing.T, opts []Option, replies ...reply) (*Client, *replay) {
	t.Helper()
	r := &replay{t: t, replies: replies, config: currentConfig(t)}
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)
	c, err := New(srv.URL+"/api/v1/", opts...)
	require.NoError(t, err)
	return c, r
}

// assertNoRequest checks that neither a route nor /config was asked.
func assertNoRequest(t *testing.T, r *replay, msg string) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	assert.Empty(t, r.reqs, "%s: a request reached the server", msg)
	assert.Zero(t, r.configReqs, "%s: /config was read", msg)
}

func ok(fixture string) reply { return reply{status: http.StatusOK, fixture: fixture} }

func TestNewRejectsAURLThatIsNotHTTP(t *testing.T) {
	for _, u := range []string{"", "localhost:8080", "ftp://host", "http://"} {
		_, err := New(u)
		assert.Error(t, err, u)
	}
}

func TestServicesGroupsPodsByNamespaceAndService(t *testing.T) {
	c, r := newReplay(t, nil, ok("pods.json"))
	res, err := c.Services(context.Background(), ServicesInput{})
	require.NoError(t, err)

	require.Len(t, res.Namespaces, 2)
	prod := res.Namespaces[0]
	assert.Equal(t, "prod", prod.Name)
	require.Len(t, prod.Services, 2)
	assert.Equal(t, "billing", prod.Services[0].Name, "services sort by name")
	billing := prod.Services[0].Pods[0]
	assert.Equal(t, "billing-7f8c", billing.Name)
	require.Len(t, billing.Restarts, 2)
	assert.True(t, billing.Restarts[0].StartedAt.Before(billing.Restarts[1].StartedAt), "restarts sort oldest first")
	assert.Equal(t, time.UnixMilli(1760410000000).UTC(), billing.Restarts[0].StartedAt)

	require.Len(t, r.reqs, 1)
	assert.Equal(t, "/api/v1/pods", r.reqs[0].URL.Path)
	assert.NotEmpty(t, r.reqs[0].URL.Query().Get("from"))
}

func TestServicesFiltersByIdentity(t *testing.T) {
	c, _ := newReplay(t, nil, ok("pods.json"))
	res, err := c.Services(context.Background(), ServicesInput{Filters: Filters{Conditions: []string{"service=billing"}}})
	require.NoError(t, err)
	require.Len(t, res.Namespaces, 2, "billing exists in prod and stage")
	for _, ns := range res.Namespaces {
		require.Len(t, ns.Services, 1)
		assert.Equal(t, "billing", ns.Services[0].Name)
	}

	_, err = c.Services(context.Background(), ServicesInput{Filters: Filters{Conditions: []string{"duration>1s"}}})
	assert.ErrorContains(t, err, "namespace, service, and pod conditions only")
	assert.ErrorAs(t, err, new(*InputError))
}

func TestCallsSendsTheFiltersUnchangedAndMapsRows(t *testing.T) {
	c, r := newReplay(t, nil, ok("calls.json"))
	res, err := c.Calls(context.Background(), CallsInput{
		Window:  Window{Since: 30 * time.Minute},
		Filters: Filters{Conditions: []string{"request_id=abc123", "duration > 1s"}, Service: "prod/billing"},
	})
	require.NoError(t, err)

	q := r.reqs[0].URL.Query()
	assert.Equal(t, "/api/v1/calls", r.reqs[0].URL.Path)
	assert.Equal(t, []string{"request_id=abc123", "duration > 1s", "namespace=prod", "service=billing"}, q["filter"],
		"conditions go as written, the service shorthand expanded")
	assert.Equal(t, "20", q.Get("limit"), "the default page")
	require.NotNil(t, res.Window)
	assert.Equal(t, 30*time.Minute, res.Window.To.Sub(res.Window.From))

	require.Len(t, res.Calls, 2)
	call := res.Calls[0]
	assert.Equal(t, "prod:billing:billing-7f8c:1760420000000:5:12340:0@1760433000123@any_error", call.Ref)
	assert.Equal(t, int32(2470), call.DurationMs)
	assert.Equal(t, int64(1900), call.WaitMs)
	assert.Equal(t, int32(120), call.SuspendMs)
	assert.True(t, call.Error)
	assert.Equal(t, "4bf92f3577b34da6a3ce929d0e0e4736", call.TraceID)
	assert.Equal(t, "abc123", call.RequestID)
	assert.Equal(t, "POST http://billing:8080/charges", call.HTTP)
	assert.Equal(t, "buffer_full", res.Calls[1].Truncated)

	// F33 of the PR 1092 review: a query string or fragment can hold
	// credentials or end users' data, so it does not reach the output.
	withQuery := toCall(model.CallJSON{Params: map[string][]string{
		"web.method": {"GET"}, "web.url": {"http://billing:8080/search?token=s3cret&email=a@b.c#top"},
	}})
	assert.Equal(t, "GET http://billing:8080/search", withQuery.HTTP)
	assert.Empty(t, res.Calls[1].HTTP)
	cur, err := decodeCallsCursor(res.NextCursor)
	require.NoError(t, err)
	assert.Equal(t, "cursor-page-2", cur.Server, "the server's cursor rides inside the client's")
	assert.Equal(t, q["filter"], cur.Conditions, "the cursor records the conditions page 1 sent")
	assert.Equal(t, q.Get("from"), strconv.FormatInt(cur.FromMs, 10), "the cursor records page 1's window")
	assert.Equal(t, q.Get("to"), strconv.FormatInt(cur.ToMs, 10))
	assert.Equal(t, []string{"collector 10.0.0.7 calls: timeout"}, res.Partial)
}

func TestCallsCursorPageReSendsTheConditionsButNotTheWindow(t *testing.T) {
	c, r := newReplay(t, nil, ok("calls.json"))
	cursor := encodeCallsCursor("cursor-page-2", []string{"namespace=prod", "service=billing"}, "", &testSpan)
	res, err := c.Calls(context.Background(), CallsInput{Cursor: cursor, Filters: Filters{Service: "prod/billing"}})
	require.NoError(t, err)
	assert.Equal(t, url.Values{
		"cursor": {"cursor-page-2"}, "limit": {"20"}, "filter": {"namespace=prod", "service=billing"},
	}, r.reqs[0].URL.Query(), "the server checks the conditions against its frozen query and keeps its window")
	assert.Nil(t, res.Window, "a cursor page runs over the window of page 1")
	assert.False(t, res.Restarted)
}

func TestCallsCursorPageWithoutFiltersUsesTheCursorFilters(t *testing.T) {
	c, r := newReplay(t, nil, ok("calls.json"), ok("calls.json"))
	cursor := encodeCallsCursor("cursor-page-2", []string{"service=billing", "namespace=prod"}, "", &testSpan)
	res, err := c.Calls(context.Background(), CallsInput{Cursor: cursor})
	require.NoError(t, err)
	assert.Equal(t, []string{"service=billing", "namespace=prod"}, r.reqs[0].URL.Query()["filter"])
	next, err := decodeCallsCursor(res.NextCursor)
	require.NoError(t, err)
	assert.Equal(t, []string{"service=billing", "namespace=prod"}, next.Conditions, "the next cursor keeps them")

	_, err = c.Calls(context.Background(), CallsInput{Cursor: cursor, Filters: Filters{
		Conditions: []string{"namespace = prod", "service in billing"},
	}})
	require.NoError(t, err, "the same conditions in another spelling match")
	assert.Equal(t, []string{"service=billing", "namespace=prod"}, r.reqs[1].URL.Query()["filter"],
		"the cursor's own conditions are the ones authorized and sent")
}

// testSpan is a page-1 window far from the default last hour, so a restart
// that fell back to the default would show.
var testSpan = ResolvedWindow{From: time.UnixMilli(1760400000000).UTC(), To: time.UnixMilli(1760403600000).UTC()}

func TestCallsRestartsFromPageOneOnARejectedCursor(t *testing.T) {
	c, r := newReplay(t, nil,
		reply{status: http.StatusBadRequest, fixture: "problem_cursor_rejected.json"},
		ok("calls.json"))
	stale := encodeCallsCursor("stale", []string{"namespace=prod", "service=billing"}, "", &testSpan)
	res, err := c.Calls(context.Background(), CallsInput{Cursor: stale, Filters: Filters{Service: "prod/billing"}})
	require.NoError(t, err)
	assert.True(t, res.Restarted)
	require.NotNil(t, res.Window)
	assert.Equal(t, testSpan, *res.Window, "the restart reads page 1's window, not the default")
	require.Len(t, r.reqs, 2)
	restart := r.reqs[1].URL.Query()
	assert.Empty(t, restart.Get("cursor"))
	assert.Equal(t, []string{"namespace=prod", "service=billing"}, restart["filter"])
	assert.Equal(t, "1760400000000", restart.Get("from"))
	assert.Equal(t, "1760403600000", restart.Get("to"))
	next, err := decodeCallsCursor(res.NextCursor)
	require.NoError(t, err)
	got, ok := next.window()
	require.True(t, ok)
	assert.Equal(t, testSpan, got, "the next cursor keeps page 1's window")
}

func TestCallsSendsTheOrder(t *testing.T) {
	c, r := newReplay(t, nil, ok("calls.json"), ok("calls.json"), ok("calls.json"), ok("calls.json"))
	_, err := c.Calls(context.Background(), CallsInput{Order: OrderSlowest})
	require.NoError(t, err)
	assert.Equal(t, "duration_desc", r.reqs[0].URL.Query().Get("order"))

	_, err = c.Calls(context.Background(), CallsInput{})
	require.NoError(t, err)
	assert.False(t, r.reqs[1].URL.Query().Has("order"), "the default order sends nothing")

	cursor := encodeCallsCursor("cursor-page-2", nil, "", &testSpan)
	_, err = c.Calls(context.Background(), CallsInput{Cursor: cursor, Order: OrderSlowest})
	require.NoError(t, err)
	assert.Equal(t, "duration_desc", r.reqs[2].URL.Query().Get("order"),
		"a cursor page re-sends the order, so the server checks it against page 1")

	_, err = c.Calls(context.Background(), CallsInput{Order: "cpu_asc"})
	require.NoError(t, err, "the server decides which orders work")
	assert.Equal(t, "cpu_asc", r.reqs[3].URL.Query().Get("order"))

	_, err = c.Calls(context.Background(), CallsInput{Order: "slowest"})
	assert.ErrorContains(t, err, `not "slowest"`)
	assert.Len(t, r.reqs, 4, "a malformed order sends no request")
}

// TestCallsFailsWhenTheQueryServiceDoesNotListTheOrder pins F9 of the PR
// 1182 review: a query service that predates duration_desc ignores it and
// would answer with the newest calls.
func TestCallsFailsWhenTheQueryServiceDoesNotListTheOrder(t *testing.T) {
	caps := model.Capabilities()
	caps.Orders = []string{OrderNewest}
	withoutOrder, err := json.Marshal(map[string]any{"dumps_collector_url": "", "filter_capabilities": caps})
	require.NoError(t, err)
	for name, config := range map[string][]byte{
		"orders without duration_desc": withoutOrder,
		"no filter_capabilities":       []byte(`{"dumps_collector_url":""}`),
	} {
		c, r := newReplay(t, nil)
		r.config = config
		_, err := c.Calls(context.Background(), CallsInput{Order: OrderSlowest})
		var unsupported *OrderUnsupportedError
		require.ErrorAs(t, err, &unsupported, name)
		assert.Equal(t, OrderSlowest, unsupported.Order, name)
		assert.Empty(t, r.reqs, "%s: no page is listed in the wrong order", name)
		assert.Equal(t, 1, r.configReqs, "%s: an answer read in this call is not read again", name)
	}
}

// TestCallsRechecksTheOrderAfterAnUpgrade pins F13 of the PR 1182 review: a
// reused client lists slowest first once the query service gains the order.
func TestCallsRechecksTheOrderAfterAnUpgrade(t *testing.T) {
	c, r := newReplay(t, nil, ok("calls.json"))
	current := r.config
	caps := model.Capabilities()
	caps.Orders = []string{OrderNewest}
	old, err := json.Marshal(map[string]any{"dumps_collector_url": "", "filter_capabilities": caps})
	require.NoError(t, err)
	r.config = old
	_, err = c.Calls(context.Background(), CallsInput{Order: OrderSlowest})
	require.ErrorAs(t, err, new(*OrderUnsupportedError))

	r.mu.Lock()
	r.config = current
	r.mu.Unlock()
	_, err = c.Calls(context.Background(), CallsInput{Order: OrderSlowest})
	require.NoError(t, err)
	assert.Equal(t, "duration_desc", r.reqs[0].URL.Query().Get("order"))
}

// TestCallsKeepsTheCapabilitiesWhenTheRefreshFails pins F17 of the PR 1182
// review: a failed re-read of /config for duration_desc leaves the kept
// answer, so filtered newest-first listings keep working.
func TestCallsKeepsTheCapabilitiesWhenTheRefreshFails(t *testing.T) {
	c, r := newReplay(t, nil, ok("calls.json"), ok("calls.json"))
	caps := model.Capabilities()
	caps.Orders = []string{OrderNewest}
	old, err := json.Marshal(map[string]any{"dumps_collector_url": "", "filter_capabilities": caps})
	require.NoError(t, err)
	r.config = old
	filtered := CallsInput{Filters: Filters{Conditions: []string{"error=true"}}}
	_, err = c.Calls(context.Background(), filtered)
	require.NoError(t, err)

	r.mu.Lock()
	r.config = []byte("not json")
	r.mu.Unlock()
	_, err = c.Calls(context.Background(), CallsInput{Order: OrderSlowest})
	require.Error(t, err)
	assert.Len(t, r.reqs, 1, "no page is listed without the order check")

	_, err = c.Calls(context.Background(), filtered)
	require.NoError(t, err, "the kept answer still serves the filter check")
	assert.Equal(t, 2, r.configReqs, "the filtered call reads no /config")
}

// TestCallsDropsTheCapabilitiesOfADowngradedService pins F18 of the PR 1182
// review: a re-read of /config that shows no filter model drops the kept
// answer, so a later filtered call is not sent to a service that ignores it.
func TestCallsDropsTheCapabilitiesOfADowngradedService(t *testing.T) {
	for name, config := range map[string][]byte{
		"no filter_capabilities": []byte(`{"dumps_collector_url":""}`),
		"no /config":             nil,
	} {
		c, r := newReplay(t, nil)
		caps := model.Capabilities()
		caps.Orders = []string{OrderNewest}
		old, err := json.Marshal(map[string]any{"dumps_collector_url": "", "filter_capabilities": caps})
		require.NoError(t, err)
		r.config = old
		_, err = c.Calls(context.Background(), CallsInput{Order: OrderSlowest})
		require.ErrorAs(t, err, new(*OrderUnsupportedError), name)

		r.mu.Lock()
		r.config = config
		r.mu.Unlock()
		_, err = c.Calls(context.Background(), CallsInput{Order: OrderSlowest})
		require.ErrorAs(t, err, new(*OrderUnsupportedError), name)

		_, err = c.Calls(context.Background(), CallsInput{Filters: Filters{Conditions: []string{"error=true"}}})
		require.ErrorAs(t, err, new(*FilterModelUnsupportedError), name)
		assert.Empty(t, r.reqs, "%s: no listing reaches the downgraded service", name)
	}
}

func TestCallsRestartKeepsTheOrderOfPageOne(t *testing.T) {
	c, r := newReplay(t, nil,
		ok("calls.json"),
		reply{status: http.StatusBadRequest, fixture: "problem_cursor_rejected.json"},
		ok("calls.json"))
	first, err := c.Calls(context.Background(), CallsInput{Order: OrderSlowest})
	require.NoError(t, err)
	require.NotEmpty(t, first.NextCursor)

	res, err := c.Calls(context.Background(), CallsInput{Cursor: first.NextCursor})
	require.NoError(t, err)
	assert.True(t, res.Restarted)
	require.Len(t, r.reqs, 3)
	assert.Equal(t, "cursor-page-2", r.reqs[1].URL.Query().Get("cursor"))
	assert.Equal(t, "duration_desc", r.reqs[1].URL.Query().Get("order"),
		"a cursor-only page re-sends the order of page 1")
	assert.Empty(t, r.reqs[2].URL.Query().Get("cursor"))
	assert.Equal(t, "duration_desc", r.reqs[2].URL.Query().Get("order"),
		"the restart lists slowest first, as page 1 did")
	next, err := decodeCallsCursor(res.NextCursor)
	require.NoError(t, err)
	assert.Equal(t, OrderSlowest, next.Order, "the restarted listing's cursor keeps the order")
}

func TestCallsCursorKeepsAStageBOrder(t *testing.T) {
	c, r := newReplay(t, nil,
		reply{status: http.StatusBadRequest, fixture: "problem_cursor_rejected.json"},
		ok("calls.json"))
	cursor := encodeCallsCursor("stale", nil, "cpu_asc", &testSpan)
	res, err := c.Calls(context.Background(), CallsInput{Cursor: cursor})
	require.NoError(t, err)
	assert.True(t, res.Restarted)
	assert.Equal(t, "stale", r.reqs[0].URL.Query().Get("cursor"), "an order beyond newest and slowest decodes")
	assert.Equal(t, "cpu_asc", r.reqs[0].URL.Query().Get("order"))
	assert.Equal(t, "cpu_asc", r.reqs[1].URL.Query().Get("order"), "the restart keeps the recorded order")
}

func TestCallsAcceptsACursorWithoutAnOrder(t *testing.T) {
	c, r := newReplay(t, nil,
		reply{status: http.StatusBadRequest, fixture: "problem_cursor_rejected.json"},
		ok("calls.json"))
	// A cursor that records no order, as a build without --order minted it.
	legacy := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(
		`{"v":2,"c":"stale","f":["namespace=prod"],"from":%d,"to":%d}`,
		testSpan.From.UnixMilli(), testSpan.To.UnixMilli())))
	res, err := c.Calls(context.Background(), CallsInput{Cursor: legacy})
	require.NoError(t, err)
	assert.True(t, res.Restarted)
	assert.Equal(t, "stale", r.reqs[0].URL.Query().Get("cursor"), "the cursor decodes")
	assert.False(t, r.reqs[1].URL.Query().Has("order"), "the restart keeps the default order")
	assert.Equal(t, []string{"namespace=prod"}, r.reqs[1].URL.Query()["filter"])
}

// TestCallsSurfacesTheRejectionOfACursorWithoutAWindow covers a version 1
// cursor: it does not record page 1's window, so a restart would read
// another window. The rejection reaches the caller instead.
func TestCallsSurfacesTheRejectionOfACursorWithoutAWindow(t *testing.T) {
	c, r := newReplay(t, nil, reply{status: http.StatusBadRequest, fixture: "problem_cursor_rejected.json"})
	old := encodeCallsCursor("stale", []string{"namespace=prod", "service=billing"}, "", nil)
	_, err := c.Calls(context.Background(), CallsInput{Cursor: old})
	assert.True(t, IsCode(err, CodeCursorRejected), "%v", err)
	assert.Len(t, r.reqs, 1, "no restart")

	c, _ = newReplay(t, nil, ok("calls.json"))
	res, err := c.Calls(context.Background(), CallsInput{Cursor: old})
	require.NoError(t, err, "a version 1 cursor the server accepts still pages")
	next, err := decodeCallsCursor(res.NextCursor)
	require.NoError(t, err)
	assert.Equal(t, cursorVersionNoSpan, next.V, "and its next cursor stays without a window")
}

// TestCallsRejectsACursorThatDoesNotDecode pins that a cursor cut short or
// taken from the raw API is the caller's error, not a silent page 1 that
// drops the cursor's filters.
func TestCallsRejectsACursorThatDoesNotDecode(t *testing.T) {
	for _, junk := range []string{
		"cursor-page-2", // a server cursor: Calls did not hand it out
		"***",
		encodeCallsCursor("", nil, "", &testSpan),
		encodeCallsCursor("x", []string{"service"}, "", &testSpan),
		encodeCallsCursor("x", nil, "", &ResolvedWindow{From: testSpan.To, To: testSpan.From}),
		encodeCallsCursor("x", nil, "slowest", &testSpan), // not <field>_<asc|desc>
	} {
		c, r := newReplay(t, nil)
		_, err := c.Calls(context.Background(), CallsInput{Cursor: junk, Filters: Filters{Service: "prod/billing"}})
		assert.ErrorContains(t, err, "the cursor is malformed", junk)
		assert.ErrorAs(t, err, new(*InputError), junk)
		assertNoRequest(t, r, junk)
	}
}

func TestCallsRejectsAWindowBesideACursor(t *testing.T) {
	c, r := newReplay(t, nil)
	cursor := encodeCallsCursor("cursor-page-2", nil, "", &testSpan)
	for _, w := range []Window{{Since: time.Hour}, {From: time.UnixMilli(1)}, {To: time.UnixMilli(2)}} {
		_, err := c.Calls(context.Background(), CallsInput{Cursor: cursor, Window: w})
		assert.ErrorContains(t, err, "a cursor page runs over the window of page 1", "%+v", w)
		assert.ErrorAs(t, err, new(*InputError))
	}
	assertNoRequest(t, r, "window beside a cursor")
}

func TestCallsChecksFilterSyntaxBeforeAnyRequest(t *testing.T) {
	c, r := newReplay(t, nil)
	for _, f := range []Filters{{Conditions: []string{"service"}}, {Service: "billing"}, {Service: "a/b/c"}} {
		_, err := c.Calls(context.Background(), CallsInput{Filters: f})
		assert.Error(t, err, "%+v", f)
	}
	_, err := c.Calls(context.Background(), CallsInput{Limit: MaxCallsLimit + 1})
	assert.ErrorContains(t, err, "limit")
	assertNoRequest(t, r, "bad input")
}

// TestCallsPassesAConditionTheClientDoesNotKnow pins decision 7 of the plan:
// the client checks syntax only, so the server decides what is implemented.
func TestCallsPassesAConditionTheClientDoesNotKnow(t *testing.T) {
	c, r := newReplay(t, nil, reply{status: http.StatusBadRequest, fixture: "problem_invalid_request.json"})
	_, err := c.Calls(context.Background(), CallsInput{Filters: Filters{Conditions: []string{"service!=billing"}}})
	require.Error(t, err)
	assert.True(t, IsCode(err, CodeInvalidRequest))
	assert.Contains(t, err.Error(), "!= on service is not implemented", "the server's detail reaches the agent")
	assert.Len(t, r.reqs, 1)
}

func TestErrorCodes(t *testing.T) {
	for _, tc := range []struct {
		fixture string
		status  int
		code    string
		message string
	}{
		{"problem_query_too_wide.json", 400, CodeQueryTooWide, "service=<service>, retention_class=any_error, duration>1s, error=true"},
		{"problem_invalid_request.json", 400, CodeInvalidRequest, "is not implemented (invalid_request, HTTP 400)"},
		{"problem_call_not_found.json", 404, CodeCallNotFound, "aged out of retention"},
		{"problem_trace_unavailable.json", 404, CodeTraceUnavailable,
			"the collector dropped it (the trace blob was dropped at seal)"},
		{"problem_cursor_rejected.json", 400, CodeCursorRejected, "cursor expired"},
	} {
		c, r := newReplay(t, nil, reply{status: tc.status, fixture: tc.fixture})
		err := c.getJSON(context.Background(), "/calls", nil, &struct{}{})
		require.Error(t, err, tc.code)
		var apiErr *APIError
		require.True(t, errors.As(err, &apiErr), tc.code)
		assert.Equal(t, tc.code, apiErr.Code)
		assert.Equal(t, tc.status, apiErr.Status)
		assert.Contains(t, err.Error(), tc.message, tc.code)
		assert.Len(t, r.reqs, 1, "%s is not retried", tc.code)
	}
}

func TestQueryTooWideNamesTheDominantClass(t *testing.T) {
	c, _ := newReplay(t, nil, reply{status: 400, fixture: "problem_query_too_wide.json"})
	_, err := c.Calls(context.Background(), CallsInput{})
	assert.ErrorContains(t, err, "Estimated scan by class: short_clean 3072 MiB, long_clean 100 MiB")

	noFilter := &APIError{Code: CodeQueryTooWide, Detail: "estimated scan exceeds the limit"}
	assert.EqualError(t, noFilter, "the query is too wide to scan: estimated scan exceeds the limit. Shorten the window",
		"with no filter left to add, the window is what to narrow")
}

func TestReadBudgetExhaustedIsRetriedOnce(t *testing.T) {
	busy := reply{status: http.StatusServiceUnavailable, retryAfter: "0", fixture: "problem_read_budget_exhausted.json"}

	c, r := newReplay(t, nil, busy, ok("calls.json"))
	_, err := c.Calls(context.Background(), CallsInput{})
	require.NoError(t, err, "one retry after Retry-After")
	assert.Len(t, r.reqs, 2)

	c, r = newReplay(t, nil, busy, busy)
	_, err = c.Calls(context.Background(), CallsInput{})
	assert.EqualError(t, err, "the profiler is busy: the client already retried once; "+
		"narrow the query or retry later (exhausted)")
	assert.Len(t, r.reqs, 2, "no second retry")

	c, r = newReplay(t, nil, reply{status: 503, retryAfter: "60", fixture: "problem_read_budget_exhausted.json"})
	_, err = c.Calls(context.Background(), CallsInput{})
	assert.EqualError(t, err, "the profiler is busy: narrow the query or retry after 1m0s (exhausted)")
	assert.Len(t, r.reqs, 1, "a Retry-After past the cap fails at once")

	// F45 of the PR 1092 review: the delay is guidance for the next attempt,
	// not time the client already waited.
	retried := &APIError{Code: CodeReadBudgetExhausted, Detail: "exhausted", RetryAfter: 9 * time.Second, Retried: true}
	assert.EqualError(t, retried, "the profiler is busy: the client already retried once; "+
		"narrow the query or retry after 9s (exhausted)")
}

// TestReadBudgetRetryWaitsForRetryAfter pins F32 of the PR 1092 review: the
// retry starts no earlier than the server's Retry-After.
func TestReadBudgetRetryWaitsForRetryAfter(t *testing.T) {
	busy := reply{status: http.StatusServiceUnavailable, retryAfter: "1", fixture: "problem_read_budget_exhausted.json"}
	c, r := newReplay(t, nil, busy, ok("calls.json"))
	_, err := c.Calls(context.Background(), CallsInput{})
	require.NoError(t, err)
	require.Len(t, r.reqTimes, 2)
	assert.GreaterOrEqual(t, r.reqTimes[1].Sub(r.reqTimes[0]), time.Second, "the retry waits for Retry-After")
}

// TestReadBudgetRetryFitsTheDeadline pins that the client does not sleep
// into a deadline that cannot hold the retry.
func TestReadBudgetRetryFitsTheDeadline(t *testing.T) {
	busy := reply{status: http.StatusServiceUnavailable, retryAfter: "5", fixture: "problem_read_budget_exhausted.json"}
	c, r := newReplay(t, nil, busy)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	_, err := c.Calls(ctx, CallsInput{})
	assert.ErrorContains(t, err, "retry after 5s")
	assert.Len(t, r.reqs, 1)
	assert.Less(t, time.Since(start), time.Second, "no wait for a retry past the deadline")
}

func TestTransportErrorNamesTheQueryService(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	base := srv.URL
	srv.Close()
	c, err := New(base)
	require.NoError(t, err)
	_, err = c.Services(context.Background(), ServicesInput{})
	var te *TransportError
	require.ErrorAs(t, err, &te)
	assert.Equal(t, base, te.BaseURL)
	assert.Contains(t, err.Error(), "the query service at "+base+" is unreachable: ")
	assert.NotContains(t, err.Error(), "/api/v1/pods", "the request URL is not repeated")
}

// TestErrorsHideTheURLUserinfo pins F11 of the second PR 1092 review: a
// password in the URL reaches the server but no error message.
func TestErrorsHideTheURLUserinfo(t *testing.T) {
	var auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		auth = req.Header.Get("Authorization")
		http.NotFound(w, req)
	}))
	withUser := strings.Replace(srv.URL, "http://", "http://alice:s3cret@", 1)
	c, err := New(withUser)
	require.NoError(t, err)
	assert.Equal(t, srv.URL, c.BaseURL())

	_, err = c.Calls(context.Background(), CallsInput{Filters: Filters{Conditions: []string{"error=true"}}})
	require.ErrorAs(t, err, new(*FilterModelUnsupportedError))
	assert.Contains(t, err.Error(), "the query service at "+srv.URL+" predates")
	assert.NotContains(t, err.Error(), "s3cret")
	assert.NotContains(t, err.Error(), "alice")
	assert.True(t, strings.HasPrefix(auth, "Basic "), "the request still carries the userinfo")

	srv.Close()
	_, err = c.Services(context.Background(), ServicesInput{})
	var te *TransportError
	require.ErrorAs(t, err, &te)
	assert.Equal(t, srv.URL, te.BaseURL)
	assert.NotContains(t, err.Error(), "s3cret")
	assert.NotContains(t, err.Error(), "alice")
}

// TestRequestTimeoutNamesTheDeadlineThatFired pins F14 of the second PR 1092
// review: the client's own request timeout and the caller's deadline read
// differently.
func TestRequestTimeoutNamesTheDeadlineThatFired(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		select {
		case <-req.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	t.Cleanup(srv.Close)

	c, err := New(srv.URL, WithRequestTimeout(50*time.Millisecond))
	require.NoError(t, err)
	_, err = c.Services(context.Background(), ServicesInput{})
	var te *TransportError
	require.ErrorAs(t, err, &te)
	assert.Equal(t, 50*time.Millisecond, te.RequestTimeout)
	assert.EqualError(t, err, "the query service at "+srv.URL+" did not answer within the request timeout of 50ms")

	c, err = New(srv.URL, WithRequestTimeout(0))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = c.Services(ctx, ServicesInput{})
	require.ErrorAs(t, err, &te)
	assert.Zero(t, te.RequestTimeout, "the caller's deadline fired, not the client's")
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

// TestCallsFailsOnAQueryServiceThatPredatesTheFilterModel is the F1 case of
// the PR 1092 review: a v4.0.x query service drops `filter` silently, so its
// page would list unrelated calls as matches.
func TestCallsFailsOnAQueryServiceThatPredatesTheFilterModel(t *testing.T) {
	for name, config := range map[string]func(http.ResponseWriter){
		"no filter_capabilities": func(w http.ResponseWriter) { _, _ = w.Write([]byte(`{"dumps_collector_url":""}`)) },
		"no /config":             func(w http.ResponseWriter) { http.NotFound(w, nil) },
	} {
		var mu sync.Mutex
		var configs, calls int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			switch req.URL.Path {
			case "/api/v1/config":
				configs++
				config(w)
			case "/api/v1/calls":
				calls++
				_, _ = w.Write([]byte(`{"calls": [{"pk": {"pod_namespace": "prod", "pod_service": "billing",
					"pod_name": "p"}, "ts_ms": 1, "params": {"x-request-id": ["other"]}}], "next_cursor": null}`))
			}
		}))
		c, err := New(srv.URL)
		require.NoError(t, err)

		in := CallsInput{Window: Window{Since: 6 * time.Hour}, Filters: Filters{Conditions: []string{"request_id=abc123"}}}
		_, err = c.Calls(context.Background(), in)
		var unsupported *FilterModelUnsupportedError
		require.ErrorAs(t, err, &unsupported, name)
		assert.ErrorContains(t, err, "predates the filter model", name)
		_, err = c.Calls(context.Background(), in)
		assert.ErrorAs(t, err, &unsupported, name)
		assert.Zero(t, calls, "%s: no unfiltered listing is trusted", name)
		assert.Equal(t, 2, configs, "%s: an unsupported answer is not kept", name)

		res, err := c.Calls(context.Background(), CallsInput{})
		require.NoError(t, err, "%s: a listing without conditions needs no filter model", name)
		assert.Len(t, res.Calls, 1, name)
		srv.Close()
	}
}

// TestCallsRechecksAQueryServiceThatLackedTheFilterModel pins F13 of the
// second PR 1092 review: a reused client accepts filters once the query
// service is upgraded.
func TestCallsRechecksAQueryServiceThatLackedTheFilterModel(t *testing.T) {
	c, r := newReplay(t, nil, ok("calls.json"))
	current := r.config
	r.config = []byte(`{"dumps_collector_url":""}`)
	in := CallsInput{Filters: Filters{Conditions: []string{"error=true"}}}
	_, err := c.Calls(context.Background(), in)
	require.ErrorAs(t, err, new(*FilterModelUnsupportedError))

	r.mu.Lock()
	r.config = current
	r.mu.Unlock()
	_, err = c.Calls(context.Background(), in)
	require.NoError(t, err, "the upgraded service is seen")
	assert.Equal(t, 2, r.configReqs)
}

// TestFilterCapabilitiesDoNotWaitOnAnotherCallersFetch pins F12 of the second
// PR 1092 review: a call whose context ends returns at once, even while
// another call's /config request hangs.
func TestFilterCapabilitiesDoNotWaitOnAnotherCallersFetch(t *testing.T) {
	release := make(chan struct{})
	hung := make(chan struct{})
	var started atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if started.CompareAndSwap(false, true) {
			close(hung)
			<-release
		}
		http.NotFound(w, req)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })
	c, err := New(srv.URL)
	require.NoError(t, err)

	go func() { _, _ = c.filterCapabilities(context.Background()) }()
	<-hung
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_, err := c.filterCapabilities(ctx)
		done <- err
	}()
	select {
	case err := <-done:
		assert.NoError(t, err, "the second call reads /config on its own")
	case <-time.After(5 * time.Second):
		t.Fatal("the second call waits on the first one's /config request")
	}
}

func TestCallsChecksTheFilterModelOncePerClient(t *testing.T) {
	c, r := newReplay(t, nil, ok("calls.json"), ok("calls.json"))
	for range 2 {
		_, err := c.Calls(context.Background(), CallsInput{Filters: Filters{Conditions: []string{"error=true"}}})
		require.NoError(t, err)
	}
	assert.Equal(t, 1, r.configReqs)
	assert.Len(t, r.reqs, 2)
}

// TestEmptyCallsNameTheFieldsMatchedAsParams covers a misspelled field: it
// is a valid call-param condition that finds nothing, so the empty page
// says so and names the nearest built-in field.
func TestEmptyCallsNameTheFieldsMatchedAsParams(t *testing.T) {
	empty := reply{status: http.StatusOK, body: []byte(`{"calls": [], "next_cursor": null}`)}
	c, _ := newReplay(t, nil, empty, ok("calls.json"))
	res, err := c.Calls(context.Background(), CallsInput{Filters: Filters{
		Conditions: []string{"requst_id=abc", "service=billing", "Durration>1s"},
	}})
	require.NoError(t, err)
	assert.Equal(t, []ParamField{
		{Name: "requst_id", NearestField: "request_id"},
		{Name: "Durration", NearestField: "duration"},
	}, res.ParamFields)

	res, err = c.Calls(context.Background(), CallsInput{Filters: Filters{Conditions: []string{"requst_id=abc"}}})
	require.NoError(t, err)
	assert.NotEmpty(t, res.Calls)
	assert.Empty(t, res.ParamFields, "a page with calls needs no hint")
}

func TestTruncateKeepsUTF8Valid(t *testing.T) {
	s := strings.Repeat("é", 10) // 2 bytes each
	got := truncate(s, 5)
	assert.Equal(t, "éé...", got)
	assert.True(t, utf8.ValidString(got))
	assert.Equal(t, "abc", truncate("abc", 5))
}

func TestNonProblemErrorKeepsTheStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		http.Error(w, "bad gateway from the ingress", http.StatusBadGateway)
	}))
	defer srv.Close()
	c, err := New(srv.URL)
	require.NoError(t, err)
	_, err = c.Services(context.Background(), ServicesInput{})
	assert.ErrorContains(t, err, "bad gateway from the ingress (HTTP 502)")
}

func TestCredentialIsAttachedWhenPresent(t *testing.T) {
	c, r := newReplay(t, nil, ok("pods.json"), ok("pods.json"))
	_, err := c.Services(context.Background(), ServicesInput{})
	require.NoError(t, err)
	assert.Empty(t, r.reqs[0].Header.Get("Authorization"), "v1 sends no credential by default")

	_, err = c.Services(WithCredential(context.Background(), "Bearer t0ken"), ServicesInput{})
	require.NoError(t, err)
	assert.Equal(t, "Bearer t0ken", r.reqs[1].Header.Get("Authorization"), "the caller's own credential is forwarded")
}

type staticCredential string

func (s staticCredential) Credential(context.Context) (string, error) { return string(s), nil }

func TestCredentialSourceCanBeReplaced(t *testing.T) {
	c, r := newReplay(t, []Option{WithCredentialSource(staticCredential("Bearer service"))}, ok("pods.json"))
	_, err := c.Services(context.Background(), ServicesInput{})
	require.NoError(t, err)
	assert.Equal(t, "Bearer service", r.reqs[0].Header.Get("Authorization"))
}

type credentialFunc func(context.Context) (string, error)

func (f credentialFunc) Credential(ctx context.Context) (string, error) { return f(ctx) }

// TestCredentialLookupRunsUnderTheRequestTimeout pins F47 of the PR 1092
// review: a context-aware lookup cannot outlast the request timeout.
func TestCredentialLookupRunsUnderTheRequestTimeout(t *testing.T) {
	var deadline time.Time
	var hasDeadline bool
	lookup := credentialFunc(func(ctx context.Context) (string, error) {
		deadline, hasDeadline = ctx.Deadline()
		return "", nil
	})
	c, _ := newReplay(t, []Option{WithCredentialSource(lookup), WithRequestTimeout(time.Minute)}, ok("pods.json"))
	_, err := c.Services(context.Background(), ServicesInput{})
	require.NoError(t, err)
	require.True(t, hasDeadline, "the lookup sees the request timeout")
	assert.WithinDuration(t, time.Now().Add(time.Minute), deadline, 10*time.Second)
}

// TestServicesKeepsThePartialWarning pins F46 of the PR 1092 review: a pod
// that survived and the source that failed both reach the result.
func TestServicesKeepsThePartialWarning(t *testing.T) {
	body := []byte(`{"pods": [{"namespace": "prod", "service": "billing", "pod": "billing-7f8c",
		"restart_time_ms": 1760420000000, "time_min_ms": 1760431000000, "time_max_ms": 1760433600000}],
		"partial": true, "partial_reasons": ["collector 10.0.0.7 pods: timeout"]}`)
	c, _ := newReplay(t, nil, reply{status: http.StatusOK, body: body})
	res, err := c.Services(context.Background(), ServicesInput{})
	require.NoError(t, err)
	require.Len(t, res.Namespaces, 1)
	require.Len(t, res.Namespaces[0].Services, 1)
	assert.Equal(t, "billing-7f8c", res.Namespaces[0].Services[0].Pods[0].Name)
	assert.Equal(t, []string{"collector 10.0.0.7 pods: timeout"}, res.Partial)
}

func TestAuthorizerSeesTheNamespacesOfTheConditions(t *testing.T) {
	var seen [][]string
	deny := errors.New("not allowed")
	authorize := func(_ context.Context, namespaces []string) error {
		seen = append(seen, namespaces)
		if len(namespaces) == 0 {
			return deny
		}
		return nil
	}
	c, r := newReplay(t, []Option{WithAuthorizer(authorize)}, ok("calls.json"))
	_, err := c.Calls(context.Background(), CallsInput{Filters: Filters{
		Conditions: []string{"namespace in prod,stage", "service!=x"}, Service: "prod/billing",
	}})
	require.NoError(t, err)
	_, err = c.Services(context.Background(), ServicesInput{})
	assert.ErrorIs(t, err, deny)
	assert.Equal(t, [][]string{{"prod", "stage"}, nil}, seen)
	assert.Len(t, r.reqs, 1, "a denied operation sends nothing")
}

func TestCallRefRoundTrip(t *testing.T) {
	ref := CallRef{
		PK: model.PK{PodNamespace: "prod", PodService: "billing", PodName: "billing-7f8c", RestartTimeMs: 1,
			TraceFileIndex: 5, BufferOffset: 12340, RecordIndex: 2},
		TsMs: 1760433000123, RetentionClass: model.RetentionAnyError,
	}
	got, err := ParseCallRef(" " + ref.String() + " ")
	require.NoError(t, err)
	assert.Equal(t, ref, got)

	for _, bad := range []string{"", "abc", "a@b", "prod:billing:p:1:5:1:2@x@any_error", "prod:billing:p:1:5:1:2@1@hot", "p:1@1@any_error"} {
		_, err := ParseCallRef(bad)
		assert.Error(t, err, bad)
	}
}

func TestParseWindowAndResolve(t *testing.T) {
	now := time.Date(2026, 10, 14, 12, 0, 0, 0, time.UTC)
	clock.As(now, func() {
		resolve := func(since, from, to string) ResolvedWindow {
			w, err := ParseWindow(since, from, to)
			require.NoError(t, err)
			r, err := w.Resolve()
			require.NoError(t, err)
			return r
		}
		assert.Equal(t, ResolvedWindow{now.Add(-time.Hour), now}, resolve("", "", ""), "the default is the last hour")
		assert.Equal(t, ResolvedWindow{now.Add(-30 * time.Minute), now}, resolve("30m", "", ""))
		assert.Equal(t, ResolvedWindow{now.Add(-48 * time.Hour), now}, resolve("2d", "", ""))
		assert.Equal(t, ResolvedWindow{now.Add(-2 * time.Hour), now.Add(-time.Hour)},
			resolve("1h", "", "2026-10-14T11:00:00Z"), "since counts back from to")
		assert.Equal(t, ResolvedWindow{now.Add(-3 * time.Hour), now},
			resolve("", "2026-10-14T09:00:00Z", ""), "to defaults to now")
		assert.Equal(t, ResolvedWindow{time.UnixMilli(1760430000000).UTC(), time.UnixMilli(1760433600000).UTC()},
			resolve("", "1760430000000", "1760433600000"), "Unix milliseconds")
	})

	for _, in := range [][3]string{{"1h", "1760430000000", ""}, {"soon", "", ""}, {"-1h", "", ""}, {"", "yesterday", ""}} {
		_, err := ParseWindow(in[0], in[1], in[2])
		assert.Error(t, err, "%v", in)
	}
	w, err := ParseWindow("", "2026-10-14T12:00:00Z", "2026-10-14T11:00:00Z")
	require.NoError(t, err)
	_, err = w.Resolve()
	assert.ErrorContains(t, err, "ends")
}

func TestCallTraceIDReadsEveryTraceParam(t *testing.T) {
	for _, tc := range []struct {
		name   string
		params map[string][]string
		want   string
	}{
		{"shared name", map[string][]string{"trace.id": {"t1"}}, "t1"},
		{"Brave only", map[string][]string{"brave.trace_id": {"t2"}}, "t2"},
		{"B3 only", map[string][]string{"X-B3-TraceId": {"t3"}}, "t3"},
		{"shared name first", map[string][]string{"X-B3-TraceId": {"t3"}, "trace.id": {"t1"}}, "t1"},
		{"empty value skipped", map[string][]string{"trace.id": {""}, "brave.trace_id": {"t2"}}, "t2"},
		{"none", map[string][]string{"x-request-id": {"r1"}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, toCall(model.CallJSON{Params: tc.params}).TraceID)
		})
	}
}

func TestCallRequestIDReadsTheRequestIDParams(t *testing.T) {
	for _, name := range model.RequestIDParams {
		assert.Equal(t, "r1", toCall(model.CallJSON{Params: map[string][]string{name: {"r1"}}}).RequestID, name)
	}
}
