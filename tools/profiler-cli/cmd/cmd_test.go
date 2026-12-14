package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Netcracker/qubership-profiler-backend/libs/calltree"
	"github.com/Netcracker/qubership-profiler-backend/libs/insight"
	"github.com/Netcracker/qubership-profiler-backend/libs/query/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// served records the requests of a test server: the last one, and the
// query of each by path. Hotspots fetches trees at once, so writes lock.
type served struct {
	mu     sync.Mutex
	last   *http.Request
	byPath map[string][]url.Values
}

// serve answers /api/v1/pods, /api/v1/calls, and /api/v1/stats (by grouping)
// from testdata, /api/v1/config as a query service with the filter model, a
// call's /tree with sampleTree, and records the last query.
func serve(t *testing.T) (string, *http.Request) {
	u, rec := serveRecorded(t)
	return u, rec.last
}

func TestCallsJSONKeepsTheRecordedValues(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"calls": [{"pk": {"pod_namespace": "prod", "pod_service": "billing",
			"pod_name": "p"}, "ts_ms": 1, "params": {"x-request-id": ["a\tb"]}}], "next_cursor": null}`))
	}))
	t.Cleanup(srv.Close)
	out, err := run(t, "calls", "--url", srv.URL, "--json")
	require.NoError(t, err)
	var res insight.CallsResult
	require.NoError(t, json.Unmarshal([]byte(out), &res))
	require.Len(t, res.Calls, 1)
	assert.Equal(t, "a\tb", res.Calls[0].RequestID)
}

func serveRecorded(t *testing.T) (string, *served) {
	t.Helper()
	rec := &served{last: &http.Request{}, byPath: map[string][]url.Values{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.mu.Lock()
		*rec.last = *r.Clone(context.Background())
		rec.byPath[r.URL.Path] = append(rec.byPath[r.URL.Path], r.URL.Query())
		rec.mu.Unlock()
		if strings.HasSuffix(r.URL.Path, "/tree") {
			_, _ = w.Write(calltree.Encode(sampleTree()))
			return
		}
		if r.URL.Path == "/api/v1/config" {
			_ = json.NewEncoder(w).Encode(map[string]any{"filter_capabilities": model.Capabilities()})
			return
		}
		name := map[string]string{"/api/v1/pods": "pods.json", "/api/v1/calls": "calls.json"}[r.URL.Path]
		if r.URL.Path == "/api/v1/stats" {
			name = "stats_" + r.URL.Query().Get("group_by") + ".json"
		}
		if name == "" {
			http.NotFound(w, r)
			return
		}
		body, err := os.ReadFile(filepath.Join("testdata", name))
		require.NoError(t, err)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, rec
}

// sampleTree is a call tree whose node IDs follow the comments.
func sampleTree() *calltree.Tree {
	leaf := func(method int, ms int64) *calltree.Node {
		return &calltree.Node{MethodIdx: method, DurationMs: ms, SelfDurationMs: ms, Executions: 1, SelfExecutions: 1}
	}
	return &calltree.Tree{
		Methods: []string{"a.Main.run", "a.Repo.load", "a.Jdbc.execute"},
		Root: &calltree.Node{ // #0
			MethodIdx: 0, DurationMs: 1000, SelfDurationMs: 100, Executions: 5, SelfExecutions: 1,
			Children: []*calltree.Node{
				{ // #1
					MethodIdx: 1, DurationMs: 600, SelfDurationMs: 100, Executions: 2, SelfExecutions: 1,
					Children: []*calltree.Node{leaf(2, 500)}, // #2
				},
				{ // #3
					MethodIdx: 1, DurationMs: 300, SelfDurationMs: 50, Executions: 2, SelfExecutions: 1,
					Children: []*calltree.Node{leaf(2, 250)}, // #4
				},
			},
		},
	}
}

func run(t *testing.T, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	root := NewRoot(&out)
	root.SetArgs(args)
	root.SetErr(&bytes.Buffer{})
	err := root.ExecuteContext(context.Background())
	return out.String(), err
}

func TestCallsCommandSendsFlagsAsConditions(t *testing.T) {
	url, last := serve(t)
	out, err := run(t, "calls", "--url", url, "--since", "30m", "--service", "prod/billing",
		"--filter", "request_id=abc123", "--filter", "duration>1s", "--limit", "5")
	require.NoError(t, err)
	q := last.URL.Query()
	assert.Equal(t, []string{"request_id=abc123", "duration>1s", "namespace=prod", "service=billing"}, q["filter"])
	assert.Equal(t, "5", q.Get("limit"))
	assert.Contains(t, out, "request_id=abc123")

	// The printed cursor continues the listing under the same filters, and
	// the window of page 1 stays with the server's cursor.
	_, token, found := strings.Cut(out, "More calls: --cursor ")
	require.True(t, found, out)
	_, err = run(t, "calls", "--url", url, "--cursor", strings.TrimSpace(token))
	require.NoError(t, err)
	q = last.URL.Query()
	assert.Equal(t, "cursor-page-2", q.Get("cursor"))
	assert.ElementsMatch(t, []string{"request_id=abc123", "duration>1s", "namespace=prod", "service=billing"}, q["filter"])
	assert.Empty(t, q.Get("from"))
}

func TestCallsCommandSendsTheOrder(t *testing.T) {
	url, last := serve(t)
	_, err := run(t, "calls", "--url", url, "--since", "1h", "--order", "duration_desc")
	require.NoError(t, err)
	assert.Equal(t, "duration_desc", last.URL.Query().Get("order"))

	_, err = run(t, "calls", "--url", url, "--since", "1h")
	require.NoError(t, err)
	assert.False(t, last.URL.Query().Has("order"), "the default sends no order")

	_, err = run(t, "calls", "--url", url, "--since", "1h", "--order", "cpu_asc")
	require.NoError(t, err)
	assert.Equal(t, "cpu_asc", last.URL.Query().Get("order"), "the server decides which orders work")

	_, err = run(t, "calls", "--url", url, "--order", "slowest")
	assert.ErrorContains(t, err, "order must be <field>_asc or <field>_desc")
}

func TestJSONFlagPrintsTheTypedResult(t *testing.T) {
	url, _ := serve(t)
	out, err := run(t, "services", "--url", url, "--json")
	require.NoError(t, err)
	var res insight.ServicesResult
	require.NoError(t, json.Unmarshal([]byte(out), &res))
	assert.Len(t, res.Namespaces, 2)
}

func TestURLComesFromTheEnvironment(t *testing.T) {
	url, _ := serve(t)
	t.Setenv(urlEnv, url)
	_, err := run(t, "services")
	assert.NoError(t, err)

	t.Setenv(urlEnv, "")
	_, err = run(t, "services")
	assert.ErrorContains(t, err, "set --url or PROFILER_URL")
}

func TestCommandErrors(t *testing.T) {
	url, _ := serve(t)
	for _, args := range [][]string{
		{"calls", "--url", url, "--since", "1h", "--from", "1760430000000"},
		{"calls", "--url", url, "--filter", "service"},
		{"explain", "--url", url},
		{"explain", "--url", url, "not-a-ref"},
		{"explain", "--url", url, "--node", "1", "--focus", "Repo", explainRef},
		{"explain", "--url", url, "--node", "-1", explainRef},
		{"explain", "--url", url, "--node", "5", explainRef},
		{"explain", "--url", url, "--max-nodes", "0", explainRef},
		{"calls", "--url", url, "--limit", "0"},
		{"calls", "--url", url, "--cursor", "not-a-cursor"},
		{"calls", "--url", url, "--cursor", "x", "--since", "6h"},
		{"calls", "--url", url, "--no-such-flag"},
		{"calls", "--url", url, "extra"},
		{"nope"},
	} {
		_, err := run(t, args...)
		assert.Error(t, err, "%v", args)
		var stderr bytes.Buffer
		assert.Equal(t, 2, Run(context.Background(), args, io.Discard, &stderr), "%v: %s", args, stderr.String())
	}
}

func TestCallsRejectsAWindowBesideACursor(t *testing.T) {
	url, _ := serve(t)
	out, err := run(t, "calls", "--url", url, "--cursor", "x", "--from", "1760430000000")
	assert.EqualError(t, err, "--from does not apply with --cursor: the page runs over the window of page 1; "+
		"drop --from, or drop --cursor to start a new listing")
	assert.Empty(t, out)
}

func TestExplainWithoutARefNamesTheRefColumn(t *testing.T) {
	_, err := run(t, "explain", "--url", "http://localhost:1")
	assert.EqualError(t, err, "explain takes one <call-ref>, the REF column of profiler calls")
}

// runCode runs the CLI as main does and returns the exit code, stdout, and
// stderr.
func runCode(args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

// TestExitCodesTellTheFailuresApart checks the numbers the root help and the
// skill document, not the constants, so renumbering a constant fails here.
func TestExitCodesTellTheFailuresApart(t *testing.T) {
	url, _ := serve(t)
	code, _, _ := runCode("services", "--url", url)
	assert.Equal(t, 0, code)

	code, _, stderr := runCode("calls", "--url", url, "--since", "soon")
	assert.Equal(t, 2, code, stderr)

	old := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(old.Close)
	code, _, stderr = runCode("calls", "--url", old.URL, "--filter", "error=true")
	assert.Equal(t, 1, code, stderr)
	assert.Contains(t, stderr, "predates the filter model")

	dead := httptest.NewServer(http.NotFoundHandler())
	dead.Close()
	code, _, stderr = runCode("services", "--url", dead.URL)
	assert.Equal(t, 3, code)
	assert.Contains(t, stderr, "profiler: the query service at "+dead.URL+" is unreachable: ")
	assert.Contains(t, stderr, "; check --url or PROFILER_URL, and that the port-forward to the query service is running")

	tooWide := problemServer(t, http.StatusBadRequest, nil, `{"title": "query too wide", "status": 400,
		"code": "query_too_wide", "detail": "too wide", "suggested_filters": ["service"], "estimated_bytes": 1048576}`)
	code, _, _ = runCode("calls", "--url", tooWide)
	assert.Equal(t, 4, code)
}

// problemServer answers every request with one problem response.
func problemServer(t *testing.T, status int, header http.Header, body string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for k, v := range header {
			w.Header()[k] = v
		}
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestJSONFailureIsAnObjectOnStderr(t *testing.T) {
	tooWide := problemServer(t, http.StatusBadRequest, nil, `{"title": "query too wide", "status": 400,
		"code": "query_too_wide", "detail": "too wide", "suggested_filters": ["service"], "estimated_bytes": 1048576}`)
	code, stdout, stderr := runCode("calls", "--url", tooWide, "--json")
	assert.Equal(t, 4, code)
	assert.Empty(t, stdout)
	var f map[string]any
	require.NoError(t, json.Unmarshal([]byte(stderr), &f), stderr)
	assert.Equal(t, "query_too_wide", f["code"])
	assert.Equal(t, []any{"service"}, f["suggested_filters"])
	assert.Equal(t, float64(1048576), f["estimated_bytes"])
	assert.Equal(t, float64(4), f["exit_code"])
	assert.Contains(t, f["message"], "the query is too wide to scan")

	busy := problemServer(t, http.StatusServiceUnavailable, http.Header{"Retry-After": {"60"}},
		`{"title": "busy", "status": 503, "code": "read_budget_exhausted", "detail": "exhausted"}`)
	_, _, stderr = runCode("services", "--url", busy, "--json")
	require.NoError(t, json.Unmarshal([]byte(stderr), &f), stderr)
	assert.Equal(t, float64(60), f["retry_after_seconds"])

	code, stdout, stderr = runCode("calls", "--json", "--limit", "0", "--url", tooWide)
	assert.Equal(t, 2, code)
	assert.Empty(t, stdout)
	require.NoError(t, json.Unmarshal([]byte(stderr), &f), stderr)
	assert.Equal(t, "usage_error", f["code"])
	assert.Equal(t, float64(2), f["exit_code"])

	old := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(old.Close)
	code, _, stderr = runCode("calls", "--url", old.URL, "--filter", "error=true", "--json")
	assert.Equal(t, 1, code)
	f = map[string]any{}
	require.NoError(t, json.Unmarshal([]byte(stderr), &f), stderr)
	assert.Equal(t, "filter_model_unsupported", f["code"])
	assert.Equal(t, float64(1), f["exit_code"])
}

// TestJSONFailureCoversErrorsBeforeTheFlagsParse pins F19 of the second PR
// 1092 review: cobra fails on an unknown command or flag before it reads
// --json, and the failure is JSON all the same.
func TestJSONFailureCoversErrorsBeforeTheFlagsParse(t *testing.T) {
	for _, args := range [][]string{
		{"nope", "--json"},
		{"calls", "--no-such-flag", "--json"},
		{"calls", "--no-such-flag", "--json=true"},
	} {
		code, stdout, stderr := runCode(args...)
		assert.Equal(t, 2, code, "%v", args)
		assert.Empty(t, stdout, "%v", args)
		var f map[string]any
		require.NoError(t, json.Unmarshal([]byte(stderr), &f), "%v: %s", args, stderr)
		assert.Equal(t, "usage_error", f["code"], "%v", args)
		assert.Equal(t, float64(2), f["exit_code"], "%v", args)
	}
	for _, args := range [][]string{
		{"nope", "--json=false"},
		{"nope", "--json", "--json=false"},
		{"nope", "--", "--json"},
	} {
		code, _, stderr := runCode(args...)
		assert.Equal(t, 2, code, "%v", args)
		assert.True(t, strings.HasPrefix(stderr, "profiler: "), "%v: %s", args, stderr)
	}
}

// TestFailuresHideTheURLPassword pins F11 of the second PR 1092 review: the
// userinfo of --url reaches neither the text nor the JSON failure.
func TestFailuresHideTheURLPassword(t *testing.T) {
	dead := httptest.NewServer(http.NotFoundHandler())
	dead.Close()
	withUser := strings.Replace(dead.URL, "http://", "http://alice:s3cret@", 1)
	for _, extra := range [][]string{nil, {"--json"}} {
		code, _, stderr := runCode(append([]string{"services", "--url", withUser}, extra...)...)
		assert.Equal(t, 3, code)
		assert.Contains(t, stderr, dead.URL)
		assert.NotContains(t, stderr, "s3cret", "%v", extra)
		assert.NotContains(t, stderr, "alice", "%v", extra)
	}

	old := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(old.Close)
	withUser = strings.Replace(old.URL, "http://", "http://alice:s3cret@", 1)
	for _, extra := range [][]string{nil, {"--json"}} {
		code, _, stderr := runCode(append([]string{"calls", "--url", withUser, "--filter", "error=true"}, extra...)...)
		assert.Equal(t, 1, code)
		assert.Contains(t, stderr, "predates the filter model")
		assert.NotContains(t, stderr, "s3cret", "%v", extra)
		assert.NotContains(t, stderr, "alice", "%v", extra)
	}
}

// TestTimeoutMessageNamesTheDeadlineThatFired pins F14 of the second PR 1092
// review: a request timeout is not reported as the command's --timeout.
func TestTimeoutMessageNamesTheDeadlineThatFired(t *testing.T) {
	flags := &rootFlags{timeout: 5 * time.Minute, started: true}
	f := describe(&insight.TransportError{
		BaseURL: "http://q:8080", RequestTimeout: time.Minute, Err: context.DeadlineExceeded,
	}, flags)
	assert.Equal(t, "timeout", f.Code)
	assert.Equal(t, 3, f.ExitCode)
	assert.Equal(t, "the query service at http://q:8080 did not answer within the request timeout of 1m0s; "+
		"narrow the query, or retry", f.Message)
	assert.NotContains(t, f.Message, "--timeout")

	f = describe(&insight.TransportError{BaseURL: "http://q:8080", Err: context.DeadlineExceeded}, flags)
	assert.Equal(t, "the command did not finish within the timeout of 5m0s; narrow the query, "+
		"or raise --timeout or PROFILER_TIMEOUT", f.Message)
}

func TestTimeoutBoundsTheCommand(t *testing.T) {
	hang := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	t.Cleanup(hang.Close)
	start := time.Now()
	code, _, stderr := runCode("services", "--url", hang.URL, "--timeout", "200ms")
	assert.Equal(t, 3, code)
	assert.Contains(t, stderr, "did not finish within the timeout of 200ms")
	assert.Less(t, time.Since(start), 5*time.Second)

	t.Setenv(timeoutEnv, "150ms")
	code, _, stderr = runCode("services", "--url", hang.URL)
	assert.Equal(t, 3, code)
	assert.Contains(t, stderr, "within the timeout of 150ms")

	t.Setenv(timeoutEnv, "soon")
	code, _, _ = runCode("services", "--url", hang.URL)
	assert.Equal(t, 2, code)
}

func TestServicesFilterHelpNamesTheIdentityFields(t *testing.T) {
	out, err := run(t, "services", "--help")
	require.NoError(t, err)
	assert.Contains(t, out, "namespace, service, or pod condition, such as 'service in billing,orders'")
	assert.NotContains(t, out, "duration>1s")

	out, err = run(t, "calls", "--help")
	require.NoError(t, err)
	assert.Contains(t, out, "method                    =, !=, =~, !~")
}

func TestEmptyCallsNameTheNearestField(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/config" {
			_ = json.NewEncoder(w).Encode(map[string]any{"filter_capabilities": model.Capabilities()})
			return
		}
		_, _ = w.Write([]byte(`{"calls": [], "next_cursor": null}`))
	}))
	t.Cleanup(srv.Close)
	out, err := run(t, "calls", "--url", srv.URL, "--filter", "requst_id=abc")
	require.NoError(t, err)
	assert.Equal(t, "No calls match.\n\"requst_id\" is not a built-in field, so it matched a call parameter of that name; "+
		"the nearest built-in field is request_id.\n", out[strings.Index(out, "No calls"):])

	out, err = run(t, "calls", "--url", srv.URL, "--filter", "requst_id=abc", "--json")
	require.NoError(t, err)
	assert.Contains(t, out, `"nearest_field": "request_id"`)
}

func TestExplainThresholdZeroIsHonored(t *testing.T) {
	url, _ := serve(t)
	out, err := run(t, "explain", "--url", url, "--threshold", "0.5", explainRef)
	require.NoError(t, err)
	assert.Contains(t, out, "1 nodes under 50% of 1000 ms are hidden; a lower --threshold shows them",
		"the 300 ms node is under half")

	out, err = run(t, "explain", "--url", url, "--threshold", "0", explainRef)
	require.NoError(t, err)
	assert.NotContains(t, out, "Notes:", "0 is not replaced by the default")
	assert.Contains(t, out, "#3 a.Repo.load")
}

const explainRef = "prod:billing:billing-7f8c:1760420000000:5:12340:0@1760433000123@any_error"

func TestExplainCommandFocusesOnANode(t *testing.T) {
	url, _ := serve(t)
	out, err := run(t, "explain", "--url", url, "--focus", "Repo.load", explainRef)
	require.NoError(t, err)
	assert.Contains(t, out, "Focus: #1 a.Repo.load\n", "the text focus takes the slower match")
	assert.Contains(t, out, "To explain another, pass its node ID to --node: 3 (300 ms)")

	out, err = run(t, "explain", "--url", url, "--node", "3", explainRef)
	require.NoError(t, err)
	assert.Contains(t, out, "Focus: #3 a.Repo.load\n")
	assert.Contains(t, out, "\n#3 a.Repo.load  300, 50, x1\n  #4 a.Jdbc.execute  250, 250, x1\n")

	out, err = run(t, "explain", "--url", url, "--node", "3", "--json", explainRef)
	require.NoError(t, err)
	var res insight.ExplainResult
	require.NoError(t, json.Unmarshal([]byte(out), &res))
	assert.Equal(t, 3, res.FocusNode)
	assert.Equal(t, 3, res.HotPath.Node)
	assert.Contains(t, out, `"focus_node": 3`)
}

func TestHotspotsCommandSendsTheGroupingAndLabelsTheSample(t *testing.T) {
	u, rec := serveRecorded(t)
	out, err := run(t, "hotspots", "--url", u, "--service", "prod/billing", "--since", "1h",
		"--group-by", "method", "--limit", "5", "--order", "count_desc", "--sample", "2")
	require.NoError(t, err)
	q := rec.byPath["/api/v1/stats"][0]
	assert.Equal(t, "method", q.Get("group_by"))
	assert.Equal(t, "5", q.Get("limit"))
	assert.Equal(t, "count_desc", q.Get("order"))
	assert.Equal(t, []string{"namespace=prod", "service=billing"}, q["filter"])
	calls := rec.byPath["/api/v1/calls"][0]
	assert.Equal(t, "duration_desc", calls.Get("order"))
	assert.Equal(t, "2", calls.Get("limit"))

	assert.Contains(t, out, "Exact, over all 2 calls (1 errors): 1 method groups, ranked by count_desc.")
	assert.Contains(t, out, "Sampled, not exact: methods and SQL from the trees of the 2 slowest of 2 calls under the filters; 1 trees merged.")
	assert.Contains(t, out, "Skipped: 1 calls have no tree (buffer_full)")
	assert.Contains(t, out, "a.Jdbc.execute")
}

func TestTimelineCommandSendsTheBuckets(t *testing.T) {
	u, rec := serveRecorded(t)
	out, err := run(t, "timeline", "--url", u, "--service", "prod/billing", "--since", "1h", "--buckets", "2")
	require.NoError(t, err)
	q := rec.byPath["/api/v1/stats"][0]
	assert.Equal(t, "time", q.Get("group_by"))
	assert.Equal(t, "2", q.Get("buckets"))
	assert.Contains(t, out, "2 calls, 1 errors, in 2 buckets of 30m0s.")
}

func TestCompareCommandPlacesTheBaseline(t *testing.T) {
	u, rec := serveRecorded(t)
	out, err := run(t, "compare", "--url", u, "--service", "prod/billing",
		"--from", "1760430000000", "--to", "1760433600000", "--baseline-shift", "1d")
	require.NoError(t, err)
	var froms []string
	for _, q := range rec.byPath["/api/v1/stats"] {
		froms = append(froms, q.Get("from")+".."+q.Get("to"))
	}
	assert.ElementsMatch(t, []string{"1760430000000..1760433600000", "1760343600000..1760347200000"}, froms)
	assert.Contains(t, out, "Compared, the largest change in time per minute first:")
	assert.Contains(t, out, "no group got slower by 20% or more and none is new")

	for _, args := range [][]string{
		{"compare", "--url", u, "--baseline-from", "1760340000000"},
		{"compare", "--url", u, "--baseline-shift", "1d", "--baseline-from", "1", "--baseline-to", "2"},
		{"compare", "--url", u, "--baseline-shift", "soon"},
	} {
		_, err := run(t, args...)
		assert.Error(t, err, "%v", args)
	}
}
