package render_test

import (
	"bytes"
	"flag"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Netcracker/qubership-profiler-backend/libs/insight"
	"github.com/Netcracker/qubership-profiler-backend/libs/insight/render"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// cliMore is the next-page line the profiler CLI prints.
const cliMore = "More calls: --cursor %s"

var update = flag.Bool("update", false, "rewrite the golden files")

// golden compares text with testdata/<name>.golden; -update rewrites it.
func golden(t *testing.T, name, text string) {
	t.Helper()
	path := filepath.Join("testdata", name+".golden")
	if *update {
		require.NoError(t, os.WriteFile(path, []byte(text), 0o644))
	}
	want, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, string(want), text)
}

var (
	t0     = time.Date(2026, 10, 14, 11, 0, 0, 0, time.UTC)
	window = insight.ResolvedWindow{From: t0, To: t0.Add(time.Hour)}
)

func TestServicesText(t *testing.T) {
	var b bytes.Buffer
	require.NoError(t, render.Services(&b, insight.ServicesResult{
		Window: window,
		Namespaces: []insight.Namespace{{Name: "prod", Services: []insight.Service{
			{Name: "billing", Pods: []insight.Pod{{Name: "billing-7f8c", Restarts: []insight.Restart{
				{StartedAt: t0.Add(-8 * time.Hour), FirstCall: t0, LastCall: t0.Add(10 * time.Minute)},
				{StartedAt: t0.Add(15 * time.Minute), FirstCall: t0.Add(16 * time.Minute), LastCall: t0.Add(time.Hour)},
			}}}},
			{Name: "orders", Pods: []insight.Pod{{Name: "orders-5d9c", Restarts: []insight.Restart{
				{StartedAt: t0.Add(-24 * time.Hour), FirstCall: t0, LastCall: t0.Add(time.Hour)},
			}}}},
		}}},
		Partial: []string{"s3 list pods/v1/2026/10/14/: timeout"},
	}))
	golden(t, "services", b.String())

	b.Reset()
	require.NoError(t, render.Services(&b, insight.ServicesResult{Window: window}))
	assert.Contains(t, b.String(), "No pods have profiling data in the window.")
}

func sampleCalls() []insight.Call {
	return []insight.Call{
		{
			Ref: "prod:billing:billing-7f8c:1760420000000:5:12340:0@1760433000123@any_error", Start: t0.Add(50 * time.Minute),
			DurationMs: 2470, Method: "void com.example.Billing.charge(long) (Billing.java) [billing.jar]",
			Namespace: "prod", Service: "billing", Pod: "billing-7f8c", CPUMs: 310, WaitMs: 1900, QueueWaitMs: 15,
			SuspendMs: 120, Error: true, RequestID: "abc123", TraceID: "4bf92f3577b34da6a3ce929d0e0e4736",
			HTTP: "POST http://billing:8080/charges",
		},
		{
			Ref: "prod:billing:billing-7f8c:1760420000000:5:9000:1@1760432000000@short_clean", Start: t0.Add(33 * time.Minute),
			DurationMs: 12, Method: "com.example.Health.check", Namespace: "prod", Service: "billing", Pod: "billing-7f8c",
			CPUMs: 1, Truncated: "buffer_full",
		},
	}
}

func TestCallsText(t *testing.T) {
	var b bytes.Buffer
	require.NoError(t, render.Calls(&b, insight.CallsResult{
		Window: &window, Calls: sampleCalls(), NextCursor: "cursor-page-2",
	}, cliMore))
	golden(t, "calls", b.String())

	b.Reset()
	require.NoError(t, render.Calls(&b, insight.CallsResult{Restarted: true, Window: &window}, cliMore))
	assert.Contains(t, b.String(), "The cursor was stale")
	assert.Contains(t, b.String(), "No calls match.")

	// F31 of the PR 1092 review: an empty page that still has a cursor is
	// not an empty listing.
	b.Reset()
	require.NoError(t, render.Calls(&b, insight.CallsResult{Window: &window, NextCursor: "cursor-page-2"}, cliMore))
	assert.NotContains(t, b.String(), "No calls match.")
	assert.Contains(t, b.String(), "No calls on this page; follow the cursor below")
	assert.Contains(t, b.String(), "More calls: --cursor cursor-page-2")
}

// TestCallsTextEscapesControlCharacters pins F18 of the second PR 1092
// review: a tab in a recorded ID stays inside one IDS cell, and an escape
// sequence reaches the terminal as text.
func TestCallsTextEscapesControlCharacters(t *testing.T) {
	call := sampleCalls()[1]
	call.RequestID, call.TraceID, call.HTTP = "a\tb", "\x1b[31mred", "GET /x\ny"
	var b bytes.Buffer
	require.NoError(t, render.Calls(&b, insight.CallsResult{Calls: []insight.Call{call}}, cliMore))
	text := b.String()
	assert.NotContains(t, text, "\t")
	assert.NotContains(t, text, "\x1b")
	lines := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	require.Len(t, lines, 2, text)
	assert.Contains(t, lines[1], `request_id=a\tb trace_id=\x1b[31mred GET /x\ny no tree (buffer_full)`)
	assert.Equal(t, strings.Index(lines[0], "REF"), strings.Index(lines[1], call.Ref), "the REF column stays aligned")
}

func TestExplainText(t *testing.T) {
	call := sampleCalls()[0]
	var b bytes.Buffer
	require.NoError(t, render.Explain(&b, insight.ExplainResult{
		Call:      &call,
		Focus:     "com.example.Billing.charge(long)",
		FocusNode: 0,
		HotPath: &insight.PathNode{
			Node: 3, Method: "com.example.Billing.charge(long)", TotalMs: 2470, SelfMs: 20, SuspendMs: 120, Executions: 1, Skipped: 3,
			Hidden: 2, HiddenMs: 40,
			Children: []*insight.PathNode{
				{Node: 4, Method: "com.example.Repo.load(long)", TotalMs: 2000, SelfMs: 50, Executions: 1, Children: []*insight.PathNode{
					{Node: 5, Method: "a.Jdbc.execute", TotalMs: 1950, SelfMs: 1950, Executions: 90},
				}},
				{Node: 12, Method: "com.example.Http.call()", TotalMs: 410, SelfMs: 410, Executions: 2},
			},
		},
		TopSelf: []insight.MethodStat{
			{Method: "a.Jdbc.execute", SelfMs: 1950, Executions: 90},
			{Method: "com.example.Http.call()", SelfMs: 410, Executions: 2},
		},
		TopSQL: []insight.SQLStat{
			{Statement: "select * from orders where id = ?", DurationMs: 1800, Executions: 88},
			{Statement: "(other statements)", DurationMs: 150, Executions: 2},
		},
		Notes: []string{"2 nodes under 5% of 2470 ms are hidden; a lower threshold shows them"},
	}))
	golden(t, "explain", b.String())
}

// shortWriter accepts the first n bytes, then fails like a closed pipe.
type shortWriter struct{ n int }

func (w *shortWriter) Write(p []byte) (int, error) {
	if len(p) > w.n {
		k := w.n
		w.n = 0
		return k, io.ErrClosedPipe
	}
	w.n -= len(p)
	return len(p), nil
}

// TestTextReportsWriteErrors cuts each text output at every byte offset, so a
// write on any path, down to the last line, fails the command instead of
// leaving a truncated result behind a zero exit status.
func TestTextReportsWriteErrors(t *testing.T) {
	call := sampleCalls()[0]
	for name, write := range map[string]func(io.Writer) error{
		"services": func(w io.Writer) error {
			return render.Services(w, insight.ServicesResult{Window: window, Namespaces: []insight.Namespace{{
				Name: "prod", Services: []insight.Service{{Name: "billing", Pods: []insight.Pod{{
					Name: "billing-7f8c", Restarts: []insight.Restart{{StartedAt: t0, FirstCall: t0, LastCall: t0}},
				}}}},
			}}})
		},
		"services, empty": func(w io.Writer) error {
			return render.Services(w, insight.ServicesResult{Window: window, Partial: []string{"timeout"}})
		},
		"calls": func(w io.Writer) error {
			return render.Calls(w, insight.CallsResult{Window: &window, Calls: sampleCalls(), NextCursor: "c2"}, cliMore)
		},
		"calls, empty": func(w io.Writer) error {
			return render.Calls(w, insight.CallsResult{Restarted: true, NextCursor: "c2"}, cliMore)
		},
		"explain": func(w io.Writer) error {
			return render.Explain(w, insight.ExplainResult{
				Call: &call, Focus: "f",
				HotPath: &insight.PathNode{Method: "a", Hidden: 1, Children: []*insight.PathNode{{Method: "b"}}},
				TopSelf: []insight.MethodStat{{Method: "b"}}, TopSQL: []insight.SQLStat{{Statement: "s"}},
				Notes: []string{"n"},
			})
		},
		"hotspots": func(w io.Writer) error { return render.Hotspots(w, sampleHotspots()) },
		"hotspots, empty": func(w io.Writer) error {
			return render.Hotspots(w, insight.HotspotsResult{Window: window, Approximate: true, Notes: []string{"n"}})
		},
		"timeline": func(w io.Writer) error { return render.Timeline(w, sampleTimeline()) },
		"compare":  func(w io.Writer) error { return render.Compare(w, sampleCompare()) },
		"compare, no baseline sample": func(w io.Writer) error {
			res := sampleCompare()
			res.Sample.Baseline = nil
			return render.Compare(w, res)
		},
	} {
		var full bytes.Buffer
		require.NoError(t, write(&full), name)
		for n := 0; n < full.Len(); n++ {
			assert.ErrorIs(t, write(&shortWriter{n: n}), io.ErrClosedPipe, "%s cut at byte %d of %d", name, n, full.Len())
		}
	}
}

func i64(v int64) *int64 { return &v }

func sampleHotspots() insight.HotspotsResult {
	calls := sampleCalls()
	return insight.HotspotsResult{
		Window: window, GroupBy: "method", Order: insight.OrderDurationSumDesc,
		Groups: []insight.StatsRow{
			{Key: "void com.example.Billing.charge(long) (Billing.java) [billing.jar]", StatsValues: insight.StatsValues{
				Count: 120, Errors: 3, DurationMsSum: 96000, P50Ms: i64(700), P95Ms: i64(1900), P99Ms: i64(2400),
				CPUMsSum: 12000, WaitMsSum: 70000, SuspendMsSum: 900,
			}},
			{Key: "com.example.Health.check", StatsValues: insight.StatsValues{
				Count: 1100, DurationMsSum: 2200, P50Ms: i64(2), P95Ms: i64(3), P99Ms: i64(5), CPUMsSum: 1100,
			}},
		},
		Other:    &insight.StatsValues{Count: 20, Errors: 1, DurationMsSum: 1800, P50Ms: i64(80), P95Ms: i64(200), P99Ms: i64(250)},
		Distinct: 7, Totals: insight.StatsTotals{Count: 1240, Errors: 4},
		Partial: []string{"collector 10.0.0.7 stats: timeout"},
		Sample: &insight.HotspotsSample{
			SampleInfo: insight.SampleInfo{
				Conditions: []string{"namespace=prod", "service=billing", `method=~^(?:x|y)$`},
				Requested:  20, Listed: 20, Trees: 19, Of: i64(1220), Calls: calls[:1],
				Skipped: []string{"1 calls have no tree (buffer_full)"},
			},
			Groups: []string{"void com.example.Billing.charge(long) (Billing.java) [billing.jar]", "com.example.Health.check"},
			Methods: []insight.SampledMethod{
				{MethodStat: insight.MethodStat{Method: "a.Jdbc.execute", SelfMs: 30500, Executions: 1710}, Calls: 19},
				{MethodStat: insight.MethodStat{Method: "com.example.Http.call()", SelfMs: 4100, Executions: 21}, Calls: 7},
			},
			SQL: []insight.SampledSQL{
				{SQLStat: insight.SQLStat{Statement: "select * from orders where id = ?", DurationMs: 28000, Executions: 1650}, Calls: 19},
			},
		},
		Notes: []string{
			"5 more groups with 20 calls are summed as other; a larger limit lists more",
			"the sample reads 20 of 1220 calls; a larger sample reads more",
		},
	}
}

func TestHotspotsText(t *testing.T) {
	var b bytes.Buffer
	require.NoError(t, render.Hotspots(&b, sampleHotspots()))
	golden(t, "hotspots", b.String())
	assert.Contains(t, b.String(), "Sampled, not exact: methods and SQL from the trees of the 20 slowest of 1220 calls in the top 2 groups",
		"the sampled layer says it is a sample and of how many calls")

	b.Reset()
	require.NoError(t, render.Hotspots(&b, insight.HotspotsResult{Window: window, GroupBy: "service", Order: insight.OrderCountDesc}))
	assert.Contains(t, b.String(), "No calls match.")
	assert.NotContains(t, b.String(), "Sampled")
}

// TestHotspotsLeavesOutTheShareOfOverlappingGroups pins that a grouping a
// call can fall into twice prints no SHARE: one 100 ms call with two tenants
// would read 50% in each group, though each holds all of the window's time.
func TestHotspotsLeavesOutTheShareOfOverlappingGroups(t *testing.T) {
	one := insight.StatsValues{Count: 1, DurationMsSum: 100}
	var b bytes.Buffer
	require.NoError(t, render.Hotspots(&b, insight.HotspotsResult{
		Window: window, GroupBy: "user.tenant", Order: insight.OrderDurationSumDesc, Distinct: 2,
		Totals: insight.StatsTotals{Count: 1},
		Groups: []insight.StatsRow{{Key: "a", StatsValues: one}, {Key: "b", StatsValues: one}},
	}))
	assert.NotContains(t, b.String(), "50%")
	assert.Contains(t, b.String(), "No SHARE: a call with several user.tenant values counts in each value's group.")
}

// TestHotspotsLeavesOutTheShareWhenCallsFallIntoNoGroup pins that SHARE needs
// every matching call in a row: with a 100 ms endpoint call and a 900 ms call
// without an endpoint, the one row would read 100% for a tenth of the time.
func TestHotspotsLeavesOutTheShareWhenCallsFallIntoNoGroup(t *testing.T) {
	res := insight.HotspotsResult{
		Window: window, GroupBy: "endpoint", Order: insight.OrderDurationSumDesc, Distinct: 2,
		Totals: insight.StatsTotals{Count: 3},
		Groups: []insight.StatsRow{{Key: "GET /a", StatsValues: insight.StatsValues{Count: 1, DurationMsSum: 75}}},
		Other:  &insight.StatsValues{Count: 1, DurationMsSum: 25},
	}
	var b bytes.Buffer
	require.NoError(t, render.Hotspots(&b, res))
	assert.NotContains(t, b.String(), "%")
	assert.Contains(t, b.String(), "No SHARE: the groups count 2 of the 3 matching calls")

	res.Totals.Count = 2
	b.Reset()
	require.NoError(t, render.Hotspots(&b, res))
	assert.Contains(t, b.String(), "75%", "with every call in a row, other included, SHARE is back")
	assert.NotContains(t, b.String(), "No SHARE")
}

// TestEmptyGroupingIsNotAnEmptyWindow pins that calls without a value of the
// grouping read as such, not as "No calls match", which the totals contradict.
func TestEmptyGroupingIsNotAnEmptyWindow(t *testing.T) {
	var b bytes.Buffer
	require.NoError(t, render.Hotspots(&b, insight.HotspotsResult{
		Window: window, GroupBy: "endpoint", Order: insight.OrderDurationSumDesc, Totals: insight.StatsTotals{Count: 7},
	}))
	assert.Contains(t, b.String(), "No groups: none of the 7 matching calls carries a value of endpoint.")
	assert.NotContains(t, b.String(), "No calls match")

	b.Reset()
	require.NoError(t, render.Compare(&b, insight.CompareResult{
		Baseline: window, Target: window, GroupBy: "user.tenant", Order: insight.OrderDurationSumDesc,
		BaselineTotals: insight.StatsTotals{Count: 2}, TargetTotals: insight.StatsTotals{Count: 3},
	}))
	assert.Contains(t, b.String(), "No groups: none of the 5 matching calls carries a value of user.tenant.")
	assert.NotContains(t, b.String(), "No calls match")
}

func sampleTimeline() insight.TimelineResult {
	return insight.TimelineResult{
		Window: window, BucketMs: 1_200_000, Totals: insight.StatsTotals{Count: 1300, Errors: 9},
		Buckets: []insight.TimelineBucket{
			{Start: t0, End: t0.Add(20 * time.Minute), Count: 400, Errors: 1, P50Ms: i64(110), P95Ms: i64(400), P99Ms: i64(700)},
			{Start: t0.Add(20 * time.Minute), End: t0.Add(40 * time.Minute), Count: 900, Errors: 8, P50Ms: i64(150), P95Ms: i64(2100), P99Ms: i64(3900)},
			{Start: t0.Add(40 * time.Minute), End: t0.Add(time.Hour)},
		},
		Partial: []string{"s3 list: timeout"},
	}
}

func TestTimelineText(t *testing.T) {
	var b bytes.Buffer
	require.NoError(t, render.Timeline(&b, sampleTimeline()))
	golden(t, "timeline", b.String())
}

func side(count, errors, sumMs, p95 int64, minutes float64) *insight.CompareSide {
	s := &insight.CompareSide{StatsValues: insight.StatsValues{Count: count, Errors: errors, DurationMsSum: sumMs, P95Ms: i64(p95)}}
	s.CallsPerMin, s.TimeMsPerMin = float64(count)/minutes, float64(sumMs)/minutes
	if count > 0 {
		s.MeanMs, s.ErrorRate = float64(sumMs)/float64(count), float64(errors)/float64(count)
	}
	return s
}

func sampleCompare() insight.CompareResult {
	base := insight.ResolvedWindow{From: t0.Add(-time.Hour), To: t0}
	calls := sampleCalls()
	return insight.CompareResult{
		Baseline: base, Target: window, GroupBy: "method", Order: insight.OrderDurationSumDesc,
		BaselineTotals: insight.StatsTotals{Count: 1200, Errors: 2}, TargetTotals: insight.StatsTotals{Count: 1250, Errors: 9},
		Groups: []insight.CompareGroup{
			{
				Key: "void com.example.Billing.charge(long) (Billing.java) [billing.jar]", Status: insight.StatusCompared,
				Baseline: side(100, 1, 30000, 600, 60), Target: side(110, 6, 99000, 2400, 60), TimeMsPerMinDelta: 1150, Slower: true,
			},
			{
				Key: "com.example.Health.check", Status: insight.StatusCompared,
				Baseline: side(1000, 0, 2000, 3, 60), Target: side(1000, 0, 1900, 3, 60), TimeMsPerMinDelta: -1.7,
			},
			{Key: "com.example.Export.run", Status: insight.StatusNew, Target: side(3, 0, 4500, 1600, 60), TimeMsPerMinDelta: 75},
			{Key: "com.example.Legacy.sync", Status: insight.StatusVanished, Baseline: side(6, 0, 1200, 250, 60), TimeMsPerMinDelta: -20},
			{Key: "com.example.Audit.log", Status: insight.StatusUnknown, Missing: insight.WindowTarget, Baseline: side(40, 0, 800, 30, 60)},
		},
		Partial: []string{"target lookup: collector 10.0.0.7 stats: timeout"},
		Sample: &insight.CompareSample{
			Groups:   []string{"void com.example.Billing.charge(long) (Billing.java) [billing.jar]", "com.example.Export.run"},
			Baseline: &insight.SampleInfo{Requested: 10, Listed: 10, Trees: 10, Of: i64(100)},
			Target:   insight.SampleInfo{Requested: 10, Listed: 10, Trees: 9, Of: i64(113), Calls: calls[:1], Skipped: []string{"1 calls have no tree (buffer_full)"}},
			Methods: []insight.MethodChange{
				{Method: "a.Jdbc.execute", BaselineSelfMsPerCall: 210, TargetSelfMsPerCall: 1650.5, DeltaMsPerCall: 1440.5, BaselineCalls: 10, TargetCalls: 9},
				{Method: "com.example.Http.call()", BaselineSelfMsPerCall: 40, TargetSelfMsPerCall: 12, DeltaMsPerCall: -28, BaselineCalls: 4, TargetCalls: 2},
			},
			SQL: []insight.SQLChange{
				{Statement: "select * from orders where id = ?", BaselineMsPerCall: 200, TargetMsPerCall: 1600, DeltaMsPerCall: 1400, BaselineCalls: 10, TargetCalls: 9},
			},
		},
		Notes: []string{"only groups in the top 10 of either window are compared; a larger limit compares more"},
	}
}

// TestSampledTextEscapesRecordedNames pins F12 of the PR 1182 review: a
// newline in a recorded method name or SQL statement must not split its row
// from the figures.
func TestSampledTextEscapesRecordedNames(t *testing.T) {
	res := sampleCompare()
	res.Groups[1].Key = "com.example.Health\ncheck"
	res.Sample.Methods[0].Method = "a.Jdbc\nexecute"
	res.Sample.SQL[0].Statement = "select *\nfrom orders"
	var b bytes.Buffer
	require.NoError(t, render.Compare(&b, res))
	text := b.String()
	for _, name := range []string{`com.example.Health\ncheck`, `a.Jdbc\nexecute`, `select *\nfrom orders`} {
		assert.Contains(t, text, name)
	}

	hot := sampleHotspots()
	hot.Groups[1].Key = "com.example.Health\tcheck"
	hot.Sample.Methods[0].Method = "a.Jdbc\nexecute"
	hot.Sample.SQL[0].Statement = "select *\nfrom orders"
	b.Reset()
	require.NoError(t, render.Hotspots(&b, hot))
	text = b.String()
	for _, name := range []string{`com.example.Health\tcheck`, `a.Jdbc\nexecute`, `select *\nfrom orders`} {
		assert.Contains(t, text, name)
	}
}

func TestCompareText(t *testing.T) {
	var b bytes.Buffer
	require.NoError(t, render.Compare(&b, sampleCompare()))
	golden(t, "compare", b.String())
	assert.Contains(t, b.String(), "Sampled, not exact:")

	b.Reset()
	require.NoError(t, render.Compare(&b, insight.CompareResult{Baseline: window, Target: window, GroupBy: "method"}))
	assert.Contains(t, b.String(), "No calls match in either window.")
}
