package hotread_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/log"
	"github.com/Netcracker/qubership-profiler-agent/libs/wire/protocol/data"
	"github.com/Netcracker/qubership-profiler-backend/libs/collector/hotread"
	"github.com/Netcracker/qubership-profiler-backend/libs/collector/hotstore"
	"github.com/Netcracker/qubership-profiler-backend/libs/httpproblem"
	"github.com/Netcracker/qubership-profiler-backend/libs/query/model"
	"github.com/Netcracker/qubership-profiler-backend/libs/tests/helpers/wire"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testNs  = "ns"
	testSvc = "svc"
	baseMs  = int64(1_700_000_000_000)
)

// openTestStore builds a hot store fed through the write-path API directly
// (no TCP): enough to exercise the read side.
func openTestStore(t *testing.T) *hotstore.Store {
	t.Helper()
	store, err := hotstore.Open(hotstore.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func addPod(t *testing.T, store *hotstore.Store, pod string, restartMs int64, words ...string) *hotstore.PodRestart {
	t.Helper()
	pr, err := store.OpenPodRestart(hotstore.PodRestartKey{
		Namespace: testNs, Service: testSvc, PodName: pod, RestartTimeMs: restartMs,
	})
	require.NoError(t, err)
	for _, w := range words {
		_, err := pr.AppendDictionaryWord(w)
		require.NoError(t, err)
	}
	return pr
}

func addCall(t *testing.T, pr *hotstore.PodRestart, tsMs int64, call data.Call) {
	t.Helper()
	require.NoError(t, pr.AppendCall(tsMs, call))
}

type page struct {
	Calls []struct {
		PK struct {
			PodName        string `json:"pod_name"`
			RestartTimeMs  int64  `json:"restart_time_ms"`
			TraceFileIndex int32  `json:"trace_file_index"`
		} `json:"pk"`
		TsMs           int64               `json:"ts_ms"`
		Method         string              `json:"method"`
		DurationMs     int32               `json:"duration_ms"`
		ErrorFlag      bool                `json:"error_flag"`
		RetentionClass string              `json:"retention_class"`
		Params         map[string][]string `json:"params"`
		TraceBlobSize  *int64              `json:"trace_blob_size"`
	} `json:"calls"`
	NextCursor *string `json:"next_cursor"`
	Partial    bool    `json:"partial"`
}

func getJSON(t *testing.T, srv *httptest.Server, path string, params url.Values, into any) int {
	t.Helper()
	u := srv.URL + path
	if len(params) > 0 {
		u += "?" + params.Encode()
	}
	resp, err := http.Get(u)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	if into != nil && resp.StatusCode == http.StatusOK {
		require.NoError(t, json.Unmarshal(body, into), "body: %s", body)
	}
	return resp.StatusCode
}

// TestInternalCallsOrder pins the §2.3.1 trap: the (ts_ms DESC, pk ASC) order
// must apply the component-wise binary collation, which the scalar
// pod_restart string does NOT deliver — a pod name that prefixes another
// compares through the '/' separator ('/' > '-'), and restart_time_ms as text
// puts 1000 before 999. Both cases would return the wrong order from a naive
// ORDER BY pod_restart.
func TestInternalCallsOrder(t *testing.T) {
	store := openTestStore(t)
	// Three pod-restarts whose string keys collate differently from their PKs:
	// "ns/svc/a-b/1000" < "ns/svc/a/1000" < "ns/svc/a/999" as strings, but the
	// PK order is a@999 < a@1000 < a-b@1000.
	for _, p := range []struct {
		pod     string
		restart int64
	}{{"a", 999}, {"a", 1000}, {"a-b", 1000}} {
		pr := addPod(t, store, p.pod, p.restart, "com.example.M")
		addCall(t, pr, baseMs, data.Call{
			Method: 0, Duration: 10, ThreadName: "t", TraceFileIndex: 1, BufferOffset: 0, RecordIndex: 0,
		})
	}
	srv := httptest.NewServer(hotread.New(store).Handler())
	t.Cleanup(srv.Close)

	window := url.Values{"from": {fmt.Sprint(baseMs - 1000)}, "to": {fmt.Sprint(baseMs + 1000)}}
	var got page
	require.Equal(t, http.StatusOK, getJSON(t, srv, "/internal/v1/calls", window, &got))
	require.Len(t, got.Calls, 3)

	type ident struct {
		pod     string
		restart int64
	}
	var order []ident
	for _, call := range got.Calls {
		order = append(order, ident{call.PK.PodName, call.PK.RestartTimeMs})
	}
	assert.Equal(t, []ident{{"a", 999}, {"a", 1000}, {"a-b", 1000}}, order,
		"a ts tie must break by the component-wise PK collation, not the pod_restart string")
	assert.Nil(t, got.Calls[0].TraceBlobSize, "the hot index does not know the blob size")

	t.Run("keyset seek continues mid-tie", func(t *testing.T) {
		params := url.Values{
			"from": window["from"], "to": window["to"],
			"after_ts_ms": {fmt.Sprint(baseMs)},
			"after_pk":    {fmt.Sprintf("%s:%s:a:999:1:0:0", testNs, testSvc)},
		}
		var got page
		require.Equal(t, http.StatusOK, getJSON(t, srv, "/internal/v1/calls", params, &got))
		require.Len(t, got.Calls, 2, "the seek passes exactly the cursor row")
		assert.Equal(t, []ident{{"a", 1000}, {"a-b", 1000}},
			[]ident{{got.Calls[0].PK.PodName, got.Calls[0].PK.RestartTimeMs},
				{got.Calls[1].PK.PodName, got.Calls[1].PK.RestartTimeMs}})
	})

	t.Run("limit truncates in order", func(t *testing.T) {
		params := url.Values{"from": window["from"], "to": window["to"], "limit": {"1"}}
		var got page
		require.Equal(t, http.StatusOK, getJSON(t, srv, "/internal/v1/calls", params, &got))
		require.Len(t, got.Calls, 1)
		assert.Equal(t, "a", got.Calls[0].PK.PodName)
		assert.EqualValues(t, 999, got.Calls[0].PK.RestartTimeMs)
	})

	t.Run("lone after_pk is rejected", func(t *testing.T) {
		params := url.Values{"from": window["from"], "to": window["to"],
			"after_pk": {fmt.Sprintf("%s:%s:a:999:1:0:0", testNs, testSvc)}}
		assert.Equal(t, http.StatusBadRequest, getJSON(t, srv, "/internal/v1/calls", params, nil))
	})
}

// TestInternalCallsBuckets covers the partition walk: rows spread over
// several 5-minute buckets come back newest-first, filters apply, and the
// hot-window report tracks the oldest indexed ts.
func TestInternalCallsBuckets(t *testing.T) {
	store := openTestStore(t)
	pr := addPod(t, store, "pod-1", 1, "com.example.Service.handle", "com.example.Db.query")
	addCall(t, pr, baseMs+5, data.Call{Method: 0, Duration: 10, ThreadName: "exec-1",
		TraceFileIndex: 1, BufferOffset: 0, RecordIndex: 0})
	addCall(t, pr, baseMs+6*60_000, data.Call{Method: 1, Duration: 500, ThreadName: "exec-2",
		TraceFileIndex: 1, BufferOffset: 100, RecordIndex: 0})
	addCall(t, pr, baseMs+12*60_000, data.Call{Method: 0, Duration: 2000, ThreadName: "exec-3",
		TraceFileIndex: 1, BufferOffset: 200, RecordIndex: 0})
	srv := httptest.NewServer(hotread.New(store).Handler())
	t.Cleanup(srv.Close)
	window := url.Values{"from": {fmt.Sprint(baseMs)}, "to": {fmt.Sprint(baseMs + 30*60_000)}}

	var got page
	require.Equal(t, http.StatusOK, getJSON(t, srv, "/internal/v1/calls", window, &got))
	require.Len(t, got.Calls, 3)
	assert.Equal(t, []int64{baseMs + 12*60_000, baseMs + 6*60_000, baseMs + 5},
		[]int64{got.Calls[0].TsMs, got.Calls[1].TsMs, got.Calls[2].TsMs},
		"partitions concatenate newest-first")
	assert.Equal(t, "com.example.Service.handle", got.Calls[2].Method,
		"method ids resolve against the pod-restart dictionary")

	t.Run("filters", func(t *testing.T) {
		byMethod := url.Values{"from": window["from"], "to": window["to"], "method": {"Db.query"}}
		var got page
		getJSON(t, srv, "/internal/v1/calls", byMethod, &got)
		require.Len(t, got.Calls, 1)
		assert.Equal(t, "com.example.Db.query", got.Calls[0].Method)

		byDuration := url.Values{"from": window["from"], "to": window["to"], "duration_min_ms": {"1000"}}
		getJSON(t, srv, "/internal/v1/calls", byDuration, &got)
		require.Len(t, got.Calls, 1)
		assert.EqualValues(t, 2000, got.Calls[0].DurationMs)

		byClass := url.Values{"from": window["from"], "to": window["to"], "retention_class": {"normal_clean"}}
		getJSON(t, srv, "/internal/v1/calls", byClass, &got)
		require.Len(t, got.Calls, 1)
		assert.Equal(t, "normal_clean", got.Calls[0].RetentionClass)
	})

	t.Run("hot-window reports the oldest indexed ts", func(t *testing.T) {
		var w struct {
			OldestMs int64 `json:"hot_window_oldest_ms"`
			NowMs    int64 `json:"hot_window_now_ms"`
		}
		require.Equal(t, http.StatusOK, getJSON(t, srv, "/internal/v1/health/hot-window", nil, &w))
		assert.Equal(t, baseMs+5, w.OldestMs)
		assert.Greater(t, w.NowMs, baseMs)
	})

	t.Run("single-call fetch", func(t *testing.T) {
		pkPath := fmt.Sprintf("%s:%s:pod-1:1:1:100:0", testNs, testSvc)
		var call struct {
			TsMs   int64  `json:"ts_ms"`
			Method string `json:"method"`
		}
		require.Equal(t, http.StatusOK, getJSON(t, srv, "/internal/v1/calls/"+pkPath, nil, &call))
		assert.Equal(t, baseMs+6*60_000, call.TsMs)
		assert.Equal(t, "com.example.Db.query", call.Method)

		missing := fmt.Sprintf("%s:%s:pod-1:1:9:9:9", testNs, testSvc)
		assert.Equal(t, http.StatusNotFound, getJSON(t, srv, "/internal/v1/calls/"+missing, nil, nil))
	})

	t.Run("trace of a pointer with no chunks is 404", func(t *testing.T) {
		pkPath := fmt.Sprintf("%s:%s:pod-1:1:1:100:0", testNs, testSvc)
		assert.Equal(t, http.StatusNotFound, getJSON(t, srv, "/internal/v1/calls/"+pkPath+"/trace", nil, nil),
			"an absent blob is a state, not an error (02 §2.4)")
	})
}

// TestInternalCallsDurationOrder covers duration_desc on the collector: rows
// from several partitions merge longest first with PK ties, the keyset seeks
// past a position with or without a PK, and the response echoes the order.
func TestInternalCallsDurationOrder(t *testing.T) {
	store := openTestStore(t)
	pr := addPod(t, store, "pod-1", 1, "com.example.M")
	for i, c := range []struct {
		offsetMs int64
		duration int
	}{{5, 300}, {6 * 60_000, 2000}, {6*60_000 + 1, 300}, {12 * 60_000, 300}, {12*60_000 + 1, 50}} {
		addCall(t, pr, baseMs+c.offsetMs, data.Call{Method: 0, Duration: c.duration, ThreadName: "t",
			TraceFileIndex: 1, BufferOffset: i * 100, RecordIndex: 0})
	}
	srv := httptest.NewServer(hotread.New(store).Handler())
	t.Cleanup(srv.Close)
	query := func(extra url.Values) (page, string) {
		params := url.Values{"from": {fmt.Sprint(baseMs)}, "to": {fmt.Sprint(baseMs + 30*60_000)},
			"order": {"duration_desc"}}
		for k, v := range extra {
			params[k] = v
		}
		var got struct {
			page
			Order string `json:"order"`
		}
		require.Equal(t, http.StatusOK, getJSON(t, srv, "/internal/v1/calls", params, &got))
		return got.page, got.Order
	}
	type ident struct {
		duration int32
		ts       int64
	}
	idents := func(p page) []ident {
		var out []ident
		for _, c := range p.Calls {
			out = append(out, ident{c.DurationMs, c.TsMs - baseMs})
		}
		return out
	}

	got, order := query(nil)
	assert.Equal(t, "duration_desc", order, "the response echoes the order it honored")
	assert.Equal(t, []ident{{2000, 6 * 60_000}, {300, 5}, {300, 6*60_000 + 1}, {300, 12 * 60_000}, {50, 12*60_000 + 1}},
		idents(got), "longest first across partitions, ties by PK")

	got, _ = query(url.Values{"limit": {"2"}})
	assert.Equal(t, []ident{{2000, 6 * 60_000}, {300, 5}}, idents(got), "a tie group may straddle the limit")

	pk := func(offset int) string { return fmt.Sprintf("%s:%s:pod-1:1:1:%d:0", testNs, testSvc, offset) }
	got, _ = query(url.Values{"after_duration_ms": {"300"}, "after_pk": {pk(0)}})
	assert.Equal(t, []ident{{300, 6*60_000 + 1}, {300, 12 * 60_000}, {50, 12*60_000 + 1}}, idents(got),
		"the seek continues mid-tie")
	got, _ = query(url.Values{"after_duration_ms": {"300"}})
	assert.Equal(t, []ident{{50, 12*60_000 + 1}}, idents(got), "a position with no PK passes only shorter calls")

	params := url.Values{"from": {fmt.Sprint(baseMs)}, "to": {fmt.Sprint(baseMs + 1)}, "order": {"duration_desc"},
		"after_pk": {pk(0)}}
	assert.Equal(t, http.StatusBadRequest, getJSON(t, srv, "/internal/v1/calls", params, nil))
	params = url.Values{"from": {fmt.Sprint(baseMs)}, "to": {fmt.Sprint(baseMs + 1)}, "order": {"size_desc"}}
	assert.Equal(t, http.StatusBadRequest, getJSON(t, srv, "/internal/v1/calls", params, nil))
}

// TestInternalCallsTiePaging pins the bounded page under large ties: 2,000
// calls that share the sort key must come back one row per limit=1 page, in
// the §2.3.1 component-wise PK order, with no repeat and no gap, in both
// directions of the key. The pods collate differently as pod_restart strings
// than as PKs, and the calls of the orders other than start span two
// partitions, so the SQL keyset must reproduce the comparator and the merge
// must keep it.
func TestInternalCallsTiePaging(t *testing.T) {
	const n = 2000
	pods := []struct {
		name    string
		restart int64
	}{{"a", 999}, {"a", 1000}, {"a-b", 1000}, {"b", 7}}

	type pageRow struct {
		PK         model.PK `json:"pk"`
		TsMs       int64    `json:"ts_ms"`
		DurationMs int32    `json:"duration_ms"`
		CpuTimeMs  int64    `json:"cpu_time_ms"`
	}
	type rowsPage struct {
		Calls []pageRow `json:"calls"`
	}
	run := func(t *testing.T, order string, tsOf func(i int) int64) {
		store := openTestStore(t)
		prs := make([]*hotstore.PodRestart, len(pods))
		for i, p := range pods {
			prs[i] = addPod(t, store, p.name, p.restart, "com.example.M")
		}
		var want []model.PK
		for i := 0; i < n; i++ {
			p := i % len(pods)
			addCall(t, prs[p], tsOf(i), data.Call{Method: 0, Duration: 1, CpuTime: 2, ThreadName: "t",
				TraceFileIndex: 1, BufferOffset: i, RecordIndex: 0})
			want = append(want, model.PK{PodNamespace: testNs, PodService: testSvc, PodName: pods[p].name,
				RestartTimeMs: pods[p].restart, TraceFileIndex: 1, BufferOffset: int32(i)})
		}
		slices.SortFunc(want, model.PK.Compare)
		srv := httptest.NewServer(hotread.New(store).Handler())
		t.Cleanup(srv.Close)

		var got []model.PK
		params := url.Values{"from": {fmt.Sprint(baseMs)}, "to": {fmt.Sprint(baseMs + 30*60_000)},
			"order": {order}, "limit": {"1"}}
		for len(got) <= n {
			var p rowsPage
			require.Equal(t, http.StatusOK, getJSON(t, srv, "/internal/v1/calls", params, &p))
			if len(p.Calls) == 0 {
				break
			}
			require.Len(t, p.Calls, 1, "limit=1 returns one row, however large the tie")
			last := p.Calls[0]
			got = append(got, last.PK)
			params.Set("after_pk", last.PK.PathString())
			o := model.Order(order)
			pos := model.Position{TsMs: last.TsMs, DurationMs: last.DurationMs, CpuTimeMs: last.CpuTimeMs}
			params.Set(model.AfterKeyParam(o), fmt.Sprint(o.Key(pos)))
		}
		assert.Equal(t, want, got, "every tied call once, in PK order")
	}

	// The orders other than start tie across two partitions; cpu has no
	// index.
	spread := func(i int) int64 { return baseMs + int64(i%2)*6*60_000 + int64(i) }
	for _, order := range []string{"duration_desc", "duration_asc", "cpu_desc"} {
		t.Run(order, func(t *testing.T) { run(t, order, spread) })
	}
	for _, order := range []string{"start_desc", "start_asc"} {
		t.Run(order, func(t *testing.T) { run(t, order, func(int) int64 { return baseMs + 1 }) })
	}
}

// TestInternalEmptyWindow pins the empty-replica report: oldest == now, so
// the query-side cutoff keeps the cold tier covering the whole range.
func TestInternalEmptyWindow(t *testing.T) {
	store := openTestStore(t)
	srv := httptest.NewServer(hotread.New(store).Handler())
	t.Cleanup(srv.Close)
	var w struct {
		OldestMs int64 `json:"hot_window_oldest_ms"`
		NowMs    int64 `json:"hot_window_now_ms"`
	}
	require.Equal(t, http.StatusOK, getJSON(t, srv, "/internal/v1/health/hot-window", nil, &w))
	assert.Equal(t, w.NowMs, w.OldestMs, "an empty index reports an empty window")
}

// TestInternalDictionary covers §2.6 over a live pod-restart: the full word
// list in both arrays, no version field, and ETag revalidation over a growing
// dictionary.
func TestInternalDictionary(t *testing.T) {
	store := openTestStore(t)
	pr := addPod(t, store, "pod-1", 7, "m.a", "m.b", "call.red")
	srv := httptest.NewServer(hotread.New(store).Handler())
	t.Cleanup(srv.Close)

	path := srv.URL + fmt.Sprintf("/internal/v1/pods/%s:%s:pod-1:7/dictionary", testNs, testSvc)
	resp, err := http.Get(path)
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode, "body: %s", body)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(body, &fields))
	assert.NotContains(t, fields, "version", "clients revalidate by ETag")
	var snap struct {
		Methods []string `json:"methods"`
		Params  []string `json:"params"`
	}
	require.NoError(t, json.Unmarshal(body, &snap))
	assert.Equal(t, []string{"m.a", "m.b", "call.red"}, snap.Methods)
	assert.Equal(t, snap.Methods, snap.Params, "one id space: both arrays carry the full list (01 §3.6)")
	etag := resp.Header.Get("ETag")
	require.NotEmpty(t, etag)

	req, err := http.NewRequest(http.MethodGet, path, nil)
	require.NoError(t, err)
	req.Header.Set("If-None-Match", etag)
	resp2, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp2.Body.Close()
	assert.Equal(t, http.StatusNotModified, resp2.StatusCode)

	// Growth still shows through the ETag alone, with no counter in the body.
	_, err = pr.AppendDictionaryWord("m.c")
	require.NoError(t, err)
	req3, err := http.NewRequest(http.MethodGet, path, nil)
	require.NoError(t, err)
	req3.Header.Set("If-None-Match", etag)
	resp3, err := http.DefaultClient.Do(req3)
	require.NoError(t, err)
	body3, err := io.ReadAll(resp3.Body)
	require.NoError(t, err)
	_ = resp3.Body.Close()
	require.Equal(t, http.StatusOK, resp3.StatusCode, "body: %s", body3)
	assert.NotEqual(t, etag, resp3.Header.Get("ETag"), "the ETag moves when a word is appended")
	var grown struct {
		Methods []string `json:"methods"`
	}
	require.NoError(t, json.Unmarshal(body3, &grown))
	assert.Equal(t, []string{"m.a", "m.b", "call.red", "m.c"}, grown.Methods)

	missing := srv.URL + fmt.Sprintf("/internal/v1/pods/%s:%s:pod-x:7/dictionary", testNs, testSvc)
	respMissing, err := http.Get(missing)
	require.NoError(t, err)
	_ = respMissing.Body.Close()
	assert.Equal(t, http.StatusNotFound, respMissing.StatusCode)
}

// TestInternalDictionaryAfterRecovery pins 01 §3.6 across a mid-flight crash:
// replaying an intact dictionary.wal preserves the ETag (304 on revalidation),
// whereas a torn last record shortens the array and changes the ETag (200 with
// the surviving words).
func TestInternalDictionaryAfterRecovery(t *testing.T) {
	revalidateAfterCrash := func(t *testing.T, truncateBytes int64) (int, string, []byte) {
		t.Helper()
		dataDir := t.TempDir()
		store, err := hotstore.Open(hotstore.Config{DataDir: dataDir})
		require.NoError(t, err)
		t.Cleanup(func() { _ = store.Close() })
		addPod(t, store, "pod-1", 7, "m.a", "m.b", "call.red")

		dictPath := fmt.Sprintf("/internal/v1/pods/%s:%s:pod-1:7/dictionary", testNs, testSvc)
		liveSrv := httptest.NewServer(hotread.New(store).Handler())
		t.Cleanup(liveSrv.Close)
		preResp, err := http.Get(liveSrv.URL + dictPath)
		require.NoError(t, err)
		_ = preResp.Body.Close()
		liveSrv.Close()
		require.Equal(t, http.StatusOK, preResp.StatusCode)
		preETag := preResp.Header.Get("ETag")
		require.Equal(t, fmt.Sprintf(`"%s:%s:pod-1:7:3"`, testNs, testSvc), preETag)

		// Closing the store without closing the pod-restart leaves dictionary.wal
		// unfootered, matching a mid-flight collector crash.
		require.NoError(t, store.Close())
		if truncateBytes > 0 {
			walPath := filepath.Join(dataDir, "pods", testNs, testSvc, "pod-1", "7", "dictionary.wal")
			info, err := os.Stat(walPath)
			require.NoError(t, err)
			require.NoError(t, os.Truncate(walPath, info.Size()-truncateBytes))
		}

		recovered, err := hotstore.Open(hotstore.Config{DataDir: dataDir})
		require.NoError(t, err)
		t.Cleanup(func() { _ = recovered.Close() })
		require.NoError(t, recovered.Recover(t.Context()))

		recSrv := httptest.NewServer(hotread.New(recovered).Handler())
		t.Cleanup(recSrv.Close)
		req, err := http.NewRequest(http.MethodGet, recSrv.URL+dictPath, nil)
		require.NoError(t, err)
		req.Header.Set("If-None-Match", preETag)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		_ = resp.Body.Close()
		return resp.StatusCode, resp.Header.Get("ETag"), body
	}

	t.Run("complete WAL keeps the ETag and answers 304", func(t *testing.T) {
		status, etag, body := revalidateAfterCrash(t, 0)
		assert.Equal(t, http.StatusNotModified, status)
		assert.Equal(t, fmt.Sprintf(`"%s:%s:pod-1:7:3"`, testNs, testSvc), etag)
		assert.Empty(t, body)
	})

	t.Run("torn last record shortens the array and answers 200", func(t *testing.T) {
		status, etag, body := revalidateAfterCrash(t, 1)
		require.Equal(t, http.StatusOK, status, "body: %s", body)
		assert.Equal(t, fmt.Sprintf(`"%s:%s:pod-1:7:2"`, testNs, testSvc), etag)
		var fields map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(body, &fields))
		assert.NotContains(t, fields, "version", "clients revalidate by ETag")
		var snap struct {
			Methods []string `json:"methods"`
			Params  []string `json:"params"`
		}
		require.NoError(t, json.Unmarshal(body, &snap))
		assert.Equal(t, []string{"m.a", "m.b"}, snap.Methods)
		assert.Equal(t, snap.Methods, snap.Params)
	})
}

// TestInternalValues drives the big-parameter values endpoint the query
// service's hot /tree path batches its references through (01 §4.4).
func TestInternalValues(t *testing.T) {
	store := openTestStore(t)
	pr := addPod(t, store, "pod-1", 7)
	sqlData, sqlOffs := wire.ValueStream([]string{"SELECT 1", "SELECT 2"})
	seg, err := pr.OpenSegment(hotstore.StreamSql, 1)
	require.NoError(t, err)
	_, err = seg.Write(sqlData)
	require.NoError(t, err)

	srv := httptest.NewServer(hotread.New(store).Handler())
	t.Cleanup(srv.Close)
	base := srv.URL + fmt.Sprintf("/internal/v1/pods/%s:%s:pod-1:7/values", testNs, testSvc)

	var body struct {
		Values map[string]string `json:"values"`
	}
	params := url.Values{"ref": {
		fmt.Sprintf("sql:1:%d", sqlOffs[1]),
		"sql:9:0", // a segment this replica never had: absent, not an error
	}}
	resp, err := http.Get(base + "?" + params.Encode())
	require.NoError(t, err)
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode, "body: %s", raw)
	require.NoError(t, json.Unmarshal(raw, &body))
	assert.Equal(t, map[string]string{fmt.Sprintf("sql:1:%d", sqlOffs[1]): "SELECT 2"}, body.Values)

	for path, want := range map[string]int{
		base:                    http.StatusBadRequest, // no refs
		base + "?ref=trace:1:0": http.StatusBadRequest, // not a value stream
		srv.URL + fmt.Sprintf("/internal/v1/pods/%s:%s:pod-x:7/values?ref=sql:1:0", testNs, testSvc): http.StatusNotFound,
	} {
		resp, err := http.Get(path)
		require.NoError(t, err)
		_ = resp.Body.Close()
		assert.Equal(t, want, resp.StatusCode, path)
	}
}

// TestInternalCallsMethodFilterPagination pins the №15 page loop: the method
// filter runs in Go on top of the SQL page bound, so when the newest rows are
// rejected by it, the handler must fetch deeper pages rather than return a
// short (incomplete) result.
func TestInternalCallsMethodFilterPagination(t *testing.T) {
	store := openTestStore(t)
	pr := addPod(t, store, "pod-m", 1, "com.example.Wanted.run", "com.example.Noise.run")
	// Newest-first the methods alternate Noise, Wanted, Noise, Wanted, Wanted:
	// a limit-2 method=Wanted query must dig past the Noise rows.
	for i, method := range []int{0, 0, 1, 0, 1} { // index 0 = oldest
		addCall(t, pr, baseMs+int64(i), data.Call{
			Method: method, Duration: 10, ThreadName: "t",
			TraceFileIndex: 1, BufferOffset: i * 100, RecordIndex: 0,
		})
	}
	srv := httptest.NewServer(hotread.New(store).Handler())
	t.Cleanup(srv.Close)

	params := url.Values{
		"from": {fmt.Sprint(baseMs)}, "to": {fmt.Sprint(baseMs + 1000)},
		"method": {"Wanted"}, "limit": {"2"},
	}
	var got page
	require.Equal(t, http.StatusOK, getJSON(t, srv, "/internal/v1/calls", params, &got))
	require.Len(t, got.Calls, 2, "rows rejected by the Go-side method filter must not shorten the page")
	assert.Equal(t, []int64{baseMs + 3, baseMs + 1}, []int64{got.Calls[0].TsMs, got.Calls[1].TsMs})
	for _, call := range got.Calls {
		assert.Equal(t, "com.example.Wanted.run", call.Method)
	}
}

// problemEnvelope is the §8 body decoded by its wire member names, so a
// renamed member fails here rather than in a client.
type problemEnvelope struct {
	Type   string `json:"type"`
	Title  string `json:"title"`
	Status int    `json:"status"`
	Detail string `json:"detail"`
	Code   string `json:"code"`
}

// getProblem issues one request and decodes the §8 envelope, asserting the
// media type on the way.
func getProblem(t *testing.T, srv *httptest.Server, path string) (int, problemEnvelope) {
	t.Helper()
	var body problemEnvelope
	resp, err := http.Get(srv.URL + path)
	require.NoError(t, err)
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, httpproblem.ContentType, resp.Header.Get("Content-Type"), "body: %s", raw)
	require.NoError(t, json.Unmarshal(raw, &body), "body: %s", raw)
	assert.Equal(t, "about:blank", body.Type)
	assert.Equal(t, resp.StatusCode, body.Status)
	return resp.StatusCode, body
}

// The internal API answers failures in the same envelope the external one
// does, and its codes keep the two kinds of 404 apart: a route this build does
// not serve is what a version-skewed query service sees, while a missing
// pod-restart is ordinary data that rolled out of the hot window. Answering
// both as a bare "not found" would make a deploy skew look like data loss.
func TestInternalErrorsUseTheProblemEnvelope(t *testing.T) {
	t.Run("an unexpected store failure keeps its cause out of the response", func(t *testing.T) {
		store := openTestStore(t)
		srv := httptest.NewServer(hotread.New(store).Handler())
		t.Cleanup(srv.Close)
		require.NoError(t, store.Close())

		window := url.Values{"from": {fmt.Sprint(baseMs - 1000)}, "to": {fmt.Sprint(baseMs + 1000)}}
		status, body := getProblem(t, srv, "/internal/v1/calls?"+window.Encode())
		assert.Equal(t, http.StatusInternalServerError, status)
		assert.Equal(t, httpproblem.CodeInternalError, body.Code)
		assert.NotContains(t, body.Detail, "sql", "the driver message stays in the log")
	})

	t.Run("a route this build does not serve", func(t *testing.T) {
		srv := httptest.NewServer(hotread.New(openTestStore(t)).Handler())
		t.Cleanup(srv.Close)

		status, body := getProblem(t, srv, "/internal/v1/nope")
		assert.Equal(t, http.StatusNotFound, status)
		assert.Equal(t, httpproblem.CodeNotFound, body.Code)
	})

	t.Run("a pod-restart this replica does not host", func(t *testing.T) {
		srv := httptest.NewServer(hotread.New(openTestStore(t)).Handler())
		t.Cleanup(srv.Close)

		status, body := getProblem(t, srv,
			fmt.Sprintf("/internal/v1/pods/%s:%s:pod-x:7/dictionary", testNs, testSvc))
		assert.Equal(t, http.StatusNotFound, status)
		assert.Equal(t, httpproblem.CodePodRestartNotFound, body.Code,
			"a rolled pod-restart must not look like a missing endpoint")
	})
}

func TestInternalValuesWarningFollowsProcessDefaultLevel(t *testing.T) {
	store := openTestStore(t)
	addPod(t, store, "pod", 1_000)
	handler := hotread.New(store).Handler()
	reqPath := fmt.Sprintf("/internal/v1/pods/%s:%s:pod:1000/values?ref=sql:7:0", testNs, testSvc)

	prev := log.SetDefaultLevel(log.ERROR)
	t.Cleanup(func() { log.SetDefaultLevel(prev) })

	// Requests arriving without a log level on their context follow the
	// process default level, so ERROR suppresses unreadable-segment warnings
	// and INFO prints them.
	rec := httptest.NewRecorder()
	out := log.CaptureAsString(func() {
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, reqPath, nil))
	}, true)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Empty(t, out, "warning suppressed at ERROR default")

	log.SetDefaultLevel(log.INFO)
	rec = httptest.NewRecorder()
	out = log.CaptureAsString(func() {
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, reqPath, nil))
	}, true)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, out, "big values: sql segment 7 of ns/svc/pod/1000 is unreadable", "warning printed at INFO default")
}
