package insight

import (
	"context"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Netcracker/qubership-profiler-backend/libs/query/model"
	"github.com/pkg/errors"
)

// Calls page sizes. The default keeps a page small enough for a model's
// context; MaxCallsLimit is the query service's own page cap (02 §2.3).
const (
	DefaultCallsLimit = 20
	MaxCallsLimit     = 1000
)

// Call orders (02-read-contract §2.3.5). An order is
// `<field>_<asc|desc>`; these two are the ones the operations use.
const (
	// OrderNewest lists the newest calls first; it is the default.
	OrderNewest = "start_desc"
	// OrderSlowest lists the longest calls first.
	OrderSlowest = "duration_desc"
)

// CallOrderFields are the sort fields of 02 §2.3.5.
var CallOrderFields = []string{
	model.OrderFieldStart, model.OrderFieldDuration, model.OrderFieldCPU,
	model.OrderFieldQueue, model.OrderFieldCalls, model.OrderFieldNet,
}

// CallOrders lists every order the contract defines, each field descending
// then ascending. A build may implement a subset; the query service names
// an order it does not implement.
var CallOrders = func() []string {
	out := make([]string, 0, 2*len(CallOrderFields))
	for _, f := range CallOrderFields {
		out = append(out, f+"_desc", f+"_asc")
	}
	return out
}()

// CallsInput selects calls, newest first unless Order says otherwise.
type CallsInput struct {
	// Window must be zero with a Cursor: a cursor page runs over the window
	// of page 1.
	Window  Window
	Filters Filters
	// Order is one of CallOrders; empty means OrderNewest. On a cursor page
	// it must be the order of page 1, or be left empty to keep that order,
	// also through a restart: another order restarts the listing at page 1
	// in that order.
	Order string
	// Limit is the page size; zero means DefaultCallsLimit.
	Limit int
	// Cursor continues from a previous result's NextCursor. The window of
	// the first page applies, and so do its filters: pass them again or
	// pass none. Other filters fail with *CursorMismatchError.
	Cursor string
}

// CallsResult is one page of calls.
type CallsResult struct {
	// Window is the window the page ran over. It is nil on a cursor page,
	// which runs over the window of page 1, unless the page restarted.
	Window *ResolvedWindow `json:"window,omitempty"`
	Calls  []Call          `json:"calls"`
	// NextCursor continues the listing; empty on the last page.
	NextCursor string `json:"next_cursor,omitempty"`
	// Partial names the sources that failed; the page may miss calls.
	Partial []string `json:"partial,omitempty"`
	// Restarted reports that the server rejected the cursor (expired or
	// stale) and this page is page 1 again, over the window of the original
	// page 1. A cursor too old to record that window fails with the
	// rejection instead.
	Restarted bool `json:"restarted,omitempty"`
	// ParamFields are the condition fields outside the built-in ones, which
	// matched call params of that name. Set on an empty page only, where a
	// misspelled field is a likely cause.
	ParamFields []ParamField `json:"param_fields,omitempty"`
}

// ParamField is a condition field that matched a call param, with the
// built-in field whose name is nearest to it.
type ParamField struct {
	Name         string `json:"name"`
	NearestField string `json:"nearest_field"`
}

// Call is one profiled call, with what an agent needs to pick the call to
// explain. Times are in milliseconds.
type Call struct {
	// Ref identifies the call for the explain operation.
	Ref            string    `json:"ref"`
	Start          time.Time `json:"start"`
	DurationMs     int32     `json:"duration_ms"`
	Method         string    `json:"method"`
	Namespace      string    `json:"namespace"`
	Service        string    `json:"service"`
	Pod            string    `json:"pod"`
	CPUMs          int64     `json:"cpu_ms"`
	WaitMs         int64     `json:"wait_ms"`
	QueueWaitMs    int32     `json:"queue_wait_ms"`
	SuspendMs      int32     `json:"suspend_ms"`
	ChildCalls     int32     `json:"child_calls"`
	Error          bool      `json:"error"`
	RetentionClass string    `json:"retention_class"`
	TraceID        string    `json:"trace_id,omitempty"`
	RequestID      string    `json:"request_id,omitempty"`
	// HTTP is "<method> <url>" for a call that served an HTTP request. The
	// URL has no query string or fragment: those carry credentials and end
	// users' data that do not belong in an agent's transcript.
	HTTP string `json:"http,omitempty"`
	// Truncated is why the collector dropped the call tree; explain then
	// fails.
	Truncated string `json:"truncated,omitempty"`
}

type callsResponse struct {
	Calls          []model.CallJSON `json:"calls"`
	NextCursor     *string          `json:"next_cursor"`
	Partial        bool             `json:"partial"`
	PartialReasons []string         `json:"partial_reasons"`
}

// Calls lists the calls that match the filters in the window, newest first
// unless Order says otherwise. A request or trace ID condition finds one
// request's calls; a service with OrderSlowest finds its slowest calls.
func (c *Client) Calls(ctx context.Context, in CallsInput) (CallsResult, error) {
	if in.Cursor != "" && in.Window != (Window{}) {
		return CallsResult{}, invalid(errors.New("a cursor page runs over the window of page 1: " +
			"drop the window, or drop the cursor to start a new listing"))
	}
	window, err := in.Window.Resolve()
	if err != nil {
		return CallsResult{}, invalid(err)
	}
	conditions, err := in.Filters.conditions()
	if err != nil {
		return CallsResult{}, invalid(err)
	}
	limit := in.Limit
	if limit == 0 {
		limit = DefaultCallsLimit
	}
	if limit < 0 || limit > MaxCallsLimit {
		return CallsResult{}, invalid(errors.Errorf("limit must be between 1 and %d", MaxCallsLimit))
	}
	// Only the form is checked here: which orders work is the server's to
	// say, and it names an order it does not implement.
	if in.Order != "" && !slices.Contains(CallOrders, in.Order) {
		return CallsResult{}, invalid(errors.Errorf("order must be <field>_asc or <field>_desc with a field of %s, not %q",
			strings.Join(CallOrderFields, ", "), in.Order))
	}
	// The conditions a cursor page runs under are the cursor's own: authorize
	// those, not the ones passed beside it (see callsCursor). The cursor's
	// order applies when the caller passes none, so a restart keeps it.
	order := in.Order
	var serverCursor string
	// spanKnown is false for a version 1 cursor: a restart then has no
	// page-1 window to run over.
	spanKnown := true
	if in.Cursor != "" {
		cur, err := decodeCallsCursor(in.Cursor)
		if err != nil {
			return CallsResult{}, invalid(errors.Wrap(err,
				"the cursor is malformed; pass the cursor after \"More calls: --cursor\" or \"next_cursor\" as printed"))
		}
		if len(conditions) > 0 && !sameConditions(conditions, cur.Conditions) {
			return CallsResult{}, &CursorMismatchError{CursorFilters: cur.Conditions, Filters: conditions}
		}
		if order == "" {
			order = cur.Order
		}
		conditions, serverCursor = cur.Conditions, cur.Server
		window, spanKnown = cur.window()
	}
	if err := c.authorize(ctx, namespaces(conditions)); err != nil {
		return CallsResult{}, err
	}
	// kept is nil when no earlier call read /config.
	kept := c.keptCapabilities()
	var caps *model.FilterCapabilities
	if len(conditions) > 0 {
		if caps, err = c.requireFilterModel(ctx); err != nil {
			return CallsResult{}, err
		}
	}

	if order != "" && order != OrderNewest {
		// An unfiltered call checks the answer it saw as kept rather than
		// the cache, which another call may clear in between.
		switch {
		case caps == nil && kept == nil:
			if caps, err = c.fetchFilterCapabilities(ctx); err != nil {
				return CallsResult{}, err
			}
		case caps == nil:
			caps = kept
		}
		if kept != nil && caps != nil && !slices.Contains(caps.Orders, order) {
			// The answer kept from an earlier call may predate an upgrade
			// of the query service: read /config once more. An answer read
			// in this call is not read again.
			if caps, err = c.fetchFilterCapabilities(ctx); err != nil {
				return CallsResult{}, err
			}
		}
		if caps == nil || !slices.Contains(caps.Orders, order) {
			return CallsResult{}, &OrderUnsupportedError{BaseURL: c.shownURL, Order: order}
		}
	}

	query := url.Values(window.values())
	query["filter"] = conditions
	query.Set("limit", strconv.Itoa(limit))
	if order != "" {
		query.Set("order", order)
	}
	var out CallsResult
	var resp callsResponse
	if serverCursor != "" {
		// The window is not re-sent: the server keeps page 1's, and a window
		// resolved again at a later now would contradict it. The conditions
		// are re-sent, so the server rejects a frozen query that has others.
		page := url.Values{"cursor": {serverCursor}, "limit": {strconv.Itoa(limit)}}
		if len(conditions) > 0 {
			page["filter"] = conditions
		}
		// The server freezes the order of page 1 and rejects another one,
		// which restarts the listing below.
		if order != "" {
			page.Set("order", order)
		}
		err = c.getJSON(ctx, "/calls", page, &resp)
		if IsCode(err, CodeCursorRejected) && spanKnown {
			out.Restarted, out.Window = true, &window
			err = c.getJSON(ctx, "/calls", query, &resp)
		}
	} else {
		out.Window = &window
		err = c.getJSON(ctx, "/calls", query, &resp)
	}
	if err != nil {
		return CallsResult{}, err
	}

	out.Calls = make([]Call, 0, len(resp.Calls))
	for _, row := range resp.Calls {
		out.Calls = append(out.Calls, toCall(row))
	}
	if resp.NextCursor != nil {
		var span *ResolvedWindow
		if spanKnown {
			span = &window
		}
		out.NextCursor = encodeCallsCursor(*resp.NextCursor, conditions, order, span)
	}
	if resp.Partial {
		out.Partial = resp.PartialReasons
	}
	if len(out.Calls) == 0 && caps != nil {
		out.ParamFields = paramFields(conditions, caps)
	}
	return out, nil
}

// paramFields lists the fields of the conditions that the server matches as
// call params, because its filter capabilities do not name them.
func paramFields(conditions []string, caps *model.FilterCapabilities) []ParamField {
	builtIn := make([]string, 0, len(caps.Fields))
	for name := range caps.Fields {
		builtIn = append(builtIn, name)
	}
	sort.Strings(builtIn)
	var out []ParamField
	seen := map[string]bool{}
	for _, text := range conditions {
		c, err := model.ParseCondition(text)
		if err != nil || seen[c.Field] {
			continue
		}
		seen[c.Field] = true
		if _, ok := caps.Fields[c.Field]; ok || len(builtIn) == 0 {
			continue
		}
		out = append(out, ParamField{Name: c.Field, NearestField: nearest(c.Field, builtIn)})
	}
	return out
}

// nearest returns the candidate with the smallest edit distance to name; the
// first in order wins a tie.
func nearest(name string, candidates []string) string {
	best, bestDist := "", -1
	for _, cand := range candidates {
		if d := editDistance(strings.ToLower(name), cand); bestDist < 0 || d < bestDist {
			best, bestDist = cand, d
		}
	}
	return best
}

// editDistance is the Levenshtein distance between a and b, in bytes.
func editDistance(a, b string) int {
	prev := make([]int, len(b)+1)
	cur := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev, cur = cur, prev
	}
	return prev[len(b)]
}

func toCall(row model.CallJSON) Call {
	call := Call{
		Ref:            CallRef{PK: row.PK, TsMs: row.TsMs, RetentionClass: row.RetentionClass}.String(),
		Start:          time.UnixMilli(row.TsMs).UTC(),
		DurationMs:     row.DurationMs,
		Method:         row.Method,
		Namespace:      row.PK.PodNamespace,
		Service:        row.PK.PodService,
		Pod:            row.PK.PodName,
		CPUMs:          row.CpuTimeMs,
		WaitMs:         row.WaitTimeMs,
		QueueWaitMs:    row.QueueWaitMs,
		SuspendMs:      row.SuspendMs,
		ChildCalls:     row.ChildCalls,
		Error:          row.ErrorFlag,
		RetentionClass: row.RetentionClass,
		TraceID:        firstParam(row.Params, model.TraceIDParams...),
		RequestID:      firstParam(row.Params, model.RequestIDParams...),
	}
	if u := firstParam(row.Params, "web.url"); u != "" {
		u, _, _ = strings.Cut(u, "#")
		u, _, _ = strings.Cut(u, "?")
		call.HTTP = strings.TrimSpace(firstParam(row.Params, "web.method") + " " + u)
	}
	if row.TruncatedReason != nil {
		call.Truncated = *row.TruncatedReason
	}
	return call
}

// firstParam returns the first non-empty value of the first name that has
// one.
func firstParam(params map[string][]string, names ...string) string {
	for _, name := range names {
		for _, v := range params[name] {
			if v != "" {
				return v
			}
		}
	}
	return ""
}
