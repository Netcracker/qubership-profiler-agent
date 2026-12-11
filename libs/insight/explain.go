package insight

import (
	"container/heap"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/Netcracker/qubership-profiler-backend/libs/calltree"
	"github.com/pkg/errors"
)

// Explain defaults and caps. Every result states when a cap cut it: a note
// names the input that widens the hot path, and the top lists carry their
// length before the cut, so a wrong default cannot silently hide the answer.
const (
	DefaultThreshold = 0.05
	DefaultMaxNodes  = 40
	MaxNodesCap      = 200
	topListSize      = 10
	// focusNoteMatches caps the other matches a text focus lists by node.
	focusNoteMatches = 5
	sqlTextLimit     = 300
	// passThroughShare is the 08-ui-backend-requirements §5 rule: a node
	// whose time is at most 10% unexplained by its dominant child collapses
	// into that child.
	passThroughShare = 0.10
)

// ExplainInput selects the call and how much of its tree to show.
type ExplainInput struct {
	// Ref is a call reference from the calls operation.
	Ref string
	// Focus re-roots the reduction at the slowest node whose method contains
	// this text. Empty means the root. A method that runs at several places
	// in the tree matches several nodes; FocusNode picks one of them.
	Focus string
	// FocusNode re-roots the reduction at exactly this node; nil means none.
	// A node ID is the node's preorder index in the call tree as
	// /calls/{pk}/tree serves it: the root is 0 and children count in wire
	// order, before any sorting. The UI numbers its TreeNode.id the same way.
	// Every node of an explain result carries its ID. FocusNode and Focus
	// exclude each other.
	FocusNode *int
	// Threshold drops children below this share of the (focus) root's
	// duration; nil means DefaultThreshold, and 0 drops only children that
	// took 0 ms.
	Threshold *float64
	// MaxNodes caps the hot path; zero means DefaultMaxNodes.
	MaxNodes int
}

// ExplainResult is a call reduced to what a model can read.
type ExplainResult struct {
	// Call is the call's row from /calls; nil when the row was not found,
	// which leaves the tree without CPU and wait figures.
	Call *Call `json:"call,omitempty"`
	// Focus is the method the reduction is rooted at.
	Focus string `json:"focus"`
	// FocusNode is the ID of the node the reduction is rooted at; 0 is the
	// call's root.
	FocusNode int `json:"focus_node"`
	// HotPath is the reduced tree under Focus.
	HotPath *PathNode `json:"hot_path"`
	// TopSelf ranks methods by self time under Focus, at most ten.
	TopSelf []MethodStat `json:"top_self"`
	// TopSelfTotal is the number of methods with self time under Focus;
	// more than len(TopSelf) means the list was cut.
	TopSelfTotal int `json:"top_self_total"`
	// TopSQL ranks SQL statement groups by time under Focus, at most ten.
	TopSQL []SQLStat `json:"top_sql"`
	// TopSQLTotal is the number of SQL statement groups under Focus; more
	// than len(TopSQL) means the list was cut.
	TopSQLTotal int `json:"top_sql_total"`
	// Notes say what was cut and which input shows more.
	Notes []string `json:"notes,omitempty"`
}

// PathNode is one node of the reduced tree. Times are in milliseconds.
type PathNode struct {
	// Node is the node's ID (see ExplainInput.FocusNode). A node a
	// pass-through chain collapsed into keeps its own ID.
	Node      int    `json:"node"`
	Method    string `json:"method"`
	TotalMs   int64  `json:"total_ms"`
	SelfMs    int64  `json:"self_ms"`
	SuspendMs int64  `json:"suspend_ms,omitempty"`
	// Executions is how often the method ran at this place in the tree.
	Executions int64 `json:"executions"`
	// Skipped counts the pass-through frames collapsed above this node.
	Skipped int `json:"skipped,omitempty"`
	// Hidden counts the children cut by the threshold or the node budget,
	// or hidden because they took 0 ms, and HiddenMs their total time. When
	// frames collapsed into this node, their side children, all below the
	// threshold, count here too.
	Hidden   int         `json:"hidden,omitempty"`
	HiddenMs int64       `json:"hidden_ms,omitempty"`
	Children []*PathNode `json:"children,omitempty"`
}

// MethodStat is one method's time summed over its nodes.
type MethodStat struct {
	Method     string `json:"method"`
	SelfMs     int64  `json:"self_ms"`
	Executions int64  `json:"executions"`
	SuspendMs  int64  `json:"suspend_ms,omitempty"`
}

// SQLStat is one group of SQL statements under calltree.SQLSignature, summed
// over the nodes that ran them. The signature keeps only the first character
// of each word, so a group can join statements against different tables or
// columns, not only ones that differ in literals.
type SQLStat struct {
	// Statement is one statement of the group, as an example.
	Statement string `json:"statement"`
	// DurationMs and Executions are the totals of the whole group.
	DurationMs int64 `json:"duration_ms"`
	Executions int64 `json:"executions"`
}

// Explain fetches a call's tree and reduces it: a hot path with pass-through
// chains collapsed and small children cut, the methods with the most self
// time, and the slowest SQL.
func (c *Client) Explain(ctx context.Context, in ExplainInput) (ExplainResult, error) {
	ref, err := ParseCallRef(in.Ref)
	if err != nil {
		return ExplainResult{}, invalid(err)
	}
	opts, err := in.reduceOptions()
	if err != nil {
		return ExplainResult{}, invalid(err)
	}
	if err := c.authorize(ctx, []string{ref.PK.PodNamespace}); err != nil {
		return ExplainResult{}, err
	}
	tree, err := c.tree(ctx, ref)
	if err != nil {
		return ExplainResult{}, err
	}
	res, err := reduce(tree, opts)
	if err != nil {
		return ExplainResult{}, err
	}
	call, partial, err := c.callRow(ctx, ref)
	var apiErr *APIError
	switch {
	case errors.As(err, &apiErr):
		// The tree is already read; a rejected row lookup costs only the
		// header metrics, not the explanation.
		res.Notes = append(res.Notes, "the call's row could not be read ("+apiErr.Error()+
			"), so CPU and wait times are missing")
	case err != nil:
		return ExplainResult{}, err
	case call == nil && len(partial) > 0:
		res.Notes = append(res.Notes, "the call's row is missing because a source failed ("+
			strings.Join(partial, "; ")+"), so CPU and wait times are missing; a retry may find it")
	case call == nil:
		res.Notes = append(res.Notes, "the call's row was not found, so CPU and wait times are missing")
	}
	res.Call = call
	return res, nil
}

// tree fetches and decodes a call's tree. The caller authorizes.
func (c *Client) tree(ctx context.Context, ref CallRef) (*calltree.Tree, error) {
	hints := url.Values{
		"ts_ms":           {strconv.FormatInt(ref.TsMs, 10)},
		"retention_class": {ref.RetentionClass},
	}
	// Accept-Version pins the tree format this client reads, so a server
	// that has moved to a newer one still serves it (02 §2.5.4).
	accept := http.Header{"Accept-Version": {strconv.Itoa(calltree.Version)}}
	body, err := c.getBytes(ctx, "/calls/"+url.PathEscape(ref.PK.PathString())+"/tree", hints, accept)
	if err != nil {
		return nil, err
	}
	tree, version, err := calltree.Decode(body)
	if err != nil {
		return nil, errors.Wrap(err, "decode the call tree")
	}
	if version != calltree.Version {
		return nil, errors.Errorf("the server sent call tree format v%d; this client reads only v%d", version, calltree.Version)
	}
	return tree, nil
}

// callRow finds the call's /calls row: one millisecond of one pod. The hot
// tier answers it cheaply, but the cold tier lists every file of the hour,
// so the cost guard can still reject it. More than a page of calls can
// share that millisecond, and a page can be empty mid-listing (02 §2.3.1), so
// it follows next_cursor until the row turns up or the listing ends. It also
// returns the partial reasons of the pages it read, which explain a row
// that is missing.
func (c *Client) callRow(ctx context.Context, ref CallRef) (*Call, []string, error) {
	pk := ref.PK
	q := url.Values{
		"from":  {strconv.FormatInt(ref.TsMs, 10)},
		"to":    {strconv.FormatInt(ref.TsMs+1, 10)},
		"pod":   {pk.PodNamespace + "/" + pk.PodService + "/" + pk.PodName},
		"limit": {strconv.Itoa(MaxCallsLimit)},
	}
	seen := map[string]bool{}
	var partial []string
	for {
		var resp callsResponse
		if err := c.getJSON(ctx, "/calls", q, &resp); err != nil {
			return nil, nil, err
		}
		for _, row := range resp.Calls {
			if row.PK == pk {
				call := toCall(row)
				return &call, nil, nil
			}
		}
		if resp.Partial {
			for _, r := range resp.PartialReasons {
				if !slices.Contains(partial, r) {
					partial = append(partial, r)
				}
			}
		}
		// A cursor the server already returned would loop forever.
		if resp.NextCursor == nil || seen[*resp.NextCursor] {
			return nil, partial, nil
		}
		seen[*resp.NextCursor] = true
		q = url.Values{"cursor": {*resp.NextCursor}, "limit": {strconv.Itoa(MaxCallsLimit)}}
	}
}

// NodeNotFoundError rejects a focus node the call tree does not have.
type NodeNotFoundError struct {
	// Node is the requested node ID.
	Node int
	// Count is the number of nodes in the tree; IDs run from 0 to Count-1.
	Count int
}

// Error names the valid range and where a node ID comes from.
func (e *NodeNotFoundError) Error() string {
	return fmt.Sprintf("the call tree has no node %d: its %d nodes are numbered 0 to %d; "+
		"take a node ID from an earlier explain result of the same call", e.Node, e.Count, e.Count-1)
}

type reduceOptions struct {
	focus     string
	node      *int
	threshold float64
	maxNodes  int
}

func (in ExplainInput) reduceOptions() (reduceOptions, error) {
	o := reduceOptions{focus: strings.TrimSpace(in.Focus), threshold: DefaultThreshold, maxNodes: in.MaxNodes}
	if in.Threshold != nil {
		o.threshold = *in.Threshold
	}
	if in.FocusNode != nil {
		if o.focus != "" {
			return o, errors.Errorf("set a focus method or a focus node, not both: the node already names one place in the tree")
		}
		if *in.FocusNode < 0 {
			return o, errors.Errorf("focus node must be 0 or greater: the call's root is node 0")
		}
		node := *in.FocusNode
		o.node = &node
	}
	// Written as a range test, so that NaN fails it too.
	if !(o.threshold >= 0 && o.threshold < 1) {
		return o, errors.Errorf("threshold must be a share from 0 up to but not including 1, such as 0.05")
	}
	if o.maxNodes == 0 {
		o.maxNodes = DefaultMaxNodes
	}
	if o.maxNodes < 1 || o.maxNodes > MaxNodesCap {
		return o, errors.Errorf("max nodes must be between 1 and %d", MaxNodesCap)
	}
	return o, nil
}

// reduce is the presentation of a tree for a model. It is pure, so tests run
// it on trees built in memory. It fails only on a focus node the tree does
// not have.
func reduce(tree *calltree.Tree, o reduceOptions) (ExplainResult, error) {
	method := func(n *calltree.Node) string {
		if n.MethodIdx >= 0 && n.MethodIdx < len(tree.Methods) {
			return ShortMethod(tree.Methods[n.MethodIdx])
		}
		return "#" + strconv.Itoa(n.MethodIdx)
	}
	var res ExplainResult
	// walk visits in preorder and Decode keeps the wire order of children,
	// so a node's index here is its node ID.
	nodes := findNodes(tree.Root, func(*calltree.Node) bool { return true })
	ids := make(map[*calltree.Node]int, len(nodes))
	for i, n := range nodes {
		ids[n] = i
	}

	root := tree.Root
	switch {
	case o.node != nil:
		if *o.node >= len(nodes) {
			return ExplainResult{}, &NodeNotFoundError{Node: *o.node, Count: len(nodes)}
		}
		root = nodes[*o.node]
	case o.focus != "":
		matches := findNodes(tree.Root, func(n *calltree.Node) bool {
			return n.MethodIdx >= 0 && n.MethodIdx < len(tree.Methods) && strings.Contains(tree.Methods[n.MethodIdx], o.focus)
		})
		if len(matches) == 0 {
			res.Notes = append(res.Notes, fmt.Sprintf("no method contains %q; showing the whole call", o.focus))
		} else {
			sort.SliceStable(matches, func(i, j int) bool { return matches[i].DurationMs > matches[j].DurationMs })
			root = matches[0]
			if len(matches) > 1 {
				res.Notes = append(res.Notes, focusMatchesNote(o.focus, matches, ids))
			}
		}
	}
	res.Focus = method(root)
	res.FocusNode = ids[root]

	res.HotPath = hotPath(root, method, ids, o, &res.Notes)
	self := rankMethods(methodTotals(root, method))
	res.TopSelf, res.TopSelfTotal = capList(self, topListSize), len(self)
	sqls := collectSQL(root, tree.Params).ranked()
	res.TopSQL, res.TopSQLTotal = capList(sqls, topListSize), len(sqls)
	return res, nil
}

// focusMatchesNote says which of several matches a text focus picked and
// names the others by node ID, slowest first, so the caller can focus on
// another one by node.
func focusMatchesNote(focus string, matches []*calltree.Node, ids map[*calltree.Node]int) string {
	others := make([]string, 0, focusNoteMatches)
	for _, n := range matches[1:] {
		if len(others) == focusNoteMatches {
			break
		}
		others = append(others, fmt.Sprintf("%d (%d ms)", ids[n], n.DurationMs))
	}
	list := strings.Join(others, ", ")
	if rest := len(matches) - 1 - len(others); rest > 0 {
		list += fmt.Sprintf(", and %d more", rest)
	}
	return fmt.Sprintf("%d nodes match %q; showing the slowest, node %d, with %d ms of %d ms over all matches. "+
		"To explain another, pass its node ID to --node: %s",
		len(matches), focus, ids[matches[0]], matches[0].DurationMs, outermostDuration(matches), list)
}

// passThrough returns the child a node collapses into, or nil: one child
// carries at least 90% of the node's time with the same execution count, the
// node has no params of its own (08 §5), the child is at or above minMs, and
// every other child is below it. The last rule keeps a branching node whose
// side child the threshold would show: collapsing it would drop that child
// where no threshold or budget can bring it back.
func passThrough(n *calltree.Node, minMs float64) *calltree.Node {
	if len(n.Params) > 0 || len(n.Children) == 0 || n.DurationMs <= 0 {
		return nil
	}
	dominant := n.Children[0]
	for _, ch := range n.Children[1:] {
		if ch.DurationMs > dominant.DurationMs {
			dominant = ch
		}
	}
	// Executions counts the whole subtree (02 §2.5.3); the per-node count is
	// what tells a pass-through from a loop.
	if dominant.SelfExecutions != n.SelfExecutions {
		return nil
	}
	// A dominant child below the threshold is one the hot path hides; landing
	// on it would show it.
	if belowThreshold(dominant, minMs) {
		return nil
	}
	if float64(n.DurationMs-dominant.DurationMs) > passThroughShare*float64(n.DurationMs) {
		return nil
	}
	for _, ch := range n.Children {
		if ch != dominant && !belowThreshold(ch, minMs) {
			return nil
		}
	}
	return dominant
}

// belowThreshold reports whether the hot path hides n as too small to show.
// minMs stays fractional: rounding it down would show a 1 ms child of a
// 21 ms call at 5%, whose cutoff is 1.05 ms.
func belowThreshold(n *calltree.Node, minMs float64) bool {
	return float64(n.DurationMs) < minMs || n.DurationMs == 0
}

// collapsed is where a pass-through chain lands: the node shown, the count of
// frames skipped above it, and the side children of those frames, which are
// all below the threshold and are reported as hidden on the landed node.
// droppedTimed counts the dropped children that took time, which a lower
// threshold would show.
type collapsed struct {
	node         *calltree.Node
	skipped      int
	dropped      int
	droppedTimed int
	droppedMs    int64
}

// collapse follows pass-through chains from n.
func collapse(n *calltree.Node, minMs float64) collapsed {
	c := collapsed{node: n}
	for next := passThrough(c.node, minMs); next != nil; next = passThrough(c.node, minMs) {
		for _, ch := range c.node.Children {
			if ch != next {
				c.dropped++
				c.droppedMs += ch.DurationMs
				if ch.DurationMs > 0 {
					c.droppedTimed++
				}
			}
		}
		c.node, c.skipped = next, c.skipped+1
	}
	return c
}

// pathItem is a frontier entry of the hot-path expansion: a child not yet
// shown, its parent among the shown nodes, and its place in push order.
type pathItem struct {
	child  *calltree.Node
	parent *PathNode
	seq    int
}

// pathQueue pops the slowest child first; push order breaks ties, so equal
// siblings keep the tree's order.
type pathQueue []pathItem

func (q pathQueue) Len() int { return len(q) }
func (q pathQueue) Less(i, j int) bool {
	if q[i].child.DurationMs != q[j].child.DurationMs {
		return q[i].child.DurationMs > q[j].child.DurationMs
	}
	return q[i].seq < q[j].seq
}
func (q pathQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *pathQueue) Push(x any)   { *q = append(*q, x.(pathItem)) }
func (q *pathQueue) Pop() any     { old := *q; it := old[len(old)-1]; *q = old[:len(old)-1]; return it }

// hotPath expands the tree most-expensive-first. A node takes one of the
// MaxNodes slots only when it leaves the frontier, so the slots go to the
// slowest nodes at any depth rather than to the first wide level, and every
// shown node's ancestors are shown before it. Every child of a shown node
// ends up shown or counted in its parent's Hidden and HiddenMs.
//
// The notes count only nodes a flag brings back: a child that took 0 ms is
// hidden at every threshold, so it counts in Hidden but in no note.
func hotPath(root *calltree.Node, method func(*calltree.Node) string, ids map[*calltree.Node]int, o reduceOptions, notes *[]string) *PathNode {
	minMs := o.threshold * float64(root.DurationMs)
	queue := &pathQueue{}
	seq, thresholdCut, budgetCut := 0, 0, 0
	// show adds the node a chain from n lands on and queues its children.
	show := func(n *calltree.Node) *PathNode {
		c := collapse(n, minMs)
		p := &PathNode{
			Node: ids[c.node], Method: method(c.node), TotalMs: c.node.DurationMs, SelfMs: c.node.SelfDurationMs,
			SuspendMs: c.node.SuspensionMs, Executions: c.node.SelfExecutions, Skipped: c.skipped,
			Hidden: c.dropped, HiddenMs: c.droppedMs,
		}
		thresholdCut += c.droppedTimed
		for _, ch := range c.node.Children {
			if belowThreshold(ch, minMs) {
				p.Hidden++
				p.HiddenMs += ch.DurationMs
				if ch.DurationMs > 0 {
					thresholdCut++
				}
				continue
			}
			heap.Push(queue, pathItem{child: ch, parent: p, seq: seq})
			seq++
		}
		return p
	}
	out := show(root)
	shown := 1
	for queue.Len() > 0 {
		it := heap.Pop(queue).(pathItem)
		if shown >= o.maxNodes {
			it.parent.Hidden++
			it.parent.HiddenMs += it.child.DurationMs
			budgetCut++
			continue
		}
		it.parent.Children = append(it.parent.Children, show(it.child))
		shown++
	}
	if thresholdCut > 0 {
		*notes = append(*notes, fmt.Sprintf("%d nodes under %s%% of %d ms are hidden; a lower --threshold shows them",
			thresholdCut, strconv.FormatFloat(o.threshold*100, 'g', 3, 64), root.DurationMs))
	}
	if budgetCut > 0 {
		more := "--node on a node deeper in the tree shows more"
		if o.maxNodes < MaxNodesCap {
			more = fmt.Sprintf("a larger --max-nodes (up to %d), or --node on a node deeper in the tree, shows more", MaxNodesCap)
		}
		*notes = append(*notes, fmt.Sprintf("the hot path holds at most %d nodes (--max-nodes) and %d nodes are hidden; %s",
			o.maxNodes, budgetCut, more))
	}
	return out
}

// methodTotals sums self time, executions, and suspension per method under
// root, keyed by the short method name.
func methodTotals(root *calltree.Node, method func(*calltree.Node) string) map[string]*MethodStat {
	byMethod := map[string]*MethodStat{}
	walk(root, func(n *calltree.Node) {
		name := method(n)
		s := byMethod[name]
		if s == nil {
			s = &MethodStat{Method: name}
			byMethod[name] = s
		}
		s.SelfMs += n.SelfDurationMs
		s.Executions += n.SelfExecutions
		s.SuspendMs += n.SelfSuspensionMs
	})
	return byMethod
}

// rankMethods lists the methods with self time, the most first.
func rankMethods(byMethod map[string]*MethodStat) []MethodStat {
	out := make([]MethodStat, 0, len(byMethod))
	for _, s := range byMethod {
		if s.SelfMs > 0 {
			out = append(out, *s)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].SelfMs != out[j].SelfMs {
			return out[i].SelfMs > out[j].SelfMs
		}
		return out[i].Method < out[j].Method
	})
	return out
}

// sqlGroup is one statement group being summed.
type sqlGroup struct {
	stat SQLStat
	// slowestMs picks the representative text: the value of the slowest
	// group folded in.
	slowestMs int64
}

// fold adds another group of the same statement.
func (g *sqlGroup) fold(text string, durationMs, executions int64) {
	if durationMs > g.slowestMs {
		g.stat.Statement, g.slowestMs = text, durationMs
	}
	g.stat.DurationMs += durationMs
	g.stat.Executions += executions
}

// sqlTotals are the statement groups of a tree, by key: "sql:<signature>",
// "other", or "unresolved:<reference>".
type sqlTotals map[string]*sqlGroup

// add folds a group into the group of its key.
func (t sqlTotals) add(key, text string, durationMs, executions int64) {
	g := t[key]
	if g == nil {
		g = &sqlGroup{slowestMs: -1}
		t[key] = g
	}
	g.fold(text, durationMs, executions)
}

// collectSQL sums the groups of every `sql` param under root. Each node
// already folded its statements by calltree.SQLSignature, but it keeps the
// first value it saw, so two nodes can hold the same statement with
// different literals; collectSQL keys by the same signature to fold them
// again (as the UI's params-summary.ts does). The ::other bucket and each
// unresolved reference keep identities of their own.
func collectSQL(root *calltree.Node, params []string) sqlTotals {
	byKey := sqlTotals{}
	walk(root, func(n *calltree.Node) {
		for _, p := range n.Params {
			if p.ParamIdx < 0 || p.ParamIdx >= len(params) || params[p.ParamIdx] != "sql" {
				continue
			}
			for _, g := range p.Groups {
				var key, text string
				switch {
				case g.Value == calltree.OtherGroupValue:
					key, text = "other", "(other statements)"
				case g.Unresolved:
					key, text = "unresolved:"+g.Value, "(statement text unavailable: "+g.Value+")"
				default:
					key, text = "sql:"+calltree.SQLSignature(g.Value), strings.Join(strings.Fields(g.Value), " ")
				}
				byKey.add(key, text, g.DurationMs, g.Executions)
			}
		}
	})
	return byKey
}

// ranked lists the groups, the slowest first. Only the emitted text is
// truncated, so a shared long prefix cannot merge two statements.
func (t sqlTotals) ranked() []SQLStat {
	out := make([]SQLStat, 0, len(t))
	for _, g := range t {
		s := g.stat
		s.Statement = truncate(s.Statement, sqlTextLimit)
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].DurationMs != out[j].DurationMs {
			return out[i].DurationMs > out[j].DurationMs
		}
		return out[i].Statement < out[j].Statement
	})
	return out
}

// capList keeps the first n entries.
func capList[T any](list []T, n int) []T {
	if len(list) > n {
		return list[:n]
	}
	return list
}

// ShortMethod drops the return type before the name, and the source file and
// jar after it, that the Java agent writes into a method name:
// "void com.a.B.m(long) (B.java) [b.jar]" becomes "com.a.B.m(long)".
func ShortMethod(full string) string {
	s := full
	if i := strings.Index(s, ") ("); i >= 0 {
		s = s[:i+1]
	}
	open := strings.IndexByte(s, '(')
	head := s
	if open >= 0 {
		head = s[:open]
	}
	if sp := strings.LastIndexByte(head, ' '); sp >= 0 {
		s = s[sp+1:]
	}
	return s
}

func walk(n *calltree.Node, visit func(*calltree.Node)) {
	visit(n)
	for _, ch := range n.Children {
		walk(ch, visit)
	}
}

func findNodes(n *calltree.Node, match func(*calltree.Node) bool) []*calltree.Node {
	var out []*calltree.Node
	walk(n, func(x *calltree.Node) {
		if match(x) {
			out = append(out, x)
		}
	})
	return out
}

// outermostDuration sums the matches that have no matching ancestor: the
// time the method's outermost frames cover. Adding a nested match would
// count its time twice.
func outermostDuration(matches []*calltree.Node) int64 {
	inner := map[*calltree.Node]bool{}
	for _, m := range matches {
		if inner[m] {
			continue
		}
		for _, ch := range m.Children {
			walk(ch, func(n *calltree.Node) { inner[n] = true })
		}
	}
	var sum int64
	for _, m := range matches {
		if !inner[m] {
			sum += m.DurationMs
		}
	}
	return sum
}
