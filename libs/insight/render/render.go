// Package render prints libs/insight results as compact text for a model's
// context: aligned columns, times in milliseconds, and one line per fact. The
// profiler CLI prints it by default, and the MCP server returns it beside the
// typed result, so both front ends show an agent the same text.
package render

import (
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Netcracker/qubership-profiler-backend/libs/insight"
)

const timeLayout = "2006-01-02T15:04:05.000Z"

func stamp(t time.Time) string { return t.UTC().Format(timeLayout) }

// safe escapes the characters of s that are not printable, such as \t or
// \x1b, so a recorded value can neither split a column nor drive the
// terminal. IDs, URLs, SQL, and method names come from the profiled service's
// traffic; --json keeps them as recorded.
func safe(s string) string {
	clean := true
	for _, r := range s {
		if r == utf8.RuneError || !unicode.IsPrint(r) {
			clean = false
			break
		}
	}
	if clean {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == utf8.RuneError && size == 1:
			fmt.Fprintf(&b, `\x%02x`, s[i])
		case unicode.IsPrint(r):
			b.WriteRune(r)
		default:
			q := strconv.QuoteRune(r)
			b.WriteString(q[1 : len(q)-1])
		}
		i += size
	}
	return b.String()
}

// errWriter keeps the first write error and fails every later write with it,
// so a text writer can print without checking each call and still report a
// closed pipe or a full disk once, at the end.
type errWriter struct {
	w   io.Writer
	err error
}

func (e *errWriter) Write(p []byte) (int, error) {
	if e.err != nil {
		return 0, e.err
	}
	n, err := e.w.Write(p)
	e.err = err
	return n, err
}

// printf and println drop the per-call error; e.err holds the first one.
func (e *errWriter) printf(format string, a ...any) { _, _ = fmt.Fprintf(e, format, a...) }
func (e *errWriter) println(a ...any)               { _, _ = fmt.Fprintln(e, a...) }

func writeWindow(out *errWriter, w insight.ResolvedWindow) {
	out.printf("Window: %s to %s (%s)\n", stamp(w.From), stamp(w.To), w.To.Sub(w.From))
}

func writePartial(out *errWriter, reasons []string) {
	for _, r := range reasons {
		out.printf("Partial: %s\n", safe(r))
	}
}

// Services prints a services result.
func Services(w io.Writer, res insight.ServicesResult) error {
	out := &errWriter{w: w}
	writeWindow(out, res.Window)
	writePartial(out, res.Partial)
	if len(res.Namespaces) == 0 {
		out.println("No pods have profiling data in the window.")
		return out.err
	}
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	rows := &errWriter{w: tw}
	rows.println("NAMESPACE\tSERVICE\tPOD\tSTARTED\tFIRST CALL\tLAST CALL")
	for _, ns := range res.Namespaces {
		for _, svc := range ns.Services {
			for _, pod := range svc.Pods {
				for _, r := range pod.Restarts {
					rows.printf("%s\t%s\t%s\t%s\t%s\t%s\n",
						safe(ns.Name), safe(svc.Name), safe(pod.Name), stamp(r.StartedAt), stamp(r.FirstCall), stamp(r.LastCall))
				}
			}
		}
	}
	_ = tw.Flush()
	return out.err
}

// Calls prints a calls result. more phrases the input that continues the
// listing for the front end, with one %s for the cursor, such as
// "More calls: --cursor %s"; it is printed when the result has a next cursor.
func Calls(w io.Writer, res insight.CallsResult, more string) error {
	out := &errWriter{w: w}
	if res.Window != nil {
		writeWindow(out, *res.Window)
	}
	if res.Restarted {
		out.println("The cursor was stale, so this is page 1 again.")
	}
	writePartial(out, res.Partial)
	if len(res.Calls) == 0 {
		if res.NextCursor != "" {
			// The server can end a page before it finds a match, so an empty
			// page with a cursor does not mean the listing is exhausted.
			out.println("No calls on this page; follow the cursor below before you conclude that none match.")
		} else {
			out.println("No calls match.")
		}
		for _, f := range res.ParamFields {
			out.printf("%q is not a built-in field, so it matched a call parameter of that name; "+
				"the nearest built-in field is %s.\n", f.Name, f.NearestField)
		}
	} else {
		tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
		rows := &errWriter{w: tw}
		rows.println("START\tDUR ms\tCPU ms\tWAIT ms\tQUEUE ms\tSUSP ms\tERR\tPOD\tMETHOD\tIDS\tREF")
		for _, c := range res.Calls {
			errMark := "-"
			if c.Error {
				errMark = "yes"
			}
			rows.printf("%s\t%d\t%d\t%d\t%d\t%d\t%s\t%s\t%s\t%s\t%s\n",
				stamp(c.Start), c.DurationMs, c.CPUMs, c.WaitMs, c.QueueWaitMs, c.SuspendMs, errMark,
				safe(c.Namespace+"/"+c.Service+"/"+c.Pod), safe(insight.ShortMethod(c.Method)), ids(c), safe(c.Ref))
		}
		_ = tw.Flush()
	}
	if res.NextCursor != "" {
		out.printf(more+"\n", safe(res.NextCursor))
	}
	return out.err
}

// ids joins the identifiers an investigation searches by, and marks a call
// whose tree the collector dropped. Each value is escaped, so the result is
// one cell of the IDS column.
func ids(c insight.Call) string {
	var parts []string
	if c.RequestID != "" {
		parts = append(parts, "request_id="+safe(c.RequestID))
	}
	if c.TraceID != "" {
		parts = append(parts, "trace_id="+safe(c.TraceID))
	}
	if c.HTTP != "" {
		parts = append(parts, safe(c.HTTP))
	}
	if c.Truncated != "" {
		parts = append(parts, "no tree ("+safe(c.Truncated)+")")
	}
	if len(parts) == 0 {
		return "-"
	}
	return strings.Join(parts, " ")
}

// Explain prints an explain result.
func Explain(w io.Writer, res insight.ExplainResult) error {
	out := &errWriter{w: w}
	if c := res.Call; c != nil {
		out.printf("Call: %s\n", safe(c.Ref))
		out.printf("  %s %s %s\n", stamp(c.Start), safe(c.Namespace+"/"+c.Service+"/"+c.Pod),
			safe(insight.ShortMethod(c.Method)))
		if id := ids(*c); id != "-" {
			out.printf("  %s\n", id)
		}
		errText := ""
		if c.Error {
			errText = ", failed"
		}
		out.printf("  duration %d ms, cpu %d ms, wait %d ms, queue %d ms, suspension %d ms%s\n",
			c.DurationMs, c.CPUMs, c.WaitMs, c.QueueWaitMs, c.SuspendMs, errText)
	}
	out.printf("Focus: #%d %s\n", res.FocusNode, safe(res.Focus))

	out.println("\nHot path (#node method  total ms, self ms, executions):")
	writePath(out, res.HotPath, 0)

	if len(res.TopSelf) > 0 {
		out.printf("\nTop methods by self time%s:\n", ofTotal(len(res.TopSelf), res.TopSelfTotal))
		for _, m := range res.TopSelf {
			out.printf("%8d ms  x%-6d %s\n", m.SelfMs, m.Executions, safe(m.Method))
		}
	}
	if len(res.TopSQL) > 0 {
		// A group can join statements against other tables or columns, so the
		// heading says the text is one example of it.
		out.printf("\nTop SQL groups%s, totals with one example statement each "+
			"(a group can join statements against different tables or columns):\n",
			ofTotal(len(res.TopSQL), res.TopSQLTotal))
		for _, s := range res.TopSQL {
			out.printf("%8d ms  x%-6d %s\n", s.DurationMs, s.Executions, safe(s.Statement))
		}
	}
	writeNotes(out, res.Notes)
	return out.err
}

// ofTotal marks a top list that was cut, such as " (10 of 14)".
func ofTotal(shown, total int) string {
	if total <= shown {
		return ""
	}
	return fmt.Sprintf(" (%d of %d)", shown, total)
}

func writePath(out *errWriter, n *insight.PathNode, depth int) {
	if n == nil {
		return
	}
	indent := strings.Repeat("  ", depth)
	line := fmt.Sprintf("%s#%d %s  %d, %d, x%d", indent, n.Node, safe(n.Method), n.TotalMs, n.SelfMs, n.Executions)
	if n.SuspendMs > 0 {
		line += fmt.Sprintf(", susp %d", n.SuspendMs)
	}
	if n.Skipped > 0 {
		line += fmt.Sprintf("  [%d pass-through frames above]", n.Skipped)
	}
	out.println(line)
	for _, ch := range n.Children {
		writePath(out, ch, depth+1)
	}
	if n.Hidden > 0 {
		out.printf("%s  (%d more, %d ms)\n", indent, n.Hidden, n.HiddenMs)
	}
}
