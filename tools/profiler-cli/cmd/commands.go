package cmd

import (
	"io"

	"github.com/Netcracker/qubership-profiler-backend/libs/insight"
	"github.com/Netcracker/qubership-profiler-backend/libs/insight/render"
	"github.com/pkg/errors"
	"github.com/spf13/cobra"
)

func newServicesCmd(root *rootFlags) *cobra.Command {
	var window windowFlags
	var filters filterFlags
	cmd := &cobra.Command{
		Use:   "services",
		Short: "List the namespaces, services, and pods with profiling data",
		Args:  cobra.NoArgs,
		RunE: root.run(func(cmd *cobra.Command, _ []string) error {
			client, err := root.client()
			if err != nil {
				return err
			}
			w, err := window.window()
			if err != nil {
				return err
			}
			res, err := client.Services(cmd.Context(), insight.ServicesInput{Window: w, Filters: filters.filters()})
			if err != nil {
				return err
			}
			return root.print(cmd, res, func(out io.Writer) error { return render.Services(out, res) })
		}),
	}
	window.add(cmd)
	filters.add(cmd, "namespace, service, or pod condition, such as 'service in billing,orders' "+
		"(repeatable; all must match)")
	return cmd
}

// callsLong is the filter summary of `calls --help`; the skill points here,
// so the field list lives in one place.
const callsLong = `Find calls in a window, newest first (or in the --order you pick), 20 per page unless --limit
says otherwise.

Each --filter is one condition, <field> <operator> <value>; a call must meet all of them.
Quote each condition for the shell. The fields and the operators they take:

  duration                  >, >=, <, <=, between    duration>2s, duration between 100ms..500ms
                                                     (ms or s; a bare number is seconds)
  namespace, service, pod   =, !=, =~, !~, in,       service=billing, pod in billing-1,billing-2
                            not in
  method                    =, !=, =~, !~            method=~OrderController
  class                     =, !=, =~, !~, in,       class=com.example.OrderService
                            not in
  endpoint                  =, !=, =~, !~, in,       endpoint=GET /orders/{id}
                            not in                   (<HTTP method> <path>, IDs in the path as {id})
  retention_class           =, !=, in, not in        retention_class!=short_clean
  error                     =                        error=true
  request_id                =, !=, =~                request_id=abc123 (the x-request-id header)
  trace_id                  =, !=, =~                trace_id=4bf92f3577b34da6a3ce929d0e0e4736
                                                     (OpenTelemetry, Brave, or Jaeger)
  any other name            =, !=, =~, !~, in,       user.tenant=acme (a call parameter of that name)
                            not in

in and not in take a comma-separated list; =~ and !~ take an RE2 regular expression that
matches anywhere in the value. A negation also matches a call that lacks the field, so
trace_id!=abc matches a call without a trace ID. For a field a call can lack (a parameter,
trace_id, request_id, endpoint), =None matches the calls without it and =Any the calls
with it.

A name outside the built-in fields matches a call parameter, so a misspelled field finds
nothing; the empty result then names the nearest built-in field. The query service lists
what it implements under filter_capabilities in /api/v1/config, and rejects the rest with
an error that names the field and the operators it takes.`

func newCallsCmd(root *rootFlags) *cobra.Command {
	var window windowFlags
	var filters filterFlags
	var limit int
	var cursor, order string
	cmd := &cobra.Command{
		Use:   "calls",
		Short: "Find calls by service, duration, error, or a request or trace ID, newest or slowest first",
		Long:  callsLong,
		Example: "  profiler calls --since 30m --filter 'request_id=abc123'\n" +
			"  profiler calls --service prod/billing --filter 'duration>2s' --since 6h\n" +
			"  profiler calls --service prod/billing --order duration_desc --since 24h\n" +
			"  profiler calls --cursor <next cursor from the previous page>",
		Args: cobra.NoArgs,
		RunE: root.run(func(cmd *cobra.Command, _ []string) error {
			if limit < 1 || limit > insight.MaxCallsLimit {
				return usageError{errors.Errorf("--limit must be between 1 and %d", insight.MaxCallsLimit)}
			}
			if cursor != "" {
				for _, name := range []string{"since", "from", "to"} {
					if cmd.Flags().Changed(name) {
						return usageError{errors.Errorf("--%s does not apply with --cursor: the page runs over the window "+
							"of page 1; drop --%s, or drop --cursor to start a new listing", name, name)}
					}
				}
			}
			client, err := root.client()
			if err != nil {
				return err
			}
			w, err := window.window()
			if err != nil {
				return err
			}
			res, err := client.Calls(cmd.Context(), insight.CallsInput{
				Window: w, Filters: filters.filters(), Limit: limit, Cursor: cursor, Order: order,
			})
			if err != nil {
				return err
			}
			return root.print(cmd, res, func(out io.Writer) error { return render.Calls(out, res, "More calls: --cursor %s") })
		}),
	}
	window.add(cmd)
	filters.add(cmd, "condition such as 'duration>1s', 'request_id=abc123', or 'service in billing,orders' "+
		"(repeatable; all must match; see the fields above)")
	cmd.Flags().IntVar(&limit, "limit", insight.DefaultCallsLimit, "calls per page, 1 to 1000")
	cmd.Flags().StringVar(&order, "order", "", "<field>_desc or <field>_asc, with a field of start, duration, cpu, queue, calls, or net; "+
		"start_desc lists the newest calls first (the default), duration_desc the slowest; "+
		"only duration_desc narrows a wide window by itself")
	cmd.Flags().StringVar(&cursor, "cursor", "", "continue from the cursor a previous page printed; the page keeps "+
		"page 1's window and filters, so leave out --since, --from, and --to, and repeat the filters or leave them out")
	return cmd
}

func newExplainCmd(root *rootFlags) *cobra.Command {
	var focus string
	var node int
	var threshold float64
	var maxNodes int
	cmd := &cobra.Command{
		Use:   "explain <call-ref>",
		Short: "Show where a call spent its time: hot path, top methods by self time, and top SQL",
		Example: "  profiler explain 'prod:billing:billing-7f8c:1760420000000:5:12340:0@1760433000123@any_error'\n" +
			"  profiler explain <call-ref> --node 12 --threshold 0.01\n" +
			"  profiler explain <call-ref> --focus Repository.load",
		Args: func(_ *cobra.Command, args []string) error {
			if len(args) != 1 {
				return usageError{errors.New("explain takes one <call-ref>, the REF column of profiler calls")}
			}
			return nil
		},
		RunE: root.run(func(cmd *cobra.Command, args []string) error {
			if maxNodes < 1 || maxNodes > insight.MaxNodesCap {
				return usageError{errors.Errorf("--max-nodes must be between 1 and %d", insight.MaxNodesCap)}
			}
			client, err := root.client()
			if err != nil {
				return err
			}
			in := insight.ExplainInput{Ref: args[0], Focus: focus, MaxNodes: maxNodes}
			if cmd.Flags().Changed("node") {
				in.FocusNode = &node
			}
			// Passed only when set, so the library tells an explicit 0 (no
			// threshold cut) from the default.
			if cmd.Flags().Changed("threshold") {
				in.Threshold = &threshold
			}
			res, err := client.Explain(cmd.Context(), in)
			if err != nil {
				return err
			}
			return root.print(cmd, res, func(out io.Writer) error { return render.Explain(out, res) })
		}),
	}
	cmd.Flags().IntVar(&node, "node", 0, "re-root at this node: a #<id> from an earlier explain of the same call")
	cmd.Flags().StringVar(&focus, "focus", "", "re-root at the slowest node whose method contains this text; the notes list other matches for --node")
	cmd.MarkFlagsMutuallyExclusive("node", "focus")
	cmd.Flags().Float64Var(&threshold, "threshold", insight.DefaultThreshold,
		"hide nodes under this share of the focus node's time, from 0 up to but not including 1; 0 hides only nodes that took 0 ms")
	cmd.Flags().IntVar(&maxNodes, "max-nodes", insight.DefaultMaxNodes, "most nodes in the hot path, 1 to 200")
	return cmd
}
