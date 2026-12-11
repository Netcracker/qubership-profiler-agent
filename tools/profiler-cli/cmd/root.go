// Package cmd holds the profiler CLI's commands. Each command parses flags,
// runs one libs/insight operation, and prints the result as compact text
// (libs/insight/render) or, with --json, as the operation's typed result.
package cmd

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Netcracker/qubership-profiler-backend/libs/insight"
	"github.com/pkg/errors"
	"github.com/spf13/cobra"
)

const (
	// urlEnv names the query service base URL when --url is absent.
	urlEnv = "PROFILER_URL"
	// timeoutEnv sets --timeout when the flag is absent.
	timeoutEnv = "PROFILER_TIMEOUT"
	// defaultTimeout bounds a whole command. It stays below the two-minute
	// tool timeout common in agent harnesses, so the CLI reports its own
	// timeout instead of being killed without a word.
	defaultTimeout = 90 * time.Second
)

type rootFlags struct {
	url     string
	json    bool
	timeout time.Duration
	cancel  context.CancelFunc
	// started is set when a command's RunE begins: every earlier failure is
	// a usage error of flags or arguments.
	started bool
}

// NewRoot builds the command tree, writing results to out.
func NewRoot(out io.Writer) *cobra.Command {
	root, _ := newRoot(out)
	return root
}

func newRoot(out io.Writer) (*cobra.Command, *rootFlags) {
	flags := &rootFlags{}
	root := &cobra.Command{
		Use:   "profiler",
		Short: "Investigate slow calls with the Qubership profiler",
		Long: "profiler reads the Qubership profiler backend: list the services with data, find calls by\n" +
			"service, duration, error, or a request or trace ID, explain where a call spent its time, rank\n" +
			"where a service spends its time, count calls over time, and compare two windows.\n\n" +
			"Set the query service URL with --url or " + urlEnv + ", for example after\n" +
			"  kubectl port-forward -n <profiler-namespace> svc/<query-service> 8080:8080\n" +
			"where <query-service> is the Service whose name ends in -query (kubectl get svc -A | grep -- -query),\n" +
			"with " + urlEnv + "=http://localhost:8080.\n\n" +
			"Exit codes:\n" +
			"  0  success\n" +
			"  1  any other failure, such as a query service that predates the filter model\n" +
			"  2  usage error: a flag, an argument, the window, a filter's syntax, a cursor, or a node ID\n" +
			"  3  the query service is unreachable, or the command ran past --timeout\n" +
			"  4  the query service refused the request, such as query_too_wide or call_not_found\n" +
			"With --json, a failure prints a JSON object with code and message to stderr, and nothing to stdout.",
		SilenceUsage:  true,
		SilenceErrors: true,
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			if !cmd.Flags().Changed("timeout") {
				if env := os.Getenv(timeoutEnv); env != "" {
					d, err := time.ParseDuration(env)
					if err != nil || d <= 0 {
						return usageError{errors.Errorf("%s=%q is not a positive duration such as 90s or 5m", timeoutEnv, env)}
					}
					flags.timeout = d
				}
			}
			if flags.timeout <= 0 {
				return usageError{errors.New("--timeout must be a positive duration such as 90s or 5m")}
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), flags.timeout)
			flags.cancel = cancel
			cmd.SetContext(ctx)
			return nil
		},
	}
	root.CompletionOptions.DisableDefaultCmd = true
	root.SetOut(out)
	root.SetFlagErrorFunc(func(_ *cobra.Command, err error) error { return usageError{err} })
	root.PersistentFlags().StringVar(&flags.url, "url", "", "query service base URL (default $"+urlEnv+")")
	root.PersistentFlags().BoolVar(&flags.json, "json", false, "print the result as JSON")
	root.PersistentFlags().DurationVar(&flags.timeout, "timeout", defaultTimeout,
		"bound the whole command, retries included; $"+timeoutEnv+" sets it when the flag is absent")
	root.AddCommand(newServicesCmd(flags), newCallsCmd(flags), newExplainCmd(flags),
		newHotspotsCmd(flags), newTimelineCmd(flags), newCompareCmd(flags))
	return root, flags
}

// Run executes the CLI with args, prints a failure to stderr (as JSON with
// --json), and returns the exit code.
func Run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	root, flags := newRoot(stdout)
	root.SetArgs(args)
	root.SetErr(stderr)
	err := root.ExecuteContext(ctx)
	if flags.cancel != nil {
		flags.cancel()
	}
	if err == nil {
		return exitOK
	}
	f := describe(err, flags)
	// Cobra fails on an unknown command or flag before it parses --json.
	if flags.json || jsonRequested(args) {
		enc := json.NewEncoder(stderr)
		enc.SetIndent("", "  ")
		_ = enc.Encode(f)
	} else {
		_, _ = io.WriteString(stderr, "profiler: "+f.Message+"\n")
	}
	return f.ExitCode
}

// jsonRequested scans args for --json the way the flag parser would read
// it, the last occurrence winning, up to a "--" that ends the flags.
func jsonRequested(args []string) bool {
	on := false
	for _, arg := range args {
		if arg == "--" {
			break
		}
		if arg == "--json" {
			on = true
		} else if value, ok := strings.CutPrefix(arg, "--json="); ok {
			on, _ = strconv.ParseBool(value)
		}
	}
	return on
}

// run marks the command as started, so a later failure is not taken for a
// usage error of its flags.
func (f *rootFlags) run(body func(cmd *cobra.Command, args []string) error) func(*cobra.Command, []string) error {
	return func(cmd *cobra.Command, args []string) error {
		f.started = true
		return body(cmd, args)
	}
}

func (f *rootFlags) client() (*insight.Client, error) {
	u := f.url
	if u == "" {
		u = os.Getenv(urlEnv)
	}
	if u == "" {
		return nil, usageError{errors.New("set --url or " + urlEnv + " to the query service, such as http://localhost:8080")}
	}
	// --timeout bounds the command, so no per-request cap may end it first.
	return insight.New(u, insight.WithRequestTimeout(0))
}

// print writes the result as JSON with --json, or as the command's text.
func (f *rootFlags) print(cmd *cobra.Command, result any, text func(io.Writer) error) error {
	if f.json {
		enc := json.NewEncoder(cmd.OutOrStdout())
		enc.SetIndent("", "  ")
		return enc.Encode(result)
	}
	return text(cmd.OutOrStdout())
}

// windowFlags are the time-range flags of every command but explain.
type windowFlags struct{ since, from, to string }

func (w *windowFlags) add(cmd *cobra.Command) {
	cmd.Flags().StringVar(&w.since, "since", "", "window ending now (or at --to), such as 30m, 6h, or 2d (default 1h)")
	cmd.Flags().StringVar(&w.from, "from", "", "window start, RFC 3339 or Unix milliseconds")
	cmd.Flags().StringVar(&w.to, "to", "", "window end, RFC 3339 or Unix milliseconds (default now)")
}

func (w *windowFlags) window() (insight.Window, error) {
	return insight.ParseWindow(w.since, w.from, w.to)
}

// filterFlags are the condition flags of every command but explain.
type filterFlags struct {
	conditions []string
	service    string
}

func (f *filterFlags) add(cmd *cobra.Command, filterHelp string) {
	cmd.Flags().StringArrayVar(&f.conditions, "filter", nil, filterHelp)
	cmd.Flags().StringVar(&f.service, "service", "", "<namespace>/<service>, shorthand for two conditions")
}

func (f *filterFlags) filters() insight.Filters {
	return insight.Filters{Conditions: f.conditions, Service: f.service}
}
