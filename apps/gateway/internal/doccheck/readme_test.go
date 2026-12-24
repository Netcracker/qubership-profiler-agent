// Package doccheck checks that the settings and metrics tables of the
// gateway README match the code.
package doccheck

import (
	"context"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/zap"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/extension/profilerdumps"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/extension/profilertcp"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/dumps"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/tcp"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
)

// statement is text the README must carry: in the settings row of key, or
// anywhere when key is empty.
type statement struct{ key, text string }

// surface ties the README sections of one extension to its code.
type surface struct {
	// settings and metrics are the README headings of its tables.
	settings, metrics string
	// config is the default config of the extension.
	config any
	// create creates every instrument the surface reports on mp.
	create func(mp metric.MeterProvider) error
	// labels lists the label values of the instruments whose measurements
	// create does not record.
	labels map[string]map[string][]string
	// statements are the operator facts the README must keep.
	statements []statement
}

var surfaces = []surface{{
	settings: "`profiler_dumps` settings",
	metrics:  "`profiler_dumps` metrics",
	config:   profilerdumps.NewFactory().CreateDefaultConfig(),
	create: func(mp metric.MeterProvider) error {
		_, err := dumps.New(dumps.Config{MeterProvider: mp, Logger: zap.NewNop()})
		return err
	},
	labels: map[string]map[string][]string{
		dumps.UploadBytes: {"dump_type": rules.DumpTypes, "outcome": dumps.Outcomes},
	},
	statements: []statement{
		{"max_body_size", "rejects a body over 10 GiB with 413"},
		{"max_body_size", "discards such an upload with 204"},
		{"max_body_size_per_type", "may exceed it"},
		{"max_body_size_per_type", "rejects a body over 10 GiB with 413"},
		{"response_header_timeout", "must exceed `DIAGNOSTIC_UPLOAD_TIMEOUT`"},
		{"response_header_timeout", "the store's time after the last byte"},
		{"idle_timeout", "keep-alive idle"},
		{"", "trailing-dot FQDN"},
	},
}, {
	settings: "`profiler_tcp` settings",
	metrics:  "`profiler_tcp` metrics",
	config:   profilertcp.NewFactory().CreateDefaultConfig(),
	create: func(mp metric.MeterProvider) error {
		shared, err := telemetry.New(mp, tcp.Scope, string(rules.TCP))
		if err != nil {
			return err
		}
		d := tcp.NewDiscarder(0, 1, shared, zap.NewNop())
		_, err = tcp.New(tcp.Config{MaxConnections: 1, CopyBufferSize: 1},
			rules.NewPolicy(rules.Discard, nil, false, func() {}), d, shared, mp, zap.NewNop())
		return err
	},
	labels: map[string]map[string][]string{
		tcp.ConnectionsTotal:  {"mode": {string(rules.Passthrough), string(rules.Discard)}},
		tcp.ConnectionsClosed: {"reason": tcp.Reasons, "state": tcp.States},
	},
}}

// sharedMetrics is the heading of the table of the families both surfaces
// report.
const sharedMetrics = "Shared metrics"

// createShared records one measurement of every shared family for each
// surface, so the recorder sees every label value.
func createShared(mp metric.MeterProvider) error {
	ctx := context.Background()
	for _, s := range []rules.Surface{rules.Dumps, rules.TCP} {
		sh, err := telemetry.New(mp, "doccheck", string(s))
		if err != nil {
			return err
		}
		sh.Forwarded(ctx, 1)
		sh.Discarded(ctx, 1)
		sh.UpstreamError(ctx)
		sh.RulesReload(ctx, true)
		sh.RulesReload(ctx, false)
		sh.PassthroughWithoutUpstream(ctx)
	}
	return nil
}

func TestReadmeSettingsTablesMatchTheConfig(t *testing.T) {
	readme := readReadme(t)
	for _, s := range surfaces {
		rows := table(t, readme, s.settings)
		var keys []string
		for _, r := range rows {
			keys = append(keys, strings.Trim(r[0], "`"))
		}
		want := configKeys(reflect.TypeOf(s.config).Elem(), "")
		slices.Sort(keys)
		slices.Sort(want)
		if !slices.Equal(keys, want) {
			t.Errorf("%s: the README lists keys %v; the config has %v", s.settings, keys, want)
		}
		for _, st := range s.statements {
			text := readme
			if st.key != "" {
				text = strings.Join(row(rows, "`"+st.key+"`"), " | ")
			}
			if !strings.Contains(text, st.text) {
				t.Errorf("%s: the README lost %q from %q", s.settings, st.text, st.key)
			}
		}
	}
}

func TestReadmeMetricsTablesMatchTheInstruments(t *testing.T) {
	readme := readReadme(t)
	got := map[string]family{}
	headings := []string{sharedMetrics}
	for _, s := range surfaces {
		headings = append(headings, s.metrics)
	}
	for _, h := range headings {
		for _, r := range table(t, readme, h) {
			name := strings.Trim(r[0], "`")
			if _, dup := got[name]; dup {
				t.Errorf("the README lists %s twice", name)
			}
			got[name] = family{kind: r[1], help: r[2], labels: parseLabels(r[3])}
		}
	}

	rec := &recorder{families: map[string]*family{}}
	if err := createShared(rec); err != nil {
		t.Fatal(err)
	}
	for _, s := range surfaces {
		if err := s.create(rec); err != nil {
			t.Fatal(err)
		}
		for name, labels := range s.labels {
			for k, vs := range labels {
				rec.families[name].labels[k] = sorted(vs)
			}
		}
	}

	for name, f := range rec.families {
		g, ok := got[name]
		switch {
		case !ok:
			t.Errorf("the README does not list %s", name)
		case !reflect.DeepEqual(g, *f):
			t.Errorf("%s: the README has %+v; the code has %+v", name, g, *f)
		}
	}
	for name := range got {
		if _, ok := rec.families[name]; !ok {
			t.Errorf("the README lists %s, which the code does not create", name)
		}
	}
}

func readReadme(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// table returns the body rows of the first table under the heading line
// that ends with heading, each split into trimmed cells.
func table(t *testing.T, readme, heading string) [][]string {
	t.Helper()
	lines := strings.Split(readme, "\n")
	start := slices.IndexFunc(lines, func(l string) bool {
		return strings.HasPrefix(l, "#") && strings.HasSuffix(l, "# "+heading)
	})
	if start < 0 {
		t.Fatalf("the README has no heading %q", heading)
	}
	var rows [][]string
	for _, l := range lines[start+1:] {
		if strings.HasPrefix(l, "#") {
			break
		}
		if !strings.HasPrefix(l, "|") {
			if len(rows) > 0 {
				break
			}
			continue
		}
		var cells []string
		for c := range strings.SplitSeq(strings.Trim(l, "|"), "|") {
			cells = append(cells, strings.TrimSpace(c))
		}
		rows = append(rows, cells)
	}
	if len(rows) < 3 {
		t.Fatalf("the README has no table rows under %q", heading)
	}
	return rows[2:] // the header and the separator
}

func row(rows [][]string, first string) []string {
	for _, r := range rows {
		if r[0] == first {
			return r
		}
	}
	return nil
}

// configKeys returns the mapstructure keys of t, with the keys of a nested
// struct prefixed by its key and a dot.
func configKeys(t reflect.Type, prefix string) []string {
	var keys []string
	for i := range t.NumField() {
		f := t.Field(i)
		tag, _, _ := strings.Cut(f.Tag.Get("mapstructure"), ",")
		if f.Name == "_" || tag == "" {
			continue
		}
		if f.Type.Kind() == reflect.Struct && f.Type.PkgPath() != "time" {
			keys = append(keys, configKeys(f.Type, prefix+tag+".")...)
			continue
		}
		keys = append(keys, prefix+tag)
	}
	return keys
}

var backticked = regexp.MustCompile("`([^`]*)`")

// parseLabels reads a labels cell such as "`k` = `a`, `b`; `j` = `c`", or
// "none".
func parseLabels(cell string) map[string][]string {
	labels := map[string][]string{}
	if cell == "none" {
		return labels
	}
	for part := range strings.SplitSeq(cell, ";") {
		k, vs, _ := strings.Cut(part, "=")
		var values []string
		for _, m := range backticked.FindAllStringSubmatch(vs, -1) {
			values = append(values, m[1])
		}
		labels[strings.Trim(strings.TrimSpace(k), "`")] = sorted(values)
	}
	return labels
}

func sorted(vs []string) []string {
	vs = slices.Clone(vs)
	slices.Sort(vs)
	return slices.Compact(vs)
}

// family is one metric family as the README documents it.
type family struct {
	kind, help string
	labels     map[string][]string
}

// recorder is a MeterProvider that records each instrument it creates and
// the label values of each measurement.
type recorder struct {
	noop.MeterProvider
	families map[string]*family
}

func (r *recorder) Meter(string, ...metric.MeterOption) metric.Meter { return meter{r: r} }

// add returns the family of name. A second instrument of that name joins
// the family, and a different kind or help text makes the family differ
// from any README row.
func (r *recorder) add(name, kind, help string) *family {
	f, ok := r.families[name]
	if !ok {
		f = &family{kind: kind, help: help, labels: map[string][]string{}}
		r.families[name] = f
	}
	if f.kind != kind || f.help != help {
		f.kind, f.help = f.kind+" or "+kind, f.help+" or "+help
	}
	return f
}

type meter struct {
	noop.Meter
	r *recorder
}

func (m meter) Int64Counter(name string, opts ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	return counter{f: m.r.add(name, "counter", metric.NewInt64CounterConfig(opts...).Description())}, nil
}

func (m meter) Int64UpDownCounter(name string, opts ...metric.Int64UpDownCounterOption) (metric.Int64UpDownCounter, error) {
	return upDownCounter{f: m.r.add(name, "up-down counter", metric.NewInt64UpDownCounterConfig(opts...).Description())}, nil
}

type counter struct {
	noop.Int64Counter
	f *family
}

func (c counter) Add(_ context.Context, _ int64, opts ...metric.AddOption) { c.f.record(opts) }

type upDownCounter struct {
	noop.Int64UpDownCounter
	f *family
}

func (c upDownCounter) Add(_ context.Context, _ int64, opts ...metric.AddOption) { c.f.record(opts) }

func (f *family) record(opts []metric.AddOption) {
	set := metric.NewAddConfig(opts).Attributes()
	for it := set.Iter(); it.Next(); {
		kv := it.Attribute()
		f.labels[string(kv.Key)] = sorted(append(f.labels[string(kv.Key)], kv.Value.String()))
	}
}
