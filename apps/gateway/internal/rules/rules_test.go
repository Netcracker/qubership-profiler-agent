package rules

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit"
)

// The shared file of the README example: one tcp rule, one dumps rule, and
// one rule both surfaces evaluate.
const readmeExample = `
rules:
  - match:
      service: "chatty-*"
    mode: discard
  - match:
      namespace: "load-test-*"
      dump_type: [hprof]
    mode: discard
  - match: { namespace: "billing" }
    mode: passthrough
`

// TestRulesGoldenAcceptance runs each file through Load, both For calls, and
// a policy with and without an upstream. Acceptance must not depend on the
// surface or the upstream.
func TestRulesGoldenAcceptance(t *testing.T) {
	for _, tc := range []struct {
		name, file, err string
	}{
		{"bad glob in a tcp-only rule", "rules: [{match: {service: \"[a\"}, mode: discard}]",
			`rule 1: service glob "[a": syntax error in pattern`},
		{"bad mode in a dumps-only rule", "rules: [{match: {namespace: a}, mode: discard}, {match: {dump_type: [hprof]}, mode: drop}]",
			`rule 2: mode is "drop"; use passthrough or discard`},
		{"missing mode", "rules: [{match: {namespace: a}}]", `rule 1: mode is ""; use passthrough or discard`},
		{"empty dump_type", "rules: [{match: {dump_type: []}, mode: discard}]",
			"rule 1: dump_type is an empty list; remove the key to match every dump type"},
		{"unknown dump_type", "rules: [{match: {dump_type: [heap]}, mode: discard}]",
			`rule 1: dump_type "heap" is unknown; use one of [hprof td gc other]`},
		{"service with dump_type", "rules: [{match: {service: a, dump_type: [td]}, mode: discard}]",
			"rule 1: no surface evaluates all of its keys"},
		{"unknown match key", "rules: [{match: {container: a}, mode: discard}]", "field container not found"},
		{"unknown top-level key", "rule: []", "field rule not found"},
		{"second YAML document", "rules: []\n---\nrules: []\n", "the file holds more than one YAML document"},
		{"null namespace", "rules:\n  - match:\n      namespace:\n    mode: discard\n",
			"rule 1: namespace has no value; set one or remove the key"},
		{"null dump_type", "rules: [{match: {namespace: a}, mode: discard}, {match: {dump_type: null}, mode: discard}]",
			"rule 2: dump_type has no value; set one or remove the key"},
		{"null match", "rules:\n  - match:\n    mode: discard\n", "rule 1: match has no value; set one or remove the key"},
		{"merge key", "rules:\n  - match:\n      <<: {namespace: null}\n    mode: discard\n",
			"line 3: YAML merge key << is not allowed in a rules file"},
		{"alias", "rules:\n  - match: &any {namespace: null}\n    mode: discard\n  - match: *any\n    mode: discard\n",
			"line 2: YAML anchor &any is not allowed in a rules file"},
		{"not YAML", "rules: [", "yaml"},
		{"empty file", "", ""},
		{"no rules", "rules: []", ""},
		{"comments only", "# no rules yet\n", ""},
		{"shared file", readmeExample, ""},
		{"passthrough rule", "rules: [{match: {namespace: a}, mode: passthrough}]", ""},
		{"no match keys", "rules: [{match: {}, mode: discard}, {mode: discard}]", ""},
	} {
		passthrough := tc.name == "passthrough rule"
		t.Run(tc.name, func(t *testing.T) {
			for _, s := range []Surface{Dumps, TCP} {
				for _, up := range []bool{true, false} {
					f, err := Load([]byte(tc.file))
					if tc.err != "" {
						require.Error(t, err, "%s, upstream %v", s, up)
						assert.Contains(t, err.Error(), tc.err)
						continue
					}
					require.NoError(t, err, "%s, upstream %v", s, up)
					hook := 0
					p := NewPolicy(Discard, nil, up, func() { hook++ })
					p.SetFile(f.For(s))
					if !passthrough {
						continue
					}
					// Accepted on both surfaces; without an upstream the rule
					// discards and the hook counts it.
					id := Identity{Namespace: Some("a"), Pod: Some("p"), Service: Some("svc")}
					if s == Dumps {
						id = Identity{Namespace: Some("a"), Pod: Some("p"), DumpType: Some("td")}
					}
					want, wantHook := Passthrough, 0
					if !up {
						want, wantHook = Discard, 1
					}
					assert.Equal(t, want, p.Eval(id), "%s, upstream %v", s, up)
					assert.Equal(t, wantHook, hook, "%s, upstream %v", s, up)
				}
			}
		})
	}
}

func TestForKeepsTheRulesTheSurfaceEvaluates(t *testing.T) {
	f, err := Load([]byte(readmeExample))
	require.NoError(t, err)
	dumps, tcp := f.For(Dumps), f.For(TCP)
	assert.Equal(t, 2, dumps.Kept())
	assert.Equal(t, 1, dumps.Skipped())
	assert.Equal(t, 2, tcp.Kept())
	assert.Equal(t, 1, tcp.Skipped())
	assert.Equal(t, []int{3}, dumps.PassthroughPositions())
	assert.Equal(t, []int{3}, tcp.PassthroughPositions())
}

func TestPassthroughRuleWithoutUpstreamDiscardsAndCounts(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	sh, err := telemetry.New(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), "test", "dumps")
	require.NoError(t, err)
	f, err := Load([]byte(readmeExample))
	require.NoError(t, err)

	p := NewPolicy(Passthrough, nil, false, func() { sh.PassthroughWithoutUpstream(t.Context()) })
	p.SetFile(f.For(Dumps))
	billing := Identity{Namespace: Some("billing"), Pod: PodOf("api-1"), DumpType: Some("td")}
	assert.Equal(t, Discard, p.Eval(billing))
	assert.Equal(t, Discard, p.Eval(billing))
	testkit.RequireMetric(t, reader, telemetry.PassthroughWithoutUpstream, map[string]string{"surface": "dumps"}, 2)

	withUpstream := NewPolicy(Discard, nil, true, func() { t.Error("the hook ran on a surface with an upstream") })
	withUpstream.SetFile(f.For(Dumps))
	assert.Equal(t, Passthrough, withUpstream.Eval(billing))
}

func TestEvalOrderIsFileThenInlineThenDefault(t *testing.T) {
	inline, err := Inline([]Rule{
		{Match: Match{Namespace: ptr("a")}, Mode: Passthrough},
		{Match: Match{Namespace: ptr("b")}, Mode: Passthrough},
	}, TCP)
	require.NoError(t, err)
	f, err := Load([]byte("rules: [{match: {namespace: a}, mode: discard}, {match: {namespace: a}, mode: passthrough}]"))
	require.NoError(t, err)
	p := NewPolicy(Discard, inline, true, nil)

	assert.Equal(t, Passthrough, p.Eval(tcpID("a", "svc", "pod")), "inline before the first file load")
	p.SetFile(f.For(TCP))
	assert.Equal(t, Discard, p.Eval(tcpID("a", "svc", "pod")), "the first matching file rule")
	assert.Equal(t, Passthrough, p.Eval(tcpID("b", "svc", "pod")), "an inline rule when no file rule matches")
	assert.Equal(t, Discard, p.Eval(tcpID("c", "svc", "pod")), "the default mode")
}

func TestKeysCombineWithAnd(t *testing.T) {
	p := policy(t, TCP, `rules: [{match: {namespace: "billing", service: "api-*"}, mode: discard}]`)
	assert.Equal(t, Discard, p.Eval(tcpID("billing", "api-v2", "p")))
	assert.Equal(t, Passthrough, p.Eval(tcpID("billing", "worker", "p")))
	assert.Equal(t, Passthrough, p.Eval(tcpID("orders", "api-v2", "p")))
}

func TestRuleNeverMatchesAnAbsentKey(t *testing.T) {
	p := policy(t, Dumps, `rules: [{match: {namespace: "*"}, mode: discard}, {match: {pod: "*"}, mode: discard}]`)
	// A dump path with eight segments carries no namespace and no pod.
	assert.Equal(t, Passthrough, p.Eval(Identity{DumpType: Some("td")}))
	// The empty string is a present value, and "*" matches it.
	assert.Equal(t, Discard, p.Eval(Identity{Namespace: Some(""), DumpType: Some("td")}))
}

func TestRuleWithNoMatchKeysMatchesEveryIdentity(t *testing.T) {
	for _, file := range []string{"rules: [{match: {}, mode: discard}]", "rules: [{mode: discard}]"} {
		assert.Equal(t, Discard, policy(t, TCP, file).Eval(tcpID("ns", "svc", "pod_1")), file)
		assert.Equal(t, Discard, policy(t, TCP, file).Eval(Identity{}), file)
		assert.Equal(t, Discard, policy(t, Dumps, file).Eval(dumpsID("ns", "pod_1", "hprof")), file)
		assert.Equal(t, Discard, policy(t, Dumps, file).Eval(Identity{DumpType: Some("td")}), file)
	}
}

func TestDumpTypeMatchesOnlyTheListedTypes(t *testing.T) {
	p := policy(t, Dumps, `rules: [{match: {namespace: "ns", dump_type: [hprof, gc]}, mode: discard}]`)
	for typ, want := range map[string]Mode{"hprof": Discard, "gc": Discard, "td": Passthrough, "other": Passthrough} {
		assert.Equal(t, want, p.Eval(dumpsID("ns", "pod_1", typ)), typ)
	}
}

// The selectors below use the pod strings the real clients send: the agent's
// handshake and the diagtools URL append "_<start timestamp>", and diagtools
// falls back to the host name without a suffix.
func TestExactPodSelectorsMatchTheFormsClientsSend(t *testing.T) {
	file := `rules: [{match: {namespace: "billing", pod: "api-7d9f8b6c5-x2x4z"}, mode: discard}]`
	tcp := policy(t, TCP, file)
	assert.Equal(t, Discard, tcp.Eval(tcpID("billing", "api", "api-7d9f8b6c5-x2x4z_1732924800000")))
	assert.Equal(t, Passthrough, tcp.Eval(tcpID("billing", "api", "api-7d9f8b6c5-other_1732924800000")))

	dumps := policy(t, Dumps, file)
	assert.Equal(t, Discard, dumps.Eval(dumpsID("billing", "api-7d9f8b6c5-x2x4z_1732924800000", "td")))
	assert.Equal(t, Discard, dumps.Eval(dumpsID("billing", "api-7d9f8b6c5-x2x4z", "td")), "host name fallback")
	assert.Equal(t, Passthrough, dumps.Eval(dumpsID("billing-2", "api-7d9f8b6c5-x2x4z_1", "td")))
}

func TestPodOfCutsAtTheFirstUnderscore(t *testing.T) {
	assert.Equal(t, Some("api-1"), PodOf("api-1_1732924800000"))
	assert.Equal(t, Some("api-1"), PodOf("api-1_1_2"))
	assert.Equal(t, Some("host"), PodOf("host"))
	assert.Equal(t, Some(""), PodOf("_1"))
}

func TestInlineRulesMustBeKeptBySurface(t *testing.T) {
	svc := []Rule{{Match: Match{Service: ptr("a")}, Mode: Discard}}
	_, err := Inline(svc, Dumps)
	require.EqualError(t, err, "rule 1: the dumps surface does not evaluate all of its keys")
	_, err = Inline(svc, TCP)
	require.NoError(t, err)

	dt := []Rule{{Match: Match{Namespace: ptr("a")}, Mode: Discard}, {Match: Match{DumpType: []string{"td"}}, Mode: Discard}}
	_, err = Inline(dt, TCP)
	require.EqualError(t, err, "rule 2: the tcp surface does not evaluate all of its keys")
	_, err = Inline(dt, Dumps)
	require.NoError(t, err)

	_, err = Inline([]Rule{{Mode: "drop"}}, TCP)
	require.EqualError(t, err, `rule 1: mode is "drop"; use passthrough or discard`)
}

func TestSetIsUnaffectedByChangesToTheSourceRules(t *testing.T) {
	src := []Rule{{Match: Match{Namespace: ptr("a"), DumpType: []string{"td"}}, Mode: Discard}}
	f, err := New(src)
	require.NoError(t, err)
	p := NewPolicy(Passthrough, nil, true, nil)
	p.SetFile(f.For(Dumps))
	src[0].Match.DumpType[0] = "gc"
	assert.Equal(t, Discard, p.Eval(dumpsID("a", "p", "td")))
}

func policy(t *testing.T, s Surface, file string) *Policy {
	t.Helper()
	f, err := Load([]byte(file))
	require.NoError(t, err)
	p := NewPolicy(Passthrough, nil, true, nil)
	p.SetFile(f.For(s))
	return p
}

func tcpID(namespace, service, pod string) Identity {
	return Identity{Namespace: Some(namespace), Service: Some(service), Pod: PodOf(pod)}
}

func dumpsID(namespace, pod, typ string) Identity {
	return Identity{Namespace: Some(namespace), Pod: PodOf(pod), DumpType: Some(typ)}
}

func ptr(s string) *string { return &s }
