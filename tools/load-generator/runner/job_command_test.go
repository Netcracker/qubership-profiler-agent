package main

import (
	"flag"
	"io"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The runner Job's command must parse: a flag the runner does not define
// fails every Job at startup with exit 2.
func TestJobCommandParses(t *testing.T) {
	raw, err := os.ReadFile("../charts/load-run/templates/job.yaml")
	require.NoError(t, err)
	m := regexp.MustCompile(`(?m)^\s*command: \[(.*)\]\s*$`).FindSubmatch(raw)
	require.NotNil(t, m, "job.yaml has a one-line command")
	// Template expressions become a placeholder value; the parser sees the
	// flags as the Job passes them.
	line := regexp.MustCompile(`\{\{[^}]*\}\}`).ReplaceAllString(string(m[1]), "x")
	var args []string
	for _, a := range strings.Split(line, ",") {
		args = append(args, strings.TrimSpace(a))
	}
	require.Equal(t, "runner", args[0])

	fs := flag.NewFlagSet("runner", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	f, err := parseRunFlags(fs, args[1:])
	require.NoError(t, err)
	assert.Empty(t, fs.Args(), "no stray arguments")
	assert.Equal(t, "/etc/load-run/spec/spec.yaml", f.specPath)
	assert.Equal(t, "x", f.testid)
	assert.Equal(t, "/etc/load-run/spec/values-snapshot.yaml", f.helmValues)
}

// Every RUNNER_*_URL variable the Job sets must be read into the matching
// specOverrides field: a typo between job.yaml and main.go would silently fall
// back to the spec's localhost port-forwards.
func TestJobRunnerURLEnvMatchesLoader(t *testing.T) {
	raw, err := os.ReadFile("../charts/load-run/templates/job.yaml")
	require.NoError(t, err)
	matches := regexp.MustCompile(`(?m)^\s*-\s*name:\s*(RUNNER_[A-Z0-9_]+_URL)\s*$`).FindAllSubmatch(raw, -1)
	require.Len(t, matches, 4, "job.yaml sets all four RUNNER_*_URL variables")

	env := map[string]string{}
	for _, m := range matches {
		name := string(m[1])
		env[name] = "http://" + strings.ToLower(name)
	}
	got := envSpecOverrides(runFlags{}, func(k string) string { return env[k] })
	assert.Equal(t, "http://runner_k6_url", got.K6)
	assert.Equal(t, "http://runner_vm_url", got.VM)
	assert.Equal(t, "http://runner_collector_url", got.Collector)
	assert.Equal(t, "http://runner_toxiproxy_url", got.Toxiproxy)
}
