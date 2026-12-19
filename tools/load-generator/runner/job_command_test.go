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
