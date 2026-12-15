package profiles

import (
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// scriptKnobs reads the WORKLOAD_KNOBS array of a k6 script, the list
// knob() enforces at init.
func scriptKnobs(t *testing.T, path string) []string {
	t.Helper()
	src, err := os.ReadFile(path)
	require.NoError(t, err)
	block := regexp.MustCompile(`(?s)const WORKLOAD_KNOBS = \[(.*?)\];`).FindSubmatch(src)
	require.NotNil(t, block, "%s must declare WORKLOAD_KNOBS", path)
	var knobs []string
	for _, m := range regexp.MustCompile(`'([A-Z0-9_]+)'`).FindAllSubmatch(block[1], -1) {
		knobs = append(knobs, string(m[1]))
	}
	sort.Strings(knobs)
	return knobs
}

// Every profile must set exactly the knobs of its scenario: a missing knob
// crash-loops the generator, an extra one fails the runner's fingerprint
// check.
func TestProfilesMatchTheirScenario(t *testing.T) {
	write := scriptKnobs(t, "../scripts/scenario.js")
	query := scriptKnobs(t, "../scripts/query-scenario.js")
	require.NotEmpty(t, Names())
	for _, name := range Names() {
		t.Run(name, func(t *testing.T) {
			knobs, err := Load(name)
			require.NoError(t, err)
			keys := make([]string, 0, len(knobs))
			for k, v := range knobs {
				keys = append(keys, k)
				assert.NotEmpty(t, v, "knob %s", k)
			}
			sort.Strings(keys)
			want := write
			if strings.HasPrefix(name, "query-") {
				want = query
			}
			assert.Equal(t, want, keys)
		})
	}
}

func TestLoadRejectsUnknownAndUnsafeNames(t *testing.T) {
	_, err := Load("no-such-profile")
	require.ErrorContains(t, err, "unknown workload profile")
	require.ErrorContains(t, err, "baseline")
	_, err = Load("../profiles")
	require.ErrorContains(t, err, "lowercase letters")
}

func TestLoadReportsAMalformedProfile(t *testing.T) {
	fsys := fstest.MapFS{"broken.env": {Data: []byte("CALLS_PER_SEC=3\nlower=1\n")}}
	_, err := load(fsys, "broken")
	require.ErrorContains(t, err, `workload profile "broken": line 2`)
}

func TestParse(t *testing.T) {
	knobs, err := Parse([]byte("# comment\r\n\nA=1\r\nB=x=y\nC=\n"))
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"A": "1", "B": "x=y", "C": ""}, knobs)

	_, err = Parse([]byte("A=1\nA=2\n"))
	require.ErrorContains(t, err, "A is set twice")
	_, err = Parse([]byte("lower=1\n"))
	require.ErrorContains(t, err, "upper-case KEY")
	_, err = Parse([]byte("NOEQUALS\n"))
	require.ErrorContains(t, err, "line 1")
}
