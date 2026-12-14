// Package helmchart renders the profiler-backend chart and asserts the
// cross-workload invariants a template review cannot see — currently the
// finding-9 guarantee that PROFILER_DURATION_THRESHOLDS reaches the collector
// and the query workloads from ONE values key, so their tier tables can never
// drift (a drift silently drops rows from cold /calls).
package helmchart

import (
	"fmt"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// prepareDependencies makes the chart's subchart archives available, once per
// test binary. `helm template` refuses a chart whose Chart.yaml dependencies are
// missing from charts/, even when the subchart is disabled, and the archives
// are not committed. An archive that is already there is used as is, without
// network access; a missing one is downloaded.
var prepareDependencies = sync.OnceValue(func() error {
	chart, err := chartDir()
	if err != nil {
		return err
	}
	out, err := exec.Command("helm", "dependency", "list", chart).CombinedOutput()
	if err != nil {
		return fmt.Errorf("the subchart archive in %s/charts is unusable, delete it and run the test again: %w\n%s",
			chart, err, out)
	}
	missing, err := missingDependencies(string(out))
	if err != nil {
		return fmt.Errorf("run `helm dependency update %s`: %w", chart, err)
	}
	if !missing {
		return nil
	}
	if out, err := exec.Command("helm", "dependency", "update", chart).CombinedOutput(); err != nil {
		return fmt.Errorf("helm dependency update failed: %w\n%s", err, out)
	}
	return nil
})

// missingDependencies reads the output of `helm dependency list` and reports
// whether an archive has to be downloaded. Any status other than ok and
// missing, such as "wrong version", is an error: the test must not replace an
// archive that someone put there.
func missingDependencies(list string) (bool, error) {
	missing, rows := false, 0
	for _, line := range strings.Split(list, "\n") {
		cols := strings.Split(line, "\t")
		if len(cols) != 4 || strings.TrimSpace(cols[0]) == "NAME" {
			continue
		}
		rows++
		switch status := strings.TrimSpace(cols[3]); status {
		case "ok":
		case "missing":
			missing = true
		default:
			return false, fmt.Errorf("the archive of subchart %s has status %q", strings.TrimSpace(cols[0]), status)
		}
	}
	if rows == 0 {
		return false, fmt.Errorf("no dependency in the output of helm dependency list:\n%s", list)
	}
	return missing, nil
}

func chartDir() (string, error) {
	return filepath.Abs(filepath.Join("..", "..", "..", "deploy", "charts", "profiler-backend"))
}

// renderChart runs `helm template` over deploy/charts/profiler-backend, skipping the
// test when helm is not installed (CI covers it via `make helm-lint` too).
func renderChart(t *testing.T, extraArgs ...string) string {
	t.Helper()
	out, err := renderChartE(t, extraArgs...)
	require.NoError(t, err, "helm template failed: %s", out)
	return out
}

// renderChartE is renderChart for the cases that expect the render to fail: it
// returns helm's combined output and its error instead of failing the test.
func renderChartE(t *testing.T, extraArgs ...string) (string, error) {
	t.Helper()
	return helmTemplate(t, append([]string{
		"--set", "s3.endpoint=http://s3.test:9000",
		"--set", "s3.auth.accessKey=test",
		"--set", "s3.auth.secretKey=test",
	}, extraArgs...)...)
}

// helmTemplate renders the chart with the given arguments and nothing else.
func helmTemplate(t *testing.T, args ...string) (string, error) {
	t.Helper()
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm is not installed; the chart render checks run where it is")
	}
	chart, err := chartDir()
	require.NoError(t, err)
	require.NoError(t, prepareDependencies())
	out, err := exec.Command(helm, append([]string{"template", "render-test", chart}, args...)...).CombinedOutput()
	return string(out), err
}

// TestDurationThresholdsRenderIntoBothWorkloads pins finding 9: the one
// retention.durationThresholds key must render the same
// PROFILER_DURATION_THRESHOLDS env into BOTH the collector StatefulSet and
// the query Deployment, and an unset key must leave the env out of both (the
// binaries then share the built-in tier-table defaults).
func TestDurationThresholdsRenderIntoBothWorkloads(t *testing.T) {
	const thresholds = "50ms,2s,20s"
	envPair := regexp.MustCompile(
		fmt.Sprintf(`(?m)^\s+- name: PROFILER_DURATION_THRESHOLDS\n\s+value: %q$`, thresholds))

	// Commas separate list items in --set, so the value escapes them.
	set := renderChart(t, "--set",
		"retention.durationThresholds="+strings.ReplaceAll(thresholds, ",", `\,`))
	assert.Len(t, envPair.FindAllString(set, -1), 2,
		"the shared key must render into exactly two workloads: collector and query")

	unset := renderChart(t)
	assert.NotContains(t, unset, "PROFILER_DURATION_THRESHOLDS",
		"an empty key keeps the built-in defaults in both binaries")
}

// TestMissingDependencies checks how each status of `helm dependency list` is
// handled.
func TestMissingDependencies(t *testing.T) {
	const header = "NAME     \tVERSION\tREPOSITORY     \tSTATUS\n"
	row := func(status string) string {
		return header + "seaweedfs\t4.48.0 \thttps://repo.test\t" + status + "\n\n"
	}

	missing, err := missingDependencies(row("ok     "))
	require.NoError(t, err)
	assert.False(t, missing)

	missing, err = missingDependencies(row("missing"))
	require.NoError(t, err)
	assert.True(t, missing)

	_, err = missingDependencies(row("wrong version"))
	assert.ErrorContains(t, err, `status "wrong version"`)

	_, err = missingDependencies(header)
	assert.ErrorContains(t, err, "no dependency")
}
