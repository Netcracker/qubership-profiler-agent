package actions

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Netcracker/qubership-profiler-agent/diagtools/constants"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetPodName(t *testing.T) {
	hostname, err := os.Hostname()
	require.NoError(t, err)

	t.Run("the name in NC_DIAGNOSTIC_FOLDER is used", func(t *testing.T) {
		t.Setenv(constants.NcDiagnosticFolder, folderWithPodName(t, "pod_1"))
		t.Setenv(constants.NcProfilerFolder, folderWithPodName(t, "pod_2"))
		assertPodName(t, "pod_1")
	})
	t.Run("the name in the legacy PROFILER_FOLDER is used when NC_DIAGNOSTIC_FOLDER is blank", func(t *testing.T) {
		t.Setenv(constants.NcDiagnosticFolder, "")
		t.Setenv(constants.NcProfilerFolder, folderWithPodName(t, "pod_2\n"))
		assertPodName(t, "pod_2")
	})
	t.Run("the host name is used without pod.name", func(t *testing.T) {
		t.Setenv(constants.NcDiagnosticFolder, t.TempDir())
		assertPodName(t, hostname)
	})
}

func folderWithPodName(t *testing.T, name string) string {
	t.Helper()
	folder := t.TempDir()
	writeFile(t, filepath.Join(folder, "pod.name"), []byte(name))
	return folder
}

func assertPodName(t *testing.T, want string) {
	t.Helper()
	action := Action{}
	require.NoError(t, action.GetPodName(testCtx))
	assert.Equal(t, want, action.PodName)
}
