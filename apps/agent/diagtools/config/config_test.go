package config

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/Netcracker/qubership-profiler-agent/diagtools/constants"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func Test_filterProperties(t *testing.T) {
	t.Run("filter list", func(t *testing.T) {
		a := []string{"asd", "bsd", "cde"}
		res := filterProperties(a, "a", "b", "asd")
		assert.Equal(t, []string{"asd"}, res)

		res = filterProperties(a, "a", "b", "asd", "asd", "asd")
		assert.Equal(t, []string{"asd"}, res)

		res = filterProperties(a, "a", "b", "asd", "cde", "asd")
		assert.Equal(t, []string{"asd", "cde"}, res)

		res = filterProperties(a, "a", "b")
		assert.Equal(t, 0, len(res))
	})
}

func TestMoveEscConfigFile(t *testing.T) {
	t.Run("the file moves to the legacy PROFILER_FOLDER when NC_DIAGNOSTIC_FOLDER is not set", func(t *testing.T) {
		const content = "<config>\n<rule/>\n</config>\n"
		properties, folder := t.TempDir(), t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(properties, "esc.config"), []byte(content), 0644))
		t.Setenv(constants.NcDiagnosticFolder, "")
		t.Setenv(constants.NcProfilerFolder, folder)

		config := Config{TargetFolder: properties}
		require.NoError(t, config.MoveEscConfigFile(context.Background(), "esc.config", "custom-config.xml"))

		got, err := os.ReadFile(filepath.Join(folder, "custom-config.xml"))
		require.NoError(t, err)
		assert.Equal(t, content, string(got))
	})
}

func mockExportAuth(t *testing.T) {
	t.Helper()
	prev := make(map[string]string, len(testMockMap))
	for k, v := range testMockMap {
		prev[k] = v
	}
	t.Cleanup(func() {
		testMockMap = prev
	})
	testMockMap = map[string]string{
		constants.UserSecret: "user",
		constants.PswdSecret: "pass",
		"m2mToken":           "token",
		"aclToken":           "acl",
	}
}
