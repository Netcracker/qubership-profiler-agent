package config

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/Netcracker/qubership-profiler-agent/diagtools/constants"
	"github.com/Netcracker/qubership-profiler-agent/diagtools/utils"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestServerCfg_InitConfig(t *testing.T) {

	os.Setenv(constants.NcCloudNamespace, "ns")
	os.Setenv(constants.NcMicroServiceName, "svc")

	args := []string{testDir, "invalid", constants.NcDiagMode, constants.NcDiagDumpInterval}
	os.Setenv(constants.ConfigServerAddress, "http://localhost:2183")

	t.Run("default", func(t *testing.T) {
		serverCfg := &ServerCfg{}
		err := serverCfg.Prepare(args)
		assert.Nil(t, err)
		assert.Equal(t, testDir, serverCfg.TargetFolder)
		assert.Equal(t, []string{"invalid", "NC_DIAGNOSTIC_MODE", "DIAGNOSTIC_DUMP_INTERVAL"}, serverCfg.Properties)

		err = serverCfg.InitConfig(testCtx)
		assert.Nil(t, err)

		assert.Equal(t, "http://localhost:2183", serverCfg.ConfigServerUrl)
		assert.Equal(t, "http://identity-provider:8080", serverCfg.IdpUrl)
		assert.Equal(t, "ns", serverCfg.Namespace)
		assert.Equal(t, "svc", serverCfg.ServiceName)
	})
}

func TestServerCfg_ExportConfigPreservesEarlierSaveError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/svc/default" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(configServerEnv{
			Name:     "svc",
			Profiles: []string{"default"},
			PropertySources: []configServerPropertySourceEntity{{
				Name: "test",
				Source: map[string]interface{}{
					"esc.config":         "<config>\n<rule/>\n</config>\n",
					constants.NcDiagMode: "prod",
				},
			}},
		})
	}))
	defer srv.Close()

	folder := t.TempDir()
	// Pre-create esc.config as a directory so the first save fails while the later property succeeds.
	require.NoError(t, os.Mkdir(filepath.Join(folder, "esc.config"), 0755))

	mockExportAuth(t)
	t.Setenv(constants.NcCloudNamespace, "ns")
	t.Setenv(constants.NcMicroServiceName, "svc")
	t.Setenv(constants.ConfigServerAddress, srv.URL)
	t.Setenv(utils.TLS_CERT_DIR, "")

	serverCfg := &ServerCfg{}
	require.NoError(t, serverCfg.Prepare([]string{folder, "esc.config", constants.NcDiagMode}))

	err := serverCfg.ExportConfig(testCtx)
	require.Error(t, err)

	got, readErr := os.ReadFile(filepath.Join(folder, constants.NcDiagMode))
	require.NoError(t, readErr)
	assert.Equal(t, "prod", string(got))

	matches, globErr := filepath.Glob(filepath.Join(folder, "*.tmp"))
	require.NoError(t, globErr)
	assert.Empty(t, matches)
}
