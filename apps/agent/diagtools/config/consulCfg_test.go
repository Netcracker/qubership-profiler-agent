package config

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/Netcracker/qubership-profiler-agent/diagtools/constants"

	capi "github.com/hashicorp/consul/api/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConsulCfg_InitConfig(t *testing.T) {

	err := os.Setenv(constants.NcCloudNamespace, "ns")
	assert.NoError(t, err)
	err = os.Setenv(constants.NcMicroServiceName, "svc")
	assert.NoError(t, err)

	args := []string{testDir, "invalid", constants.NcDiagMode, constants.NcDiagDumpInterval}
	err = os.Setenv(constants.ConsulEnabled, "true")
	assert.NoError(t, err)
	err = os.Setenv(constants.ConsulAddress, "http://localhost:2082")
	assert.NoError(t, err)

	t.Run("default", func(t *testing.T) {
		consulCfg := &ConsulCfg{}
		err := consulCfg.Prepare(args)
		assert.Nil(t, err)
		assert.Equal(t, testDir, consulCfg.TargetFolder)
		assert.Equal(t, []string{"invalid", "NC_DIAGNOSTIC_MODE", "DIAGNOSTIC_DUMP_INTERVAL"}, consulCfg.Properties)

		err = consulCfg.InitConfig(testCtx)
		assert.Nil(t, err)

		assert.Equal(t, "http://localhost:2082", consulCfg.ConsulUrl)
		assert.Equal(t, "http://identity-provider:8080", consulCfg.IdpUrl)
		assert.Equal(t, "ns", consulCfg.Namespace)
		assert.Equal(t, "svc", consulCfg.ServiceName)
	})
}

func TestConsulCfg_ExportConfigPreservesEarlierSaveError(t *testing.T) {
	props := map[string][]byte{
		"/v1/kv/config/ns/svc/esc.config":              []byte("<config>\n<rule/>\n</config>\n"),
		"/v1/kv/config/ns/svc/" + constants.NcDiagMode: []byte("prod"),
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		val, ok := props[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]capi.KVPair{{Key: r.URL.Path, Value: val}})
	}))
	defer srv.Close()

	folder := t.TempDir()
	// Pre-create esc.config as a directory so the first save fails while the later property succeeds.
	require.NoError(t, os.Mkdir(filepath.Join(folder, "esc.config"), 0755))

	mockExportAuth(t)
	t.Setenv(constants.NcCloudNamespace, "ns")
	t.Setenv(constants.NcMicroServiceName, "svc")
	t.Setenv(constants.ConsulAddress, srv.URL)

	consulCfg := &ConsulCfg{}
	require.NoError(t, consulCfg.Prepare([]string{folder, "esc.config", constants.NcDiagMode}))

	err := consulCfg.ExportConfig(testCtx)
	require.Error(t, err)

	got, readErr := os.ReadFile(filepath.Join(folder, constants.NcDiagMode))
	require.NoError(t, readErr)
	assert.Equal(t, "prod", string(got))

	matches, globErr := filepath.Glob(filepath.Join(folder, "*.tmp"))
	require.NoError(t, globErr)
	assert.Empty(t, matches)
}
