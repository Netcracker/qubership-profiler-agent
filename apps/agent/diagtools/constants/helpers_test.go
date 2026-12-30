package constants

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Netcracker/qubership-profiler-agent/diagtools/log"

	"github.com/stretchr/testify/assert"
)

var (
	testCtx = context.Background()
)

func init() {
	log.SetupTestLogger()
}

func TestParseByteSize(t *testing.T) {
	cases := []struct {
		in   string
		want int64
	}{
		{"0", 0},
		{"1024", 1024},
		{"10K", 10 * 1000},
		{"10k", 10 * 1000},
		{"10Ki", 10 * 1024},
		{"10KiB", 10 * 1024},
		{"5M", 5 * 1000 * 1000},
		{"5Mi", 5 * 1024 * 1024},
		{"10G", 10 * 1000 * 1000 * 1000},
		{"10Gi", 10 * 1024 * 1024 * 1024},
		{"1T", 1000 * 1000 * 1000 * 1000},
		{"  2Gi  ", 2 * 1024 * 1024 * 1024},
	}
	for _, c := range cases {
		got, err := parseByteSize(c.in)
		assert.NoError(t, err, c.in)
		assert.Equal(t, c.want, got, c.in)
	}
}

func TestParseByteSize_Invalid(t *testing.T) {
	for _, s := range []string{"", "abc", "10XY", "-5G", "1.5G"} {
		_, err := parseByteSize(s)
		assert.Error(t, err, s)
	}
}

func TestUploadMaxAge(t *testing.T) {
	t.Setenv(DiagnosticUploadMaxAge, "")
	assert.Equal(t, DefaultDiagnosticUploadMaxAge, UploadMaxAge(testCtx))

	t.Setenv(DiagnosticUploadMaxAge, "72h")
	assert.Equal(t, 72*time.Hour, UploadMaxAge(testCtx))

	t.Setenv(DiagnosticUploadMaxAge, "not-a-duration")
	assert.Equal(t, DefaultDiagnosticUploadMaxAge, UploadMaxAge(testCtx))
}

func TestPendingMaxBytes(t *testing.T) {
	t.Setenv(DiagnosticPendingMaxBytes, "")
	assert.Equal(t, DefaultDiagnosticPendingMaxBytes, PendingMaxBytes(testCtx))

	t.Setenv(DiagnosticPendingMaxBytes, "5G")
	assert.Equal(t, int64(5*1000*1000*1000), PendingMaxBytes(testCtx))

	t.Setenv(DiagnosticPendingMaxBytes, "5Gi")
	assert.Equal(t, int64(5*1024*1024*1024), PendingMaxBytes(testCtx))

	t.Setenv(DiagnosticPendingMaxBytes, "garbage")
	assert.Equal(t, DefaultDiagnosticPendingMaxBytes, PendingMaxBytes(testCtx))
}

func TestIsDcdEnabled(t *testing.T) {
	assert.True(t, IsDcdEnabled())

	os.Setenv("DIAGNOSTIC_CENTER_DUMPS_ENABLED", "true")
	assert.True(t, IsDcdEnabled())

	os.Setenv("DIAGNOSTIC_CENTER_DUMPS_ENABLED", "false")
	assert.False(t, IsDcdEnabled())

	os.Setenv(NcDiagCenterDumpEnabled, "true")
	assert.True(t, IsDcdEnabled())
	assert.Equal(t, "DIAGNOSTIC_CENTER_DUMPS_ENABLED", NcDiagCenterDumpEnabled)
}

func TestIsLongListeningEnabled(t *testing.T) {
	assert.False(t, IsLongListeningEnabled())

	os.Setenv("NC_DIAGNOSTIC_JSTACK_LONG_LISTENING_ENABLED", "true")
	assert.True(t, IsLongListeningEnabled())

	os.Setenv("NC_DIAGNOSTIC_JSTACK_LONG_LISTENING_ENABLED", "false")
	assert.False(t, IsLongListeningEnabled())

	os.Setenv(NcDiagJStackLongEnabled, "true")
	assert.True(t, IsLongListeningEnabled())
	assert.Equal(t, "NC_DIAGNOSTIC_JSTACK_LONG_LISTENING_ENABLED", NcDiagJStackLongEnabled)
}

func TestIsThreadDumpEnabled(t *testing.T) {
	assertEnvironmentWinsOverStoredSetting(t, "NC_DIAGNOSTIC_THREADDUMP_ENABLED", IsThreadDumpEnabled)
}

func TestIsTopDumpEnabled(t *testing.T) {
	assertEnvironmentWinsOverStoredSetting(t, "NC_DIAGNOSTIC_TOP_ENABLED", IsTopDumpEnabled)
}

func TestIsGcLogEnabled(t *testing.T) {
	assertEnvironmentWinsOverStoredSetting(t, "NC_DIAGNOSTIC_GC_ENABLED", IsGcLogEnabled)
}

func assertEnvironmentWinsOverStoredSetting(t *testing.T, property string, isEnabled func(context.Context) bool) {
	t.Helper()
	cases := []struct {
		name   string
		env    string
		stored string
		want   bool
	}{
		{"neither is set", "", "", true},
		{"only the environment disables", "false", "", false},
		{"only the stored setting disables", "", "false", false},
		{"the environment disables what the stored setting enables", "false", "true", false},
		{"the environment enables what the stored setting disables", "true", "false", true},
		{"an environment value that is not a boolean is skipped", "maybe", "false", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			folder := t.TempDir()
			t.Setenv(NcDiagnosticFolder, folder)
			t.Setenv(property, c.env)
			if c.stored != "" {
				assert.NoError(t, os.Mkdir(filepath.Join(folder, "properties"), 0o755))
				assert.NoError(t, os.WriteFile(filepath.Join(folder, "properties", property), []byte(c.stored), 0o644))
			}
			assert.Equal(t, c.want, isEnabled(testCtx), "env %q, stored %q", c.env, c.stored)
		})
	}
}

func TestIsZookeeperEnabled(t *testing.T) {
	assert.False(t, IsZookeeperEnabled()) // disabled by default

	os.Setenv("ZOOKEEPER_ENABLED", "true")
	assert.True(t, IsZookeeperEnabled())

	os.Setenv("ZOOKEEPER_ENABLED", "false")
	assert.False(t, IsZookeeperEnabled())

	os.Setenv(ZkEnabled, "true")
	assert.True(t, IsZookeeperEnabled())
	assert.Equal(t, "ZOOKEEPER_ENABLED", ZkEnabled)
}

func TestIsConfigServerEnabled(t *testing.T) {
	assert.False(t, IsConfigServerEnabled()) // disabled by default

	os.Setenv("CONFIG_SERVER", "http://localhost")
	assert.True(t, IsConfigServerEnabled())

	os.Setenv("CONFIG_SERVER", "")
	assert.False(t, IsConfigServerEnabled())

	os.Setenv(ConfigServerAddress, "http://localhost")
	assert.True(t, IsConfigServerEnabled())
	assert.Equal(t, "CONFIG_SERVER", ConfigServerAddress)

	os.Setenv("CONFIG_SERVER", "")
}

func TestConfigServerUrl(t *testing.T) {
	url, err := ConfigServerUrl()
	assert.Equal(t, "", url) // disabled by default
	assert.NotNil(t, err)

	os.Setenv("CONFIG_SERVER", "  http://localhost  ")
	url, err = ConfigServerUrl()
	assert.Equal(t, "http://localhost", url)
	assert.Nil(t, err)

	os.Setenv("CONFIG_SERVER", "  localhost  ")
	url, err = ConfigServerUrl()
	assert.Equal(t, "localhost", url)
	assert.NotNil(t, err)

	os.Setenv("CONFIG_SERVER", "               ")
	url, err = ConfigServerUrl()
	assert.Equal(t, "", url)
	assert.NotNil(t, err)

	os.Setenv(ConfigServerAddress, "http://localhost")
	assert.True(t, IsConfigServerEnabled())
	url, err = ConfigServerUrl()
	assert.Equal(t, "http://localhost", url)
	assert.Nil(t, err)

	assert.Equal(t, "CONFIG_SERVER", ConfigServerAddress)
}

func TestIsConsulEnabled(t *testing.T) {
	assert.False(t, IsConsulEnabled()) // disabled by default

	os.Setenv("CONSUL_ENABLED", "true")
	assert.True(t, IsConsulEnabled())

	os.Setenv("CONSUL_ENABLED", "false")
	assert.False(t, IsConsulEnabled())

	os.Setenv(ConsulEnabled, "true")
	assert.True(t, IsConsulEnabled())
	assert.Equal(t, "CONSUL_ENABLED", ConsulEnabled)
}

func TestConsulUrl(t *testing.T) {
	url, err := ConsulUrl()
	assert.Equal(t, "", url) // disabled by default
	assert.NotNil(t, err)

	os.Setenv("CONSUL_URL", "  localhost2  ")
	url, err = ConsulUrl()
	assert.Equal(t, "localhost2", url)
	assert.Nil(t, err)

	os.Setenv("CONSUL_URL", "               ")
	url, err = ConsulUrl()
	assert.Equal(t, "", url)
	assert.NotNil(t, err)

	os.Setenv(ConsulAddress, "localhost2")
	url, err = ConsulUrl()
	assert.Equal(t, "localhost2", url)
	assert.Nil(t, err)

	assert.Equal(t, "CONSUL_URL", ConsulAddress)
}

func TestIdpUrl(t *testing.T) {
	url, err := IdpUrl()
	assert.Equal(t, "http://identity-provider:8080", url) // default core url
	assert.Nil(t, err)

	os.Setenv("IDP_URL", "  http://localhost2:8090  ")
	url, err = IdpUrl()
	assert.Equal(t, "http://localhost2:8090", url)
	assert.Nil(t, err)

	os.Setenv("IDP_URL", "  https://localhost2  ")
	url, err = IdpUrl()
	assert.Equal(t, "https://localhost2", url)
	assert.Nil(t, err)

	os.Setenv("IDP_URL", "  localhost2  ")
	url, err = IdpUrl()
	assert.Equal(t, "", url)
	assert.NotNil(t, err)

	os.Setenv("IDP_URL", "               ")
	url, err = IdpUrl()
	assert.Equal(t, "http://identity-provider:8080", url)
	assert.Nil(t, err)

	os.Setenv(IdpAddress, "localhost2")
	url, err = IdpUrl()
	assert.Equal(t, "", url)
	assert.NotNil(t, err)
	assert.Equal(t, "IDP_URL", IdpAddress)
}

func TestDiagFolder(t *testing.T) {
	cases := []struct {
		name     string
		folder   string
		profiler string
		want     string
	}{
		{"neither is set", "", "", "/app/ncdiag"},
		{"only the legacy variable is set", "", "/data", "/data"},
		{"the legacy variable is shadowed", "/runtime", "/data", "/runtime"},
		{"a blank value counts as unset", " ", "/data", "/data"},
		{"both are blank", " ", " ", "/app/ncdiag"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("NC_DIAGNOSTIC_FOLDER", c.folder)
			t.Setenv("PROFILER_FOLDER", c.profiler)
			assert.Equal(t, c.want, DiagFolder())
		})
	}
}

func TestScanInterval(t *testing.T) {
	os.Setenv("DIAGNOSTIC_DUMP_INTERVAL", "")
	os.Setenv("DIAGNOSTIC_SCAN_INTERVAL", "")
	assert.Equal(t, 1*time.Minute, ScanInterval(testCtx)) // default interval

	os.Setenv("DIAGNOSTIC_DUMP_INTERVAL", "20")
	os.Setenv("DIAGNOSTIC_SCAN_INTERVAL", "")
	assert.Equal(t, 20*time.Second, ScanInterval(testCtx)) // fallback to dump interval (seconds without suffix)

	os.Setenv("DIAGNOSTIC_SCAN_INTERVAL", "10s")
	assert.Equal(t, 10*time.Second, ScanInterval(testCtx))

	os.Setenv("DIAGNOSTIC_SCAN_INTERVAL", "7m")
	assert.Equal(t, 7*time.Minute, ScanInterval(testCtx))

	os.Setenv("DIAGNOSTIC_SCAN_INTERVAL", "2h")
	assert.Equal(t, 2*time.Hour, ScanInterval(testCtx))

	os.Setenv("DIAGNOSTIC_SCAN_INTERVAL", "bad")
	assert.Equal(t, 3*time.Minute, ScanInterval(testCtx)) // default interval for invalid values

	os.Setenv(NcDiagScanInterval, "2m")
	assert.Equal(t, 2*time.Minute, ScanInterval(testCtx))
	assert.Equal(t, "DIAGNOSTIC_SCAN_INTERVAL", NcDiagScanInterval)
	os.Setenv("DIAGNOSTIC_DUMP_INTERVAL", "")
	os.Setenv("DIAGNOSTIC_SCAN_INTERVAL", "")
}

func TestDumpFolder(t *testing.T) {
	assert.Equal(t, "/tmp/diagnostic", DumpFolder())

	os.Setenv("NC_DIAGNOSTIC_LOGS_FOLDER", "/tmp/diagnostic/test")
	assert.Equal(t, "/tmp/diagnostic/test", DumpFolder())

	os.Setenv("NC_DIAGNOSTIC_LOGS_FOLDER", "")
}

func TestDumpInterval(t *testing.T) {
	os.Setenv("DIAGNOSTIC_DUMP_INTERVAL", "")
	assert.Equal(t, 1*time.Minute, DumpInterval(testCtx)) // default interval

	os.Setenv("DIAGNOSTIC_DUMP_INTERVAL", "20")
	assert.Equal(t, 20*time.Second, DumpInterval(testCtx)) // integer value means seconds

	os.Setenv("DIAGNOSTIC_DUMP_INTERVAL", "10s")
	assert.Equal(t, 10*time.Second, DumpInterval(testCtx))

	os.Setenv("DIAGNOSTIC_DUMP_INTERVAL", "7m")
	assert.Equal(t, 7*time.Minute, DumpInterval(testCtx))

	os.Setenv("DIAGNOSTIC_DUMP_INTERVAL", "2h")
	assert.Equal(t, 2*time.Hour, DumpInterval(testCtx))

	os.Setenv("DIAGNOSTIC_DUMP_INTERVAL", "bad")
	assert.Equal(t, 2*time.Minute, DumpInterval(testCtx)) // default interval for invalid values

	os.Setenv(NcDiagDumpInterval, "6m")
	assert.Equal(t, 6*time.Minute, DumpInterval(testCtx))
	assert.Equal(t, "DIAGNOSTIC_DUMP_INTERVAL", NcDiagDumpInterval)
	os.Setenv("DIAGNOSTIC_DUMP_INTERVAL", "")
}

func TestLogFolder(t *testing.T) {
	os.Setenv("NC_DIAGNOSTIC_LOGS_FOLDER", "")
	assert.Equal(t, "/tmp/diagnostic", LogFolder())

	os.Setenv("NC_DIAGNOSTIC_LOGS_FOLDER", "/tmp/diagnostic/test")
	assert.Equal(t, "/tmp/diagnostic/test", LogFolder())
}

func TestLogInterval(t *testing.T) {
	assert.Equal(t, 2, LogInterval()) // default interval

	os.Setenv("KEEP_LOGS_INTERVAL", "3") // days
	assert.Equal(t, 3, LogInterval())

	os.Setenv("KEEP_LOGS_INTERVAL", "bad")
	assert.Equal(t, 2, LogInterval()) // default interval for invalid values

	os.Setenv(LogRetainInterval, "6")
	assert.Equal(t, 6, LogInterval())
	assert.Equal(t, "KEEP_LOGS_INTERVAL", LogRetainInterval)
}

func TestLogPrintToConsole(t *testing.T) {
	assert.Equal(t, false, LogPrintToConsole()) // default

	os.Setenv("LOG_TO_CONSOLE", "true")
	assert.Equal(t, true, LogPrintToConsole())

	os.Setenv("LOG_TO_CONSOLE", "TRUE")
	assert.Equal(t, true, LogPrintToConsole())

	os.Setenv("LOG_TO_CONSOLE", "false")
	assert.Equal(t, false, LogPrintToConsole())

	os.Setenv("LOG_TO_CONSOLE", "bad")
	assert.Equal(t, false, LogPrintToConsole()) // default for invalid values

	os.Setenv(EnvLogToConsole, "true")
	assert.Equal(t, true, LogPrintToConsole())
	assert.Equal(t, "LOG_TO_CONSOLE", EnvLogToConsole)
}

func TestLogFileSize(t *testing.T) {
	assert.Equal(t, 1, LogFileSize()) // default size in mb

	os.Setenv("LOG_FILE_SIZE", "3") // days
	assert.Equal(t, 3, LogFileSize())

	os.Setenv("LOG_FILE_SIZE", "bad")
	assert.Equal(t, 1, LogFileSize()) // default for invalid values

	os.Setenv(EnvLogFileSize, "6")
	assert.Equal(t, 6, LogFileSize())
	assert.Equal(t, "LOG_FILE_SIZE", EnvLogFileSize)
}

func TestLogFileBackups(t *testing.T) {
	assert.Equal(t, 5, LogFileBackups()) // default size in mb

	os.Setenv("LOG_FILE_BACKUPS", "3") // days
	assert.Equal(t, 3, LogFileBackups())

	os.Setenv("LOG_FILE_BACKUPS", "bad")
	assert.Equal(t, 5, LogFileBackups()) // default for invalid values

	os.Setenv(NumberOfLogFileBackups, "6")
	assert.Equal(t, 6, LogFileBackups())
	assert.Equal(t, "LOG_FILE_BACKUPS", NumberOfLogFileBackups)
}

func TestGetLogLevelFromEnv(t *testing.T) {
	os.Setenv("ESC_LOG_LEVEL", "")
	os.Setenv("LOG_LEVEL", "")
	assert.Equal(t, "info", GetLogLevelFromEnv())

	os.Setenv("ESC_LOG_LEVEL", "OFF")
	os.Setenv("LOG_LEVEL", "")
	assert.Equal(t, "off", GetLogLevelFromEnv())

	os.Setenv("ESC_LOG_LEVEL", "ERROR")
	os.Setenv("LOG_LEVEL", "")
	assert.Equal(t, "error", GetLogLevelFromEnv())

	os.Setenv("ESC_LOG_LEVEL", "WARN")
	os.Setenv("LOG_LEVEL", "")
	assert.Equal(t, "warn", GetLogLevelFromEnv())

	os.Setenv("ESC_LOG_LEVEL", "INFO")
	os.Setenv("LOG_LEVEL", "")
	assert.Equal(t, "info", GetLogLevelFromEnv())

	os.Setenv("ESC_LOG_LEVEL", "DEBUG")
	os.Setenv("LOG_LEVEL", "")
	assert.Equal(t, "debug", GetLogLevelFromEnv())

	os.Setenv("ESC_LOG_LEVEL", "TRACE")
	os.Setenv("LOG_LEVEL", "")
	assert.Equal(t, "trace", GetLogLevelFromEnv())

	os.Setenv("ESC_LOG_LEVEL", "")
	os.Setenv("LOG_LEVEL", "OFF")
	assert.Equal(t, "off", GetLogLevelFromEnv())

	os.Setenv("ESC_LOG_LEVEL", "")
	os.Setenv("LOG_LEVEL", "ERROR")
	assert.Equal(t, "error", GetLogLevelFromEnv())

	os.Setenv("ESC_LOG_LEVEL", "")
	os.Setenv("LOG_LEVEL", "WARN")
	assert.Equal(t, "warn", GetLogLevelFromEnv())

	os.Setenv("ESC_LOG_LEVEL", "")
	os.Setenv("LOG_LEVEL", "INFO")
	assert.Equal(t, "info", GetLogLevelFromEnv())

	os.Setenv("ESC_LOG_LEVEL", "")
	os.Setenv("LOG_LEVEL", "DEBUG")
	assert.Equal(t, "info", GetLogLevelFromEnv())

	os.Setenv("ESC_LOG_LEVEL", "")
	os.Setenv("LOG_LEVEL", "TRACE")
	assert.Equal(t, "info", GetLogLevelFromEnv())
}

func TestUploadTimeout(t *testing.T) {
	os.Setenv("DIAGNOSTIC_UPLOAD_TIMEOUT", "")
	assert.Equal(t, 5*time.Minute, UploadTimeout(testCtx)) // default timeout

	os.Setenv("DIAGNOSTIC_UPLOAD_TIMEOUT", "600")
	assert.Equal(t, 600*time.Second, UploadTimeout(testCtx)) // integer value means seconds

	os.Setenv("DIAGNOSTIC_UPLOAD_TIMEOUT", "10s")
	assert.Equal(t, 10*time.Second, UploadTimeout(testCtx))

	os.Setenv("DIAGNOSTIC_UPLOAD_TIMEOUT", "30m")
	assert.Equal(t, 30*time.Minute, UploadTimeout(testCtx))

	os.Setenv("DIAGNOSTIC_UPLOAD_TIMEOUT", "1h")
	assert.Equal(t, 1*time.Hour, UploadTimeout(testCtx))

	os.Setenv("DIAGNOSTIC_UPLOAD_TIMEOUT", "bad")
	assert.Equal(t, 5*time.Minute, UploadTimeout(testCtx)) // default timeout for invalid values

	os.Setenv(NcDiagUploadTimeout, "15m")
	assert.Equal(t, 15*time.Minute, UploadTimeout(testCtx))
	assert.Equal(t, "DIAGNOSTIC_UPLOAD_TIMEOUT", NcDiagUploadTimeout)
	os.Setenv("DIAGNOSTIC_UPLOAD_TIMEOUT", "")
}
