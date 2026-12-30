package config

import (
	"context"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/Netcracker/qubership-profiler-agent/diagtools/constants"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMoveEscConfigFileToAnotherFilesystem(t *testing.T) {
	t.Run("the file moves", func(t *testing.T) {
		const content = "<config>\n<rule/>\n</config>\n"
		source, folder := escConfigOnAnotherFilesystem(t, content)

		config := Config{TargetFolder: filepath.Dir(source)}
		require.NoError(t, config.MoveEscConfigFile(context.Background(), "esc.config", "custom-config.xml"))

		assertFolder(t, folder, map[string]string{"custom-config.xml": content})
		assert.NoFileExists(t, source)
	})
	t.Run("a write that fails halfway leaves the earlier file", func(t *testing.T) {
		source, folder := escConfigOnAnotherFilesystem(t, strings.Repeat("<rule/>\n", 1000))
		require.NoError(t, os.WriteFile(filepath.Join(folder, "custom-config.xml"), []byte("earlier"), 0644))
		limitFileSize(t, 4096)

		config := Config{TargetFolder: filepath.Dir(source)}
		assert.ErrorIs(t, config.MoveEscConfigFile(context.Background(), "esc.config", "custom-config.xml"), syscall.EFBIG)

		assertFolder(t, folder, map[string]string{"custom-config.xml": "earlier"})
	})
}

func TestSaveFile(t *testing.T) {
	t.Run("a write that fails halfway leaves no truncated file", func(t *testing.T) {
		folder := t.TempDir()
		limitFileSize(t, 4096)

		cfg := Config{TargetFolder: folder}
		err := cfg.saveFile(context.Background(), "esc.config", []byte(strings.Repeat("<rule/>\n", 1000)))
		assert.ErrorIs(t, err, syscall.EFBIG)

		assertFolder(t, folder, map[string]string{})
	})
	t.Run("a write that fails halfway leaves the earlier file", func(t *testing.T) {
		folder := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(folder, "esc.config"), []byte("earlier"), 0644))
		limitFileSize(t, 4096)

		cfg := Config{TargetFolder: folder}
		err := cfg.saveFile(context.Background(), "esc.config", []byte(strings.Repeat("<rule/>\n", 1000)))
		assert.ErrorIs(t, err, syscall.EFBIG)

		assertFolder(t, folder, map[string]string{"esc.config": "earlier"})
	})
}

// escConfigOnAnotherFilesystem writes esc.config with the content, and returns its path and a runtime folder that a
// rename from it cannot reach.
func escConfigOnAnotherFilesystem(t *testing.T, content string) (source string, folder string) {
	t.Helper()
	folder, err := os.MkdirTemp("/dev/shm", "diagtools")
	if err != nil {
		t.Skipf("no second filesystem: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(folder) })
	t.Setenv(constants.NcDiagnosticFolder, folder)
	source = filepath.Join(t.TempDir(), "esc.config")
	require.NoError(t, os.WriteFile(source, []byte(content), 0644))
	return source, folder
}

// limitFileSize makes a write past the limit fail with EFBIG until the test ends, after the bytes that fit are written,
// as on a full disk.
func limitFileSize(t *testing.T, bytes uint64) {
	t.Helper()
	signal.Ignore(syscall.SIGXFSZ)
	var limit syscall.Rlimit
	require.NoError(t, syscall.Getrlimit(syscall.RLIMIT_FSIZE, &limit))
	require.NoError(t, syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: bytes, Max: limit.Max}))
	t.Cleanup(func() {
		assert.NoError(t, syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit))
		signal.Reset(syscall.SIGXFSZ)
	})
}

func assertFolder(t *testing.T, folder string, want map[string]string) {
	t.Helper()
	entries, err := os.ReadDir(folder)
	require.NoError(t, err)
	got := map[string]string{}
	for _, entry := range entries {
		data, err := os.ReadFile(filepath.Join(folder, entry.Name()))
		require.NoError(t, err)
		got[entry.Name()] = string(data)
	}
	assert.Equal(t, want, got, "files in %s", folder)
}
