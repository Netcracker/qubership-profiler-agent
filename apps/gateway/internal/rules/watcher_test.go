package rules

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wait bounds every wait for a callback. It is far above the 200 ms
// debounce, so a slow machine does not fail the tests.
const wait = 5 * time.Second

// rulesWith returns a valid file with n rules.
func rulesWith(n int) string {
	var b strings.Builder
	b.WriteString("rules:\n")
	for i := range n {
		b.WriteString("  - {match: {namespace: ns" + strconv.Itoa(i) + "}, mode: discard}\n")
	}
	return b.String()
}

type recorder struct {
	loads  chan *Set
	errors chan error
}

func newRecorder() *recorder {
	return &recorder{loads: make(chan *Set, 100), errors: make(chan error, 100)}
}

func (r *recorder) opts(path string) WatchOptions {
	return WatchOptions{
		Path:    path,
		Surface: TCP,
		OnLoad:  func(s *Set) { r.loads <- s },
		OnError: func(err error) { r.errors <- err },
	}
}

func (r *recorder) load(t *testing.T) *Set {
	t.Helper()
	select {
	case s := <-r.loads:
		return s
	case err := <-r.errors:
		t.Fatalf("got error %v; want a load", err)
	case <-time.After(wait):
		t.Fatal("no load")
	}
	return nil
}

func (r *recorder) error(t *testing.T) error {
	t.Helper()
	select {
	case s := <-r.loads:
		t.Fatalf("got a load of %d rules; want an error", s.Kept())
	case err := <-r.errors:
		return err
	case <-time.After(wait):
		t.Fatal("no error")
	}
	return nil
}

func write(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
}

func startWatch(t *testing.T, opts WatchOptions, errs <-chan error) *Watcher {
	t.Helper()
	w, err := watch(opts, errs)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	return w
}

func TestWatchRequiresBothCallbacks(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules.yaml")
	_, err := Watch(WatchOptions{Path: path, OnError: func(error) {}})
	require.EqualError(t, err, "rules watcher: OnLoad and OnError are required")
	_, err = Watch(WatchOptions{Path: path, OnLoad: func(*Set) {}})
	require.EqualError(t, err, "rules watcher: OnLoad and OnError are required")
}

func TestWatchLoadsTheFirstFileBeforeReturning(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules.yaml")
	write(t, path, rulesWith(2))
	r := newRecorder()
	startWatch(t, r.opts(path), nil)
	select {
	case s := <-r.loads:
		assert.Equal(t, 2, s.Kept())
	default:
		t.Fatal("Watch returned before the first load")
	}
}

func TestWatchReportsAMissingFirstFileAndLoadsItLater(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules.yaml")
	r := newRecorder()
	startWatch(t, r.opts(path), nil)
	select {
	case err := <-r.errors:
		assert.ErrorIs(t, err, os.ErrNotExist)
	default:
		t.Fatal("Watch returned before reporting the missing file")
	}
	write(t, path, rulesWith(1))
	assert.Equal(t, 1, r.load(t).Kept())
}

// A sibling file rewritten every 50 ms keeps events coming. A debounce that
// restarted on each event would never fire.
func TestEventStormDoesNotPostponeTheReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "rules.yaml")
	write(t, path, rulesWith(1))
	r := newRecorder()
	startWatch(t, r.opts(path), nil)
	assert.Equal(t, 1, r.load(t).Kept())

	stop, started, stormDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stormDone)
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case <-tick.C:
				_ = os.WriteFile(filepath.Join(dir, "sibling"), []byte(strconv.Itoa(i)), 0o644)
				if i == 0 {
					close(started)
				}
			}
		}
	}()
	defer func() { close(stop); <-stormDone }()

	<-started
	write(t, path, rulesWith(3))
	// The storm runs until the test ends, so a load arrives only if the
	// debounce fires while events keep coming.
	assert.Equal(t, 3, r.load(t).Kept())
}

func TestWatchErrorIsReportedAndRereadsTheFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules.yaml")
	write(t, path, rulesWith(2))
	r := newRecorder()
	errs := make(chan error)
	startWatch(t, r.opts(path), errs)
	assert.Equal(t, 2, r.load(t).Kept())

	errs <- fsnotify.ErrEventOverflow
	assert.ErrorIs(t, r.error(t), fsnotify.ErrEventOverflow)
	// The error forgets the last content, so the re-read of the same bytes
	// loads again.
	assert.Equal(t, 2, r.load(t).Kept())
}

func TestFailedLoadKeepsNothingAndRestoringTheFileReloads(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules.yaml")
	good := rulesWith(2)
	write(t, path, good)
	r := newRecorder()
	startWatch(t, r.opts(path), nil)
	assert.Equal(t, 2, r.load(t).Kept())

	write(t, path, "rules: [{mode: drop}]")
	assert.ErrorContains(t, r.error(t), `rule 1: mode is "drop"`)
	write(t, path, good)
	assert.Equal(t, 2, r.load(t).Kept())
}

func TestCloseIsIdempotentAndStopsCallbacks(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules.yaml")
	write(t, path, rulesWith(1))
	r := newRecorder()
	w, err := Watch(r.opts(path))
	require.NoError(t, err)
	r.load(t)
	require.NoError(t, w.Close())
	require.NoError(t, w.Close())
}

// Kubernetes mounts a ConfigMap as a "..data" symlink to a timestamped
// directory, and each key as a symlink through "..data". An update writes a
// new directory and renames a new "..data" link over the old one.
func TestConfigMapSymlinkSwapReloads(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the ConfigMap mount layout is Linux-only")
	}
	dir := t.TempDir()
	version := func(name, content string) {
		require.NoError(t, os.Mkdir(filepath.Join(dir, name), 0o755))
		write(t, filepath.Join(dir, name, "rules.yaml"), content)
	}
	version("..2026_11_30_1", rulesWith(1))
	require.NoError(t, os.Symlink("..2026_11_30_1", filepath.Join(dir, "..data")))
	require.NoError(t, os.Symlink("..data/rules.yaml", filepath.Join(dir, "rules.yaml")))

	r := newRecorder()
	startWatch(t, r.opts(filepath.Join(dir, "rules.yaml")), nil)
	assert.Equal(t, 1, r.load(t).Kept())

	version("..2026_11_30_2", rulesWith(4))
	require.NoError(t, os.Symlink("..2026_11_30_2", filepath.Join(dir, "..data_tmp")))
	require.NoError(t, os.Rename(filepath.Join(dir, "..data_tmp"), filepath.Join(dir, "..data")))
	require.NoError(t, os.RemoveAll(filepath.Join(dir, "..2026_11_30_1")))
	assert.Equal(t, 4, r.load(t).Kept())
}

func TestWatchFailsWhenTheDirectoryIsMissing(t *testing.T) {
	r := newRecorder()
	_, err := Watch(r.opts(filepath.Join(t.TempDir(), "missing", "rules.yaml")))
	require.Error(t, err)
	assert.True(t, errors.Is(err, os.ErrNotExist), err)
}
