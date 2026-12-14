package rules

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
)

// debounce is how long after the first event of a burst the watcher re-reads
// the file. Later events of the burst join that re-read and do not postpone it.
const debounce = 200 * time.Millisecond

// WatchOptions configures a Watcher. Both callbacks are required.
type WatchOptions struct {
	// Path is the rules file. The watcher watches its directory.
	Path    string
	Surface Surface
	// OnLoad receives the rules for Surface from each load whose content
	// differs from the last successful load.
	OnLoad func(*Set)
	// OnError receives each failed read or parse, and each watch error. The
	// rules from the last successful load stay in effect.
	OnError func(error)
}

// Watcher reloads a rules file when its directory changes. Kubernetes
// updates a ConfigMap mount by swapping a "..data" symlink in the directory,
// which a watch on the file itself would miss.
//
// The callbacks of the first load run inside Watch. Later callbacks run one
// at a time on the watcher goroutine and must not call Close.
type Watcher struct {
	opts   WatchOptions
	fsw    *fsnotify.Watcher
	errs   <-chan error
	done   chan struct{}
	stop   sync.Once
	wg     sync.WaitGroup
	last   []byte
	loaded bool
}

// Watch loads the file once and starts watching its directory. A failed
// first load goes to OnError and does not fail Watch, so a fixed file takes
// effect without a restart. Watch fails for a nil callback and when the
// directory cannot be watched.
func Watch(opts WatchOptions) (*Watcher, error) {
	return watch(opts, nil)
}

// watch takes the channel of watch errors from the caller when errs is not
// nil, so that a test can inject an error.
func watch(opts WatchOptions, errs <-chan error) (*Watcher, error) {
	if opts.OnLoad == nil || opts.OnError == nil {
		return nil, errors.New("rules watcher: OnLoad and OnError are required")
	}
	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("create rules file watcher: %w", err)
	}
	dir := filepath.Dir(opts.Path)
	if err := fsw.Add(dir); err != nil {
		_ = fsw.Close()
		return nil, fmt.Errorf("watch rules directory %s: %w", dir, err)
	}
	if errs == nil {
		errs = fsw.Errors
	}
	w := &Watcher{opts: opts, fsw: fsw, errs: errs, done: make(chan struct{})}
	w.reload()
	w.wg.Add(1)
	go w.loop()
	return w, nil
}

func (w *Watcher) loop() {
	defer w.wg.Done()
	var fire <-chan time.Time
	schedule := func() {
		if fire == nil {
			fire = time.After(debounce)
		}
	}
	for {
		select {
		case <-w.done:
			return
		case _, ok := <-w.fsw.Events:
			if !ok {
				return
			}
			schedule()
		case err, ok := <-w.errs:
			if !ok {
				return
			}
			// An error such as fsnotify.ErrEventOverflow means events were
			// lost, so the file is re-read.
			w.fail(fmt.Errorf("watch rules file %s: %w", w.opts.Path, err))
			schedule()
		case <-fire:
			fire = nil
			w.reload()
		}
	}
}

func (w *Watcher) reload() {
	data, err := os.ReadFile(w.opts.Path)
	if err != nil {
		w.fail(fmt.Errorf("read rules file: %w", err))
		return
	}
	if w.loaded && bytes.Equal(data, w.last) {
		return
	}
	f, err := Load(data)
	if err != nil {
		w.fail(fmt.Errorf("rules file %s: %w", w.opts.Path, err))
		return
	}
	w.last, w.loaded = data, true
	w.opts.OnLoad(f.For(w.opts.Surface))
}

// fail forgets the last good content, so restoring it counts as a change.
func (w *Watcher) fail(err error) {
	w.loaded = false
	w.opts.OnError(err)
}

// Close stops the watch and waits for the watcher goroutine. It is safe to
// call more than once.
func (w *Watcher) Close() error {
	var err error
	w.stop.Do(func() {
		close(w.done)
		err = w.fsw.Close()
		w.wg.Wait()
	})
	return err
}
