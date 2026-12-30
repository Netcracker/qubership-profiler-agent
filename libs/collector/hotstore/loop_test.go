package hotstore

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noopObjectStore accepts every PUT.
type noopObjectStore struct{}

func (noopObjectStore) PutFile(context.Context, string, string) error  { return nil }
func (noopObjectStore) PutBytes(context.Context, string, []byte) error { return nil }

// runLoopUntil runs loop with a 1 ms interval until the counter called name
// reaches want, then stops the loop and waits for it to return.
func runLoopUntil(t *testing.T, loop func(context.Context, time.Duration) error, name string, counter func() int64, want int64) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		_ = loop(ctx, time.Millisecond)
	}()
	defer func() {
		cancel()
		<-exited
	}()
	deadline := time.Now().Add(10 * time.Second)
	for counter() < want {
		if time.Now().After(deadline) {
			t.Fatalf("%s = %d after 10s, want at least %d", name, counter(), want)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestLoopsCountPasses pins that each maintenance loop counts every pass it
// starts, so loop_errors_total has a denominator; on a healthy store the
// passes move and the errors stay at zero.
func TestLoopsCountPasses(t *testing.T) {
	store, err := Open(Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	t.Run("seal", func(t *testing.T) {
		runLoopUntil(t, store.RunSealLoop, "SealPasses", store.SealPasses, 2)
		assert.Zero(t, store.SealLoopErrors(), "SealLoopErrors")
	})
	t.Run("janitor", func(t *testing.T) {
		runLoopUntil(t, store.RunJanitorLoop, "JanitorPasses", store.JanitorPasses, 2)
		assert.Zero(t, store.JanitorLoopErrors(), "JanitorLoopErrors")
	})
	t.Run("upload", func(t *testing.T) {
		u := NewUploader(store, noopObjectStore{})
		runLoopUntil(t, u.Run, "Passes", u.Passes, 2)
		assert.Zero(t, u.LoopErrors(), "LoopErrors")
	})
}

// TestLoopsCountEachFailedPassOnce runs the loops on a closed store, where
// every pass fails. Stopping the loop may interrupt one pass before it counts
// as an error, so the passes exceed the errors by at most one.
func TestLoopsCountEachFailedPassOnce(t *testing.T) {
	store, err := Open(Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	require.NoError(t, store.Close())

	assertPassesMatchErrors := func(t *testing.T, passes, errors int64) {
		t.Helper()
		assert.GreaterOrEqual(t, passes, errors, "passes against loop errors")
		assert.LessOrEqual(t, passes-errors, int64(1), "%d passes minus %d loop errors", passes, errors)
	}
	t.Run("seal", func(t *testing.T) {
		runLoopUntil(t, store.RunSealLoop, "SealLoopErrors", store.SealLoopErrors, 2)
		assertPassesMatchErrors(t, store.SealPasses(), store.SealLoopErrors())
	})
	t.Run("janitor", func(t *testing.T) {
		runLoopUntil(t, store.RunJanitorLoop, "JanitorLoopErrors", store.JanitorLoopErrors, 2)
		assertPassesMatchErrors(t, store.JanitorPasses(), store.JanitorLoopErrors())
	})
	t.Run("upload", func(t *testing.T) {
		u := NewUploader(store, noopObjectStore{})
		runLoopUntil(t, u.Run, "LoopErrors", u.LoopErrors, 2)
		assertPassesMatchErrors(t, u.Passes(), u.LoopErrors())
	})
}

// TestLoopsCountPassAtStart holds store.mu, which the seal and the janitor pass
// take before they end, so the counter can move only when a pass starts.
// TestPutCountersAreLiveDuringPass covers the upload loop.
func TestLoopsCountPassAtStart(t *testing.T) {
	store, err := Open(Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	for _, tc := range []struct {
		name   string
		loop   func(context.Context, time.Duration) error
		passes func() int64
	}{
		{"seal", store.RunSealLoop, store.SealPasses},
		{"janitor", store.RunJanitorLoop, store.JanitorPasses},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			exited := make(chan struct{})
			store.mu.Lock()
			go func() {
				defer close(exited)
				_ = tc.loop(ctx, time.Millisecond)
			}()
			defer func() {
				cancel()
				store.mu.Unlock()
				<-exited
			}()
			require.Eventually(t, func() bool { return tc.passes() == 1 }, 10*time.Second, time.Millisecond,
				"no pass counted while the first pass is still running")
		})
	}
}
