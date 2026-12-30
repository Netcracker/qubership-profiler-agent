package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type cancellingLister struct {
	cancel context.CancelFunc
}

func (c cancellingLister) List(ctx context.Context) ([]s3Object, error) {
	c.cancel()
	<-ctx.Done()
	return nil, ctx.Err()
}

type cancellingPodLister struct {
	cancel context.CancelFunc
}

func (c cancellingPodLister) list(ctx context.Context) ([]podInfo, error) {
	c.cancel()
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestRunExcludesShutdownCancelledPollsFromGapAccounting(t *testing.T) {
	t.Run("metrics scrape cancelled with maxScrapeGap=0 does not latch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cancel()
			<-r.Context().Done()
		}))
		t.Cleanup(srv.Close)

		st := &state{metrics: newHistory(0, time.Minute), gaps: newGapTracker(0)}
		invs := allInvariants(invariantConfig{maxScrapeGap: 0})
		l := newLatch()

		run(ctx, runConfig{targets: []string{srv.URL}, interval: time.Hour}, st, invs, l)
		assert.Equal(t, 0, l.unexpectedLen(), "shutdown-cancelled scrape must not latch target-unavailable")
	})

	t.Run("metrics scrape cancelled after 3 prior misses with maxScrapeGap=3 does not latch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if calls.Add(1) <= 3 {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			cancel()
			<-r.Context().Done()
		}))
		t.Cleanup(srv.Close)

		st := &state{metrics: newHistory(0, time.Minute), gaps: newGapTracker(0)}
		invs := allInvariants(invariantConfig{maxScrapeGap: 3})
		l := newLatch()

		run(ctx, runConfig{targets: []string{srv.URL}, interval: 5 * time.Millisecond}, st, invs, l)
		assert.Equal(t, 0, l.unexpectedLen(), "4th poll cancelled by shutdown must not push 3 misses over maxScrapeGap=3")
	})

	t.Run("s3 list cancelled by shutdown does not latch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("up 1\n"))
		}))
		t.Cleanup(okSrv.Close)

		st := &state{metrics: newHistory(0, time.Minute), gaps: newGapTracker(0), s3: newS3State(s3Timers{}, time.Minute)}
		invs := allInvariants(invariantConfig{maxScrapeGap: 0})
		l := newLatch()

		run(ctx, runConfig{
			targets:    []string{okSrv.URL},
			interval:   time.Hour,
			s3Interval: 0,
			lister:     cancellingLister{cancel: cancel},
		}, st, invs, l)
		assert.Equal(t, 0, l.unexpectedLen())
	})

	t.Run("query api probe cancelled by shutdown does not latch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("up 1\n"))
		}))
		t.Cleanup(okSrv.Close)
		querySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cancel()
			<-r.Context().Done()
		}))
		t.Cleanup(querySrv.Close)

		st := &state{
			metrics: newHistory(0, time.Minute),
			gaps:    newGapTracker(0),
			api:     newAPIState(apiProbeConfig{baseURL: querySrv.URL, freshnessBudget: time.Minute}),
		}
		invs := allInvariants(invariantConfig{maxScrapeGap: 0})
		l := newLatch()

		run(ctx, runConfig{targets: []string{okSrv.URL}, interval: time.Hour}, st, invs, l)
		assert.Equal(t, 0, l.unexpectedLen())
	})

	t.Run("pod list cancelled by shutdown does not latch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("up 1\n"))
		}))
		t.Cleanup(okSrv.Close)

		st := &state{metrics: newHistory(0, time.Minute), gaps: newGapTracker(0), pods: newPodState(0)}
		invs := allInvariants(invariantConfig{maxScrapeGap: 0})
		l := newLatch()

		run(ctx, runConfig{
			targets:  []string{okSrv.URL},
			interval: time.Hour,
			pods:     cancellingPodLister{cancel: cancel},
		}, st, invs, l)
		assert.Equal(t, 0, l.unexpectedLen())
	})

	t.Run("genuine failure latches and survives a later shutdown-cancelled tick", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if calls.Add(1) == 1 {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			cancel()
			<-r.Context().Done()
		}))
		t.Cleanup(srv.Close)

		st := &state{metrics: newHistory(0, time.Minute), gaps: newGapTracker(0)}
		invs := allInvariants(invariantConfig{maxScrapeGap: 0})
		l := newLatch()

		run(ctx, runConfig{targets: []string{srv.URL}, interval: 5 * time.Millisecond}, st, invs, l)
		require.Equal(t, 1, l.unexpectedLen(), "genuine failure before shutdown must remain latched")
	})

	t.Run("completed metrics threshold crossing evaluates even when s3 poll is cancelled on same tick", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		}))
		t.Cleanup(srv.Close)

		// S3 cancels shutdown on the 4th tick, right after the 4th metrics miss
		// completed and crossed maxScrapeGap=3.
		lister := &cancelOnCallLister{cancelAt: 4, cancel: cancel}
		st := &state{metrics: newHistory(0, time.Minute), gaps: newGapTracker(0), s3: newS3State(s3Timers{}, time.Minute)}
		invs := allInvariants(invariantConfig{maxScrapeGap: 3})
		l := newLatch()

		run(ctx, runConfig{
			targets:    []string{srv.URL},
			interval:   5 * time.Millisecond,
			s3Interval: 0,
			lister:     lister,
		}, st, invs, l)
		require.Equal(t, 1, l.unexpectedLen(), "4th completed metrics miss must still latch target-unavailable")
		for _, rec := range l.recs {
			assert.Equal(t, srv.URL, rec.subject, "only the metrics target should latch, not the cancelled s3 source")
		}
	})

	t.Run("completed first target evaluates even when second target is cancelled on same tick", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}))
		t.Cleanup(srv1.Close)

		var calls2 atomic.Int32
		srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if calls2.Add(1) >= 4 {
				cancel()
				<-r.Context().Done()
				return
			}
			_, _ = w.Write([]byte("up 1\n"))
		}))
		t.Cleanup(srv2.Close)

		st := &state{metrics: newHistory(0, time.Minute), gaps: newGapTracker(0)}
		invs := allInvariants(invariantConfig{maxScrapeGap: 3})
		l := newLatch()

		run(ctx, runConfig{
			targets:  []string{srv1.URL, srv2.URL},
			interval: 5 * time.Millisecond,
		}, st, invs, l)
		require.Equal(t, 1, l.unexpectedLen(), "first target's 4th completed miss must latch even when second target is cancelled")
		for _, rec := range l.recs {
			assert.Equal(t, srv1.URL, rec.subject, "only the first target should latch, not the cancelled second target")
		}
	})
}

type cancelOnCallLister struct {
	calls    atomic.Int32
	cancelAt int32
	cancel   context.CancelFunc
}

func (c *cancelOnCallLister) List(ctx context.Context) ([]s3Object, error) {
	if c.calls.Add(1) >= c.cancelAt {
		c.cancel()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return nil, nil
}

func TestRunTimesOutStalledScrape(t *testing.T) {
	origTimeout := scrapeTimeout
	scrapeTimeout = 50 * time.Millisecond
	t.Cleanup(func() { scrapeTimeout = origTimeout })

	t.Run("stalled endpoint returns DeadlineExceeded while parent ctx stays active", func(t *testing.T) {
		stalledSrv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		}))
		t.Cleanup(stalledSrv.Close)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_, err := scrape(ctx, stalledSrv.URL)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.NoError(t, ctx.Err(), "parent context must remain active when a single scrape times out")
	})

	t.Run("stalled endpoint latches target-available without blocking other targets", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		stalledSrv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		}))
		t.Cleanup(stalledSrv.Close)

		var healthyCalls atomic.Int32
		healthySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if healthyCalls.Add(1) >= 2 {
				cancel()
				<-r.Context().Done()
				return
			}
			_, _ = w.Write([]byte("up 1\n"))
		}))
		t.Cleanup(healthySrv.Close)

		st := &state{metrics: newHistory(0, time.Minute), gaps: newGapTracker(0)}
		invs := allInvariants(invariantConfig{maxScrapeGap: 0})
		l := newLatch()

		run(ctx, runConfig{
			targets:  []string{stalledSrv.URL, healthySrv.URL},
			interval: 5 * time.Millisecond,
		}, st, invs, l)

		require.Equal(t, int32(2), healthyCalls.Load(), "stalled scrape must time out so subsequent targets still run")
		require.Equal(t, 1, l.unexpectedLen(), "stalled scrape must count as a failed poll instead of reporting a false pass")
		for _, rec := range l.recs {
			assert.Equal(t, "target-available", rec.invariant)
			assert.Equal(t, stalledSrv.URL, rec.subject)
		}
	})
}

type stalledPodLister struct{}

func (stalledPodLister) list(ctx context.Context) ([]podInfo, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

type stalledObjectLister struct{}

func (stalledObjectLister) List(ctx context.Context) ([]s3Object, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// truncatedOnTimeoutObjectLister mimics minio-go returning a partial listing
// with a nil error when the list context expires at a page boundary.
type truncatedOnTimeoutObjectLister struct{}

func (truncatedOnTimeoutObjectLister) List(ctx context.Context) ([]s3Object, error) {
	<-ctx.Done()
	return []s3Object{{Key: "parquet/v1/short-clean/2026/12/30/18/c-0-20261230T180000Z-20261230T180500Z-0-0.parquet", Size: 1024}}, nil
}

func TestRunTimesOutStalledPodList(t *testing.T) {
	origTimeout := podListTimeout
	podListTimeout = 50 * time.Millisecond
	t.Cleanup(func() { podListTimeout = origTimeout })

	t.Run("stalled pod list returns DeadlineExceeded while parent ctx stays active", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_, err := listPods(ctx, stalledPodLister{})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.NoError(t, ctx.Err(), "parent context must remain active when a pod list times out")
	})

	t.Run("stalled pod list latches target-available without blocking the poll loop", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		var healthyCalls atomic.Int32
		healthySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if healthyCalls.Add(1) >= 2 {
				cancel()
				<-r.Context().Done()
				return
			}
			_, _ = w.Write([]byte("up 1\n"))
		}))
		t.Cleanup(healthySrv.Close)

		st := &state{metrics: newHistory(0, time.Minute), gaps: newGapTracker(0), pods: newPodState(0)}
		invs := allInvariants(invariantConfig{maxScrapeGap: 0})
		l := newLatch()

		run(ctx, runConfig{
			targets:  []string{healthySrv.URL},
			interval: 5 * time.Millisecond,
			pods:     stalledPodLister{},
		}, st, invs, l)

		assert.ErrorIs(t, ctx.Err(), context.Canceled, "run must end on explicit cancel, not the test safety deadline")
		require.Equal(t, int32(2), healthyCalls.Load(), "stalled pod list must time out so subsequent ticks still run")
		require.Equal(t, 1, l.unexpectedLen(), "stalled pod list must count as a missed poll instead of passing")
		for _, rec := range l.recs {
			assert.Equal(t, "target-available", rec.invariant)
			assert.Equal(t, "kubernetes", rec.subject)
		}
	})
}

func TestRunTimesOutStalledS3List(t *testing.T) {
	origTimeout := s3ListTimeout
	s3ListTimeout = 50 * time.Millisecond
	t.Cleanup(func() { s3ListTimeout = origTimeout })

	t.Run("stalled s3 list returns DeadlineExceeded while parent ctx stays active", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_, err := listS3(ctx, stalledObjectLister{})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.NoError(t, ctx.Err(), "parent context must remain active when an S3 list times out")
	})

	t.Run("stalled s3 list latches target-available without blocking the poll loop", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		var healthyCalls atomic.Int32
		healthySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if healthyCalls.Add(1) >= 2 {
				cancel()
				<-r.Context().Done()
				return
			}
			_, _ = w.Write([]byte("up 1\n"))
		}))
		t.Cleanup(healthySrv.Close)

		st := &state{metrics: newHistory(0, time.Minute), gaps: newGapTracker(0), s3: newS3State(s3Timers{}, time.Minute)}
		invs := allInvariants(invariantConfig{maxScrapeGap: 0})
		l := newLatch()

		run(ctx, runConfig{
			targets:    []string{healthySrv.URL},
			interval:   5 * time.Millisecond,
			s3Interval: 0,
			lister:     stalledObjectLister{},
		}, st, invs, l)

		assert.ErrorIs(t, ctx.Err(), context.Canceled, "run must end on explicit cancel, not the test safety deadline")
		require.Equal(t, int32(2), healthyCalls.Load(), "stalled S3 list must time out so subsequent ticks still run")
		require.Equal(t, 1, l.unexpectedLen(), "stalled S3 list must count as a missed poll instead of passing")
		for _, rec := range l.recs {
			assert.Equal(t, "target-available", rec.invariant)
			assert.Equal(t, "s3", rec.subject)
		}
	})

	t.Run("truncated s3 list with nil error on timeout counts as a missed poll", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		objects, err := listS3(ctx, truncatedOnTimeoutObjectLister{})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Nil(t, objects, "truncated listing must be discarded on timeout")
		assert.NoError(t, ctx.Err(), "parent context must remain active when an S3 list times out")

		var healthyCalls atomic.Int32
		healthySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if healthyCalls.Add(1) >= 2 {
				cancel()
				<-r.Context().Done()
				return
			}
			_, _ = w.Write([]byte("up 1\n"))
		}))
		t.Cleanup(healthySrv.Close)

		st := &state{metrics: newHistory(0, time.Minute), gaps: newGapTracker(0), s3: newS3State(s3Timers{}, time.Minute)}
		invs := allInvariants(invariantConfig{maxScrapeGap: 0})
		l := newLatch()

		run(ctx, runConfig{
			targets:    []string{healthySrv.URL},
			interval:   5 * time.Millisecond,
			s3Interval: 0,
			lister:     truncatedOnTimeoutObjectLister{},
		}, st, invs, l)

		assert.ErrorIs(t, ctx.Err(), context.Canceled, "run must end on explicit cancel, not the test safety deadline")
		require.Equal(t, int32(2), healthyCalls.Load(), "timed-out S3 list must not block subsequent ticks")
		assert.Empty(t, st.s3.samples, "truncated listing must not be recorded as S3 evidence")
		require.Equal(t, 1, l.unexpectedLen(), "truncated listing on timeout must latch target-available")
		for _, rec := range l.recs {
			assert.Equal(t, "target-available", rec.invariant)
			assert.Equal(t, "s3", rec.subject)
		}
	})
}
