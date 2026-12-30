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
}
