package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWaitVisibleReturnsOnceTheCallsShow(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "ns/svc/svc-1", r.URL.Query().Get("pod"))
		_, _ = w.Write([]byte(`{"calls":[{},{}]}`))
	}))
	t.Cleanup(srv.Close)

	require.NoError(t, waitVisible(context.Background(), srv.URL, "ns", "svc", "svc-1", 2))
}

// A stalled response must not hold the wait past the caller's deadline:
// the request carries the wait's context.
func TestWaitVisibleCancelsAStalledResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := waitVisible(ctx, srv.URL, "ns", "svc", "svc-1", 1)
	require.Error(t, err)
	assert.Less(t, time.Since(start), 5*time.Second)
}
