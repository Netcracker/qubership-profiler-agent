package maintain

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Netcracker/qubership-profiler-backend/libs/s3"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testBucket        = "test-bucket"
	bucketLocationXML = `<?xml version="1.0" encoding="UTF-8"?><LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-east-1</LocationConstraint>`
	noSuchKeyXML      = `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>`
	accessDeniedXML   = `<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`
)

type opCounts struct {
	requests float64
	objects  float64
	errors   float64
}

func (c opCounts) minus(before opCounts) opCounts {
	return opCounts{c.requests - before.requests, c.objects - before.objects, c.errors - before.errors}
}

func newMetricRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	s3.RegisterMetrics(reg)
	return reg
}

func readOpCounts(t *testing.T, reg *prometheus.Registry, op string) opCounts {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	var c opCounts
	for _, f := range families {
		for _, m := range f.GetMetric() {
			matched := false
			for _, l := range m.GetLabel() {
				if l.GetName() == s3.OperationLabel && l.GetValue() == op {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
			switch f.GetName() {
			case "cdt_minio_operation_latency_seconds":
				c.requests = float64(m.GetHistogram().GetSampleCount())
			case "cdt_minio_operation_objects_count":
				c.objects = m.GetCounter().GetValue()
			case "cdt_minio_operation_errors_count":
				c.errors = m.GetCounter().GetValue()
			}
		}
	}
	return c
}

func newFakeS3Client(t *testing.T, handler http.HandlerFunc) *s3.MinioClient {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Query().Has("location") {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, bucketLocationXML)
			return
		}
		handler(w, r)
	}))
	t.Cleanup(srv.Close)

	mc, err := s3.NewReadOnlyClient(context.Background(), s3.Params{
		Endpoint:        strings.TrimPrefix(srv.URL, "http://"),
		AccessKeyID:     "access",
		SecretAccessKey: "secret",
		BucketName:      testBucket,
	})
	require.NoError(t, err)
	return mc
}

func cancelledCtx() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func TestS3ObjectStore_OpenMetrics(t *testing.T) {
	reg := newMetricRegistry()
	lastMod := time.Unix(0, 0).UTC().Format(http.TimeFormat)

	t.Run("success Open and ranged ReadAt record two gets and one object", func(t *testing.T) {
		payload := "abcdefghij"
		mc := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Last-Modified", lastMod)
			w.Header().Set("ETag", `"etag-m1"`)
			if r.Method == http.MethodHead {
				w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 1-4/%d", len(payload)))
			w.Header().Set("Content-Length", "4")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = io.WriteString(w, payload[1:5])
		})
		store := NewS3ObjectStore(mc, "")

		before := readOpCounts(t, reg, s3.OperationGet)
		obj, err := store.Open(context.Background(), "parquet/v1/a.parquet")
		require.NoError(t, err)
		assert.Equal(t, int64(len(payload)), obj.Size())
		buf := make([]byte, 4)
		n, err := obj.ReadAt(buf, 1)
		require.NoError(t, err)
		assert.Equal(t, 4, n)
		assert.Equal(t, "bcde", string(buf))
		require.NoError(t, obj.Close())

		assert.Equal(t, opCounts{requests: 2, objects: 1}, readOpCounts(t, reg, s3.OperationGet).minus(before))
	})

	t.Run("ReadAt receiving NoSuchKey after Open records completed get and no error", func(t *testing.T) {
		mc := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				w.Header().Set("Last-Modified", lastMod)
				w.Header().Set("ETag", `"etag-m2"`)
				w.Header().Set("Content-Length", "10")
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, noSuchKeyXML)
		})
		store := NewS3ObjectStore(mc, "")

		before := readOpCounts(t, reg, s3.OperationGet)
		obj, err := store.Open(context.Background(), "parquet/v1/gone.parquet")
		require.NoError(t, err)
		defer func() { _ = obj.Close() }()

		_, err = obj.ReadAt(make([]byte, 4), 0)
		require.Error(t, err)
		assert.True(t, s3.IsNotFound(err))
		assert.Equal(t, opCounts{requests: 2, objects: 1}, readOpCounts(t, reg, s3.OperationGet).minus(before))
	})

	t.Run("NoSuchKey maps to ErrNotFound and records completed get with zero objects", func(t *testing.T) {
		mc := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		})
		store := NewS3ObjectStore(mc, "")

		before := readOpCounts(t, reg, s3.OperationGet)
		_, err := store.Open(context.Background(), "parquet/v1/missing.parquet")
		require.ErrorIs(t, err, ErrNotFound)
		assert.Equal(t, opCounts{requests: 1}, readOpCounts(t, reg, s3.OperationGet).minus(before))
	})

	t.Run("403 records one error", func(t *testing.T) {
		mc := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusForbidden)
		})
		store := NewS3ObjectStore(mc, "")

		before := readOpCounts(t, reg, s3.OperationGet)
		_, err := store.Open(context.Background(), "parquet/v1/denied.parquet")
		require.Error(t, err)
		assert.NotErrorIs(t, err, ErrNotFound)
		assert.Equal(t, opCounts{errors: 1}, readOpCounts(t, reg, s3.OperationGet).minus(before))
	})

	t.Run("cancelled before call and in flight record nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		release := make(chan struct{})
		defer close(release)
		mc := newFakeS3Client(t, func(_ http.ResponseWriter, _ *http.Request) {
			cancel()
			<-release
		})
		store := NewS3ObjectStore(mc, "")

		before := readOpCounts(t, reg, s3.OperationGet)
		_, err := store.Open(cancelledCtx(), "parquet/v1/a.parquet")
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readOpCounts(t, reg, s3.OperationGet).minus(before))

		before = readOpCounts(t, reg, s3.OperationGet)
		_, err = store.Open(ctx, "parquet/v1/a.parquet")
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readOpCounts(t, reg, s3.OperationGet).minus(before))
	})
}

func TestS3ObjectStore_PutDeleteListMetrics(t *testing.T) {
	reg := newMetricRegistry()

	t.Run("Put success, 403, and cancelled", func(t *testing.T) {
		mc := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"put-etag"`)
			w.WriteHeader(http.StatusOK)
		})
		store := NewS3ObjectStore(mc, "")

		before := readOpCounts(t, reg, s3.OperationPut)
		require.NoError(t, store.Put(context.Background(), "parquet/v1/a.parquet", []byte("data")))
		assert.Equal(t, opCounts{requests: 1, objects: 1}, readOpCounts(t, reg, s3.OperationPut).minus(before))

		deniedMC := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, accessDeniedXML)
		})
		before = readOpCounts(t, reg, s3.OperationPut)
		require.Error(t, NewS3ObjectStore(deniedMC, "").Put(context.Background(), "parquet/v1/a.parquet", []byte("data")))
		assert.Equal(t, opCounts{errors: 1}, readOpCounts(t, reg, s3.OperationPut).minus(before))

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		release := make(chan struct{})
		defer close(release)
		cancelMC := newFakeS3Client(t, func(_ http.ResponseWriter, _ *http.Request) {
			cancel()
			<-release
		})
		cancelStore := NewS3ObjectStore(cancelMC, "")
		before = readOpCounts(t, reg, s3.OperationPut)
		require.ErrorIs(t, cancelStore.Put(cancelledCtx(), "parquet/v1/a.parquet", []byte("data")), context.Canceled)
		require.ErrorIs(t, cancelStore.Put(ctx, "parquet/v1/a.parquet", []byte("data")), context.Canceled)
		assert.Equal(t, opCounts{}, readOpCounts(t, reg, s3.OperationPut).minus(before))
	})

	t.Run("Delete success, 403, and cancelled", func(t *testing.T) {
		mc := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		})
		store := NewS3ObjectStore(mc, "")

		before := readOpCounts(t, reg, s3.OperationRemove)
		require.NoError(t, store.Delete(context.Background(), "parquet/v1/a.parquet"))
		assert.Equal(t, opCounts{requests: 1, objects: 1}, readOpCounts(t, reg, s3.OperationRemove).minus(before))

		deniedMC := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, accessDeniedXML)
		})
		before = readOpCounts(t, reg, s3.OperationRemove)
		require.Error(t, NewS3ObjectStore(deniedMC, "").Delete(context.Background(), "parquet/v1/a.parquet"))
		assert.Equal(t, opCounts{errors: 1}, readOpCounts(t, reg, s3.OperationRemove).minus(before))

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		release := make(chan struct{})
		defer close(release)
		cancelMC := newFakeS3Client(t, func(_ http.ResponseWriter, _ *http.Request) {
			cancel()
			<-release
		})
		cancelStore := NewS3ObjectStore(cancelMC, "")
		before = readOpCounts(t, reg, s3.OperationRemove)
		require.ErrorIs(t, cancelStore.Delete(cancelledCtx(), "parquet/v1/a.parquet"), context.Canceled)
		require.ErrorIs(t, cancelStore.Delete(ctx, "parquet/v1/a.parquet"), context.Canceled)
		assert.Equal(t, opCounts{}, readOpCounts(t, reg, s3.OperationRemove).minus(before))
	})

	t.Run("List 403 and deadline expired in flight", func(t *testing.T) {
		deniedMC := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, accessDeniedXML)
		})
		before := readOpCounts(t, reg, s3.OperationList)
		_, err := NewS3ObjectStore(deniedMC, "").List(context.Background(), "parquet/v1/")
		require.Error(t, err)
		assert.Equal(t, opCounts{errors: 1}, readOpCounts(t, reg, s3.OperationList).minus(before))

		release := make(chan struct{})
		defer close(release)
		slowMC := newFakeS3Client(t, func(_ http.ResponseWriter, _ *http.Request) {
			<-release
		})
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		before = readOpCounts(t, reg, s3.OperationList)
		_, err = NewS3ObjectStore(slowMC, "").List(ctx, "parquet/v1/")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, opCounts{}, readOpCounts(t, reg, s3.OperationList).minus(before))
	})
}
