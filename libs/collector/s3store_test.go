package collector

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Netcracker/qubership-profiler-backend/libs/collector/hotstore"
	"github.com/Netcracker/qubership-profiler-backend/libs/s3"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testBucket        = "test-bucket"
	bucketLocationXML = `<?xml version="1.0" encoding="UTF-8"?><LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-east-1</LocationConstraint>`
	accessDeniedXML   = `<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`
	notImplXML        = `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NotImplemented</Code><Message>Not Implemented</Message></Error>`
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

func TestS3ObjectStore_PutMetrics(t *testing.T) {
	reg := newMetricRegistry()

	t.Run("PutBytes and PutFile success record one put and one object each", func(t *testing.T) {
		mc := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"etag-c1"`)
			w.WriteHeader(http.StatusOK)
		})
		store := NewS3ObjectStore(mc, "pfx")

		before := readOpCounts(t, reg, s3.OperationPut)
		require.NoError(t, store.PutBytes(context.Background(), "pods/v1/m.json", []byte(`{}`)))
		assert.Equal(t, opCounts{requests: 1, objects: 1}, readOpCounts(t, reg, s3.OperationPut).minus(before))

		f := filepath.Join(t.TempDir(), "sealed.parquet")
		require.NoError(t, os.WriteFile(f, []byte("parquet-bytes"), 0o600))
		before = readOpCounts(t, reg, s3.OperationPut)
		require.NoError(t, store.PutFile(context.Background(), "parquet/v1/a.parquet", f))
		assert.Equal(t, opCounts{requests: 1, objects: 1}, readOpCounts(t, reg, s3.OperationPut).minus(before))
	})

	t.Run("403 records one put error and classifies as permanent", func(t *testing.T) {
		mc := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, accessDeniedXML)
		})
		store := NewS3ObjectStore(mc, "")

		before := readOpCounts(t, reg, s3.OperationPut)
		err := store.PutBytes(context.Background(), "pods/v1/m.json", []byte(`{}`))
		require.Error(t, err)
		assert.True(t, hotstore.IsPermanentUploadError(err))
		assert.Equal(t, opCounts{errors: 1}, readOpCounts(t, reg, s3.OperationPut).minus(before))
	})

	t.Run("501 records one put error and stays retryable", func(t *testing.T) {
		mc := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotImplemented)
			_, _ = io.WriteString(w, notImplXML)
		})
		store := NewS3ObjectStore(mc, "")

		before := readOpCounts(t, reg, s3.OperationPut)
		err := store.PutBytes(context.Background(), "pods/v1/m.json", []byte(`{}`))
		require.Error(t, err)
		assert.False(t, hotstore.IsPermanentUploadError(err))
		assert.Equal(t, opCounts{errors: 1}, readOpCounts(t, reg, s3.OperationPut).minus(before))
	})

	t.Run("cancelled before call and in flight record nothing", func(t *testing.T) {
		cancelled, cancelNow := context.WithCancel(context.Background())
		cancelNow()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		release := make(chan struct{})
		defer close(release)
		mc := newFakeS3Client(t, func(_ http.ResponseWriter, _ *http.Request) {
			cancel()
			<-release
		})
		store := NewS3ObjectStore(mc, "")

		before := readOpCounts(t, reg, s3.OperationPut)
		require.ErrorIs(t, store.PutBytes(cancelled, "pods/v1/m.json", []byte(`{}`)), context.Canceled)
		require.ErrorIs(t, store.PutBytes(ctx, "pods/v1/m.json", []byte(`{}`)), context.Canceled)
		assert.Equal(t, opCounts{}, readOpCounts(t, reg, s3.OperationPut).minus(before))
	})

	t.Run("PutFile missing local file does not count as an S3 error", func(t *testing.T) {
		mc := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
		store := NewS3ObjectStore(mc, "")

		before := readOpCounts(t, reg, s3.OperationPut)
		require.Error(t, store.PutFile(context.Background(), "parquet/v1/a.parquet", filepath.Join(t.TempDir(), "absent")))
		assert.Equal(t, opCounts{}, readOpCounts(t, reg, s3.OperationPut).minus(before))
	})

	t.Run("PutFile unreadable local source after open and stat does not count as an S3 error", func(t *testing.T) {
		var calls atomic.Int32
		mc := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.WriteHeader(http.StatusOK)
		})
		store := NewS3ObjectStore(mc, "")

		// On Unix, os.Open and f.Stat succeed on a directory (with size > 0),
		// so minio-go fails while reading the source to compute Content-MD5.
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "entry"), []byte("x"), 0o600))
		info, statErr := os.Stat(dir)
		require.NoError(t, statErr)
		require.Positive(t, info.Size())

		before := readOpCounts(t, reg, s3.OperationPut)
		err := store.PutFile(context.Background(), "parquet/v1/a.parquet", dir)
		var pathErr *os.PathError
		require.ErrorAs(t, err, &pathErr)
		assert.Zero(t, calls.Load())
		assert.Equal(t, opCounts{}, readOpCounts(t, reg, s3.OperationPut).minus(before))
	})
}
