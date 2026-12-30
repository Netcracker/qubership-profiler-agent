package query

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Netcracker/qubership-profiler-backend/libs/query/cold"
	"github.com/Netcracker/qubership-profiler-backend/libs/s3"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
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

func newFakeS3Client(t *testing.T, handler http.HandlerFunc) (*s3.MinioClient, *httptest.Server) {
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
	return mc, srv
}

func cancelledCtx() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

type cancelOnCloseTransport struct {
	base    http.RoundTripper
	onClose func(*http.Request)
}

func (tr *cancelOnCloseTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := tr.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	resp.Body = &hookReadCloser{ReadCloser: resp.Body, onClose: func() { tr.onClose(req) }}
	return resp, nil
}

type hookReadCloser struct {
	io.ReadCloser
	onClose func()
	done    atomic.Bool
}

func (h *hookReadCloser) Close() error {
	err := h.ReadCloser.Close()
	if h.done.CompareAndSwap(false, true) {
		h.onClose()
	}
	return err
}

func TestS3ObjectReader_OpenAndReadAtMetrics(t *testing.T) {
	reg := newMetricRegistry()
	lastMod := time.Unix(0, 0).UTC().Format(http.TimeFormat)

	t.Run("success Open and ranged ReadAt record two gets and one object", func(t *testing.T) {
		payload := "0123456789"
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Last-Modified", lastMod)
			w.Header().Set("ETag", `"etag-1"`)
			if r.Method == http.MethodHead {
				w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 2-5/%d", len(payload)))
			w.Header().Set("Content-Length", "4")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = io.WriteString(w, payload[2:6])
		})
		reader := NewS3ObjectReader(mc, "pfx")

		before := readOpCounts(t, reg, s3.OperationGet)
		obj, err := reader.Open(context.Background(), "parquet/v1/a.parquet")
		require.NoError(t, err)
		assert.Equal(t, int64(len(payload)), obj.Size())

		buf := make([]byte, 4)
		n, err := obj.ReadAt(buf, 2)
		require.NoError(t, err)
		assert.Equal(t, 4, n)
		assert.Equal(t, "2345", string(buf))
		require.NoError(t, obj.Close())

		assert.Equal(t, opCounts{requests: 2, objects: 1}, readOpCounts(t, reg, s3.OperationGet).minus(before))
	})

	t.Run("ReadAt receiving NoSuchKey after Open counts completed get and no error", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				w.Header().Set("Last-Modified", lastMod)
				w.Header().Set("ETag", `"etag-2"`)
				w.Header().Set("Content-Length", "10")
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, noSuchKeyXML)
		})
		reader := NewS3ObjectReader(mc, "")

		before := readOpCounts(t, reg, s3.OperationGet)
		obj, err := reader.Open(context.Background(), "parquet/v1/compacted.parquet")
		require.NoError(t, err)
		defer func() { _ = obj.Close() }()

		_, err = obj.ReadAt(make([]byte, 4), 0)
		require.Error(t, err)
		assert.True(t, s3.IsNotFound(err))
		// Subsequent ReadAt replays the stored error locally and records nothing.
		_, err = obj.ReadAt(make([]byte, 4), 4)
		require.Error(t, err)

		assert.Equal(t, opCounts{requests: 2, objects: 1}, readOpCounts(t, reg, s3.OperationGet).minus(before))
	})

	t.Run("Open on NoSuchKey maps to cold.ErrNotFound and records completed get with zero objects", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		})
		reader := NewS3ObjectReader(mc, "")

		before := readOpCounts(t, reg, s3.OperationGet)
		_, err := reader.Open(context.Background(), "parquet/v1/missing.parquet")
		require.ErrorIs(t, err, cold.ErrNotFound)
		assert.Equal(t, opCounts{requests: 1}, readOpCounts(t, reg, s3.OperationGet).minus(before))
	})

	t.Run("Open on 403 records one error", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusForbidden)
		})
		reader := NewS3ObjectReader(mc, "")

		before := readOpCounts(t, reg, s3.OperationGet)
		_, err := reader.Open(context.Background(), "parquet/v1/denied.parquet")
		require.Error(t, err)
		assert.NotErrorIs(t, err, cold.ErrNotFound)
		assert.Equal(t, opCounts{errors: 1}, readOpCounts(t, reg, s3.OperationGet).minus(before))
	})

	t.Run("Open cancelled before call and in flight records nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		release := make(chan struct{})
		defer close(release)
		mc, _ := newFakeS3Client(t, func(_ http.ResponseWriter, _ *http.Request) {
			cancel()
			<-release
		})
		reader := NewS3ObjectReader(mc, "")

		before := readOpCounts(t, reg, s3.OperationGet)
		_, err := reader.Open(cancelledCtx(), "parquet/v1/a.parquet")
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readOpCounts(t, reg, s3.OperationGet).minus(before))

		before = readOpCounts(t, reg, s3.OperationGet)
		_, err = reader.Open(ctx, "parquet/v1/a.parquet")
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readOpCounts(t, reg, s3.OperationGet).minus(before))
	})
}

func TestS3ObjectReader_GetMetrics(t *testing.T) {
	reg := newMetricRegistry()
	lastMod := time.Unix(0, 0).UTC().Format(http.TimeFormat)

	t.Run("success records one get and one object", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Last-Modified", lastMod)
			w.Header().Set("ETag", `"manifest-etag"`)
			w.Header().Set("Content-Length", "9")
			_, _ = io.WriteString(w, `{"ok":1}`+"\n")
		})
		reader := NewS3ObjectReader(mc, "")

		before := readOpCounts(t, reg, s3.OperationGet)
		body, err := reader.Get(context.Background(), "pods/v1/m.json")
		require.NoError(t, err)
		assert.Equal(t, "{\"ok\":1}\n", string(body))
		assert.Equal(t, opCounts{requests: 1, objects: 1}, readOpCounts(t, reg, s3.OperationGet).minus(before))
	})

	t.Run("NoSuchKey maps to cold.ErrNotFound and records completed get with zero objects", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, noSuchKeyXML)
		})
		reader := NewS3ObjectReader(mc, "")

		before := readOpCounts(t, reg, s3.OperationGet)
		_, err := reader.Get(context.Background(), "pods/v1/missing.json")
		require.ErrorIs(t, err, cold.ErrNotFound)
		assert.Equal(t, opCounts{requests: 1}, readOpCounts(t, reg, s3.OperationGet).minus(before))
	})

	t.Run("403 records one error", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, accessDeniedXML)
		})
		reader := NewS3ObjectReader(mc, "")

		before := readOpCounts(t, reg, s3.OperationGet)
		_, err := reader.Get(context.Background(), "pods/v1/denied.json")
		require.Error(t, err)
		assert.Equal(t, opCounts{errors: 1}, readOpCounts(t, reg, s3.OperationGet).minus(before))
	})

	t.Run("cancelled before call and in flight record nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		release := make(chan struct{})
		defer close(release)
		mc, _ := newFakeS3Client(t, func(_ http.ResponseWriter, _ *http.Request) {
			cancel()
			<-release
		})
		reader := NewS3ObjectReader(mc, "")

		before := readOpCounts(t, reg, s3.OperationGet)
		_, err := reader.Get(cancelledCtx(), "pods/v1/m.json")
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readOpCounts(t, reg, s3.OperationGet).minus(before))

		before = readOpCounts(t, reg, s3.OperationGet)
		_, err = reader.Get(ctx, "pods/v1/m.json")
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readOpCounts(t, reg, s3.OperationGet).minus(before))
	})
}

func TestS3ObjectReader_ListMetrics(t *testing.T) {
	reg := newMetricRegistry()

	t.Run("403 records one list error", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, accessDeniedXML)
		})
		reader := NewS3ObjectReader(mc, "")

		before := readOpCounts(t, reg, s3.OperationList)
		_, err := reader.List(context.Background(), "parquet/v1/")
		require.Error(t, err)
		assert.Equal(t, opCounts{errors: 1}, readOpCounts(t, reg, s3.OperationList).minus(before))
	})

	t.Run("cancelled before call, in flight, and between pages record nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		release := make(chan struct{})
		defer close(release)
		mc, _ := newFakeS3Client(t, func(_ http.ResponseWriter, _ *http.Request) {
			cancel()
			<-release
		})
		reader := NewS3ObjectReader(mc, "")

		before := readOpCounts(t, reg, s3.OperationList)
		_, err := reader.List(cancelledCtx(), "parquet/v1/")
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readOpCounts(t, reg, s3.OperationList).minus(before))

		before = readOpCounts(t, reg, s3.OperationList)
		_, err = reader.List(ctx, "parquet/v1/")
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readOpCounts(t, reg, s3.OperationList).minus(before))

		// Between-pages cancellation.
		pageCtx, cancelPage := context.WithCancel(context.Background())
		defer cancelPage()
		_, srv := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>test-bucket</Name>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>next</NextContinuationToken>
  <Contents><Key>parquet/v1/a.parquet</Key><Size>10</Size></Contents>
</ListBucketResult>`)
		})
		c, err := minio.New(strings.TrimPrefix(srv.URL, "http://"), &minio.Options{
			Creds:  credentials.NewStaticV4("access", "secret", ""),
			Region: "us-east-1",
			Transport: &cancelOnCloseTransport{
				base: srv.Client().Transport,
				onClose: func(req *http.Request) {
					if req.URL.Query().Get("list-type") == "2" {
						cancelPage()
					}
				},
			},
		})
		require.NoError(t, err)
		pagedReader := NewS3ObjectReader(&s3.MinioClient{Client: c, Params: s3.Params{BucketName: testBucket}}, "")

		before = readOpCounts(t, reg, s3.OperationList)
		objs, err := pagedReader.List(pageCtx, "parquet/v1/")
		require.ErrorIs(t, err, context.Canceled)
		assert.Nil(t, objs)
		assert.Equal(t, opCounts{}, readOpCounts(t, reg, s3.OperationList).minus(before))
	})
}
