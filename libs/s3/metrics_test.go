package s3

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A process that scrapes the default registry sees a zero series for every
// operation type as soon as a client exists, not only after the first request.
func TestNewReadOnlyClientExposesZeroSeriesOnDefaultRegistry(t *testing.T) {
	_, err := NewReadOnlyClient(context.Background(), Params{
		Endpoint:        "127.0.0.1:9",
		AccessKeyID:     "key",
		SecretAccessKey: "secret",
		BucketName:      "profiler",
	})
	require.NoError(t, err)

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	var operations []string
	for _, f := range families {
		if f.GetName() != "cdt_minio_operation_errors_count" {
			continue
		}
		for _, m := range f.GetMetric() {
			operations = append(operations, m.GetLabel()[0].GetValue())
		}
	}
	assert.ElementsMatch(t, []string{"get", "list", "put", "remove", "remove_many"}, operations,
		"operation values of cdt_minio_operation_errors_count on the default registry")
}

// A registry that already holds a different collector under a cdt_minio_* name
// is a real conflict, not a repeated registration, and must not be ignored.
func TestRegisterMetricsPanicsOnConflictingCollector(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(prometheus.NewCounter(prometheus.CounterOpts{
		Name: "cdt_minio_operation_errors_count",
		Help: "a different collector under the same name",
	}))

	assert.Panics(t, func() { RegisterMetrics(reg) })
}

// A different collector with the same name, help, and labels makes Prometheus
// return AlreadyRegisteredError, yet the registry would expose that collector
// and never the series this package updates.
func TestRegisterMetricsPanicsOnDifferentCollectorWithSameDescriptor(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cdt_minio_operation_errors_count",
			Help: "Failed minio operations count, by operation type",
		},
		[]string{OperationLabel},
	))

	assert.Panics(t, func() { RegisterMetrics(reg) })
}

// Several clients in one process register the same collectors on one registry.
func TestRegisterMetricsToleratesRepeatedRegistration(t *testing.T) {
	reg := prometheus.NewRegistry()
	RegisterMetrics(reg)

	assert.NotPanics(t, func() { RegisterMetrics(reg) })
}

// opCounts is one reading of the three cdt_minio_* series of one operation.
type opCounts struct {
	requests float64 // cdt_minio_operation_latency_seconds sample count
	objects  float64
	errors   float64
}

// readCounts reads the series of op from reg. The vecs are package globals
// shared by every test, so a test compares two readings rather than absolute
// values.
func readCounts(t *testing.T, reg *prometheus.Registry, op string) opCounts {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	var c opCounts
	seen := 0
	for _, f := range families {
		for _, m := range f.GetMetric() {
			if !hasLabel(m.GetLabel(), op) {
				continue
			}
			switch f.GetName() {
			case "cdt_minio_operation_latency_seconds":
				c.requests = float64(m.GetHistogram().GetSampleCount())
			case "cdt_minio_operation_objects_count":
				c.objects = m.GetCounter().GetValue()
			case "cdt_minio_operation_errors_count":
				c.errors = m.GetCounter().GetValue()
			default:
				continue
			}
			seen++
		}
	}
	require.Equal(t, 3, seen, "cdt_minio_* series found for %s=%q", OperationLabel, op)
	return c
}

func hasLabel(labels []*dto.LabelPair, op string) bool {
	for _, l := range labels {
		if l.GetName() == OperationLabel && l.GetValue() == op {
			return true
		}
	}
	return false
}

func readLatencySum(t *testing.T, reg *prometheus.Registry, op string) float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() != "cdt_minio_operation_latency_seconds" {
			continue
		}
		for _, m := range f.GetMetric() {
			if hasLabel(m.GetLabel(), op) {
				return m.GetHistogram().GetSampleSum()
			}
		}
	}
	require.Failf(t, "missing latency metric", "no cdt_minio_operation_latency_seconds for %s=%q", OperationLabel, op)
	return 0
}

func newTestRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	RegisterMetrics(reg)
	return reg
}

func (c opCounts) minus(before opCounts) opCounts {
	return opCounts{c.requests - before.requests, c.objects - before.objects, c.errors - before.errors}
}

func cancelledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func expiredContext() context.Context {
	ctx, cancel := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancel()
	return ctx
}

func TestObserveResult(t *testing.T) {
	reg := newTestRegistry()
	noSuchKey := minio.ErrorResponse{Code: "NoSuchKey", StatusCode: 404}
	noSuchBucket := minio.ErrorResponse{Code: "NoSuchBucket", StatusCode: 404}
	cases := []struct {
		name string
		op   string
		ctx  context.Context
		err  error
		want opCounts
	}{
		{"success counts the call and its objects", OperationGet, context.Background(), nil, opCounts{requests: 1, objects: 3}},
		{"NoSuchKey on get counts a completed call with zero objects", OperationGet, context.Background(), noSuchKey, opCounts{requests: 1}},
		{"wrapped NoSuchKey on get counts a completed call with zero objects", OperationGet, context.Background(),
			fmt.Errorf("stat: %w", noSuchKey), opCounts{requests: 1}},
		{"NoSuchKey on a non-get operation counts one error", OperationPut, context.Background(), noSuchKey, opCounts{errors: 1}},
		{"NoSuchBucket on get counts one error", OperationGet, context.Background(), noSuchBucket, opCounts{errors: 1}},
		{"an S3 failure counts one error", OperationGet, context.Background(), errors.New("503 slow down"), opCounts{errors: 1}},
		{"an S3 failure under a cancelled caller counts one error", OperationGet, cancelledContext(),
			errors.New("503 slow down"), opCounts{errors: 1}},
		{"a cancellation under a live caller counts one error", OperationGet, context.Background(),
			fmt.Errorf("get: %w", context.Canceled), opCounts{errors: 1}},
		{"a cancelled caller records nothing", OperationGet, cancelledContext(),
			fmt.Errorf("get: %w", context.Canceled), opCounts{}},
		{"an expired caller deadline records nothing", OperationGet, expiredContext(),
			fmt.Errorf("get: %w", context.DeadlineExceeded), opCounts{}},
		{"a transport deadline under a live caller counts one error", OperationGet, context.Background(),
			fmt.Errorf("get: %w", context.DeadlineExceeded), opCounts{errors: 1}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			before := readCounts(t, reg, c.op)
			ObserveResult(c.ctx, c.op, time.Now(), 3, c.err)
			assert.Equal(t, c.want, readCounts(t, reg, c.op).minus(before))
		})
	}
}

func TestObserveResult_RecordsElapsedSeconds(t *testing.T) {
	reg := newTestRegistry()
	cases := []struct {
		name string
		op   string
		err  error
	}{
		{"success", OperationPut, nil},
		{"NoSuchKey on get", OperationGet, minio.ErrorResponse{Code: "NoSuchKey", StatusCode: 404}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			before := readLatencySum(t, reg, c.op)
			ObserveResult(context.Background(), c.op, time.Now().Add(-2*time.Second), 1, c.err)
			delta := readLatencySum(t, reg, c.op) - before
			assert.GreaterOrEqual(t, delta, 2.0, "latency sum delta in seconds")
			assert.Less(t, delta, 60.0, "latency must be recorded in seconds, not milliseconds")
		})
	}
}

// Each operation value lands on the series RegisterMetrics materialized
// under the spelling the dashboards and load-test specs query.
func TestObserveResult_LabelValues(t *testing.T) {
	reg := newTestRegistry()
	for _, op := range []string{"get", "list", "put", "remove", "remove_many"} {
		t.Run(op, func(t *testing.T) {
			before := readCounts(t, reg, op)
			ObserveResult(context.Background(), op, time.Now(), 1, nil)
			assert.Equal(t, opCounts{requests: 1, objects: 1}, readCounts(t, reg, op).minus(before))
		})
	}
	assert.Equal(t, []string{"get", "list", "put", "remove", "remove_many"},
		[]string{OperationGet, OperationList, OperationPut, OperationRemove, OperationRemoveMany})
}

func TestIsNotFound(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"NoSuchKey", minio.ErrorResponse{Code: "NoSuchKey", StatusCode: 404}, true},
		{"wrapped NoSuchKey", fmt.Errorf("open: %w", minio.ErrorResponse{Code: "NoSuchKey", StatusCode: 404}), true},
		{"NoSuchBucket", minio.ErrorResponse{Code: "NoSuchBucket", StatusCode: 404}, false},
		{"a plain error", errors.New("connection reset"), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, IsNotFound(c.err))
		})
	}
}
