package s3

import (
	"context"
	"errors"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/prometheus/client_golang/prometheus"
)

// OperationLabel is the label that carries the operation on every
// cdt_minio_* series. A query that groups or filters these series by
// operation uses this name.
const OperationLabel = "operation"

// Values of [OperationLabel].
const (
	OperationGet        = "get"
	OperationList       = "list"
	OperationPut        = "put"
	OperationRemove     = "remove"
	OperationRemoveMany = "remove_many"
)

var (
	// cdt_minio_operation_latency_seconds observes one sample per completed
	// client call, including retries and a NoSuchKey answer to a "get". One
	// sample covers every page of a "list", every part of a multipart "put",
	// or a bulk delete ("remove_many") that removed at least one object. For
	// "get", one sample covers the HEAD that opens an object, each ranged read
	// of an opened object, or a whole-object GET.
	// supported labels:
	// * "operation": "get", "list", "put", "remove" or "remove_many"
	operationMinioLatencySeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name: "cdt_minio_operation_latency_seconds",
			Help: "Processing minio operation time in seconds",
		},
		[]string{OperationLabel},
	)

	// cdt_minio_operation_objects_count counts the objects a completed client
	// call touched. For "get" it counts objects opened or fetched, not ranged
	// reads of an opened object, and a NoSuchKey answer adds 0. For
	// "remove_many" it counts only the objects S3 removed.
	// supported labels:
	// * "operation": "get", "list", "put", "remove" or "remove_many"
	operationMinioObjectsCount = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cdt_minio_operation_objects_count",
			Help: "Processing minio objects count",
		},
		[]string{OperationLabel},
	)

	// cdt_minio_operation_errors_count counts failed minio calls by operation,
	// so the S3 error rate is an alerting signal rather than a log line. A
	// failed ranged read counts once per opened object. A NoSuchKey answer to
	// a "get" and a call cancelled or timed out by the caller's context do not
	// count as errors. A bulk delete ("remove_many") where S3 removes some
	// objects and refuses others counts one error alongside the completed call.
	// supported labels:
	// * "operation": "get", "list", "put", "remove" or "remove_many"
	operationMinioErrorsCount = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cdt_minio_operation_errors_count",
			Help: "Failed minio operations count, by operation type",
		},
		[]string{OperationLabel},
	)
)

// Collectors returns the cdt_minio_* collectors so a caller can register them
// on its own registry. The profiler-backend subcommands each expose a private
// registry (never the Prometheus default), so without this seam the S3 series
// would be invisible on their /metrics. NewReadOnlyClient still registers the
// same collectors on the default registry for callers that scrape it.
func Collectors() []prometheus.Collector {
	return []prometheus.Collector{
		operationMinioLatencySeconds,
		operationMinioObjectsCount,
		operationMinioErrorsCount,
	}
}

// operationTypes lists every operation label value, so RegisterMetrics can
// materialize each series up front: a *Vec with no observed children is
// invisible to Gather, and dashboards want a stable zero, not a series that
// only appears on the first request or the first error.
var operationTypes = []string{
	OperationGet, OperationList, OperationPut,
	OperationRemove, OperationRemoveMany,
}

// RegisterMetrics registers the cdt_minio_* collectors on reg and initializes
// every operation series to zero. It is safe to call more than once, so several
// MinioClients sharing one process registry do not fight over the series.
//
// It panics when reg holds any other collector under a cdt_minio_* name. That
// includes a different instance with an identical descriptor: Prometheus
// reports it as prometheus.AlreadyRegisteredError too, but reg would then
// expose that instance and never the series this package updates.
func RegisterMetrics(reg prometheus.Registerer) {
	for _, c := range Collectors() {
		if err := reg.Register(c); err != nil {
			var registered prometheus.AlreadyRegisteredError
			if !errors.As(err, &registered) || registered.ExistingCollector != c {
				panic(err)
			}
		}
	}
	for _, op := range operationTypes {
		labels := prometheus.Labels{OperationLabel: op}
		operationMinioLatencySeconds.With(labels)
		operationMinioObjectsCount.With(labels)
		operationMinioErrorsCount.With(labels)
	}
}

// ObserveResult records the outcome of one S3 client call (including its
// retries, pages, or multipart uploads) that started at start.
//
//   - err == nil observes the elapsed latency and adds objects to the objects
//     counter.
//   - operation == [OperationGet] with an S3 NoSuchKey error observes the
//     elapsed latency and adds 0 objects, without incrementing errors.
//   - [context.Canceled] or [context.DeadlineExceeded] while ctx is done
//     records nothing, because the caller abandoned the call.
//   - Any other error, including a transport deadline under a live ctx,
//     increments the error counter once.
func ObserveResult(ctx context.Context, operation string, start time.Time, objects int, err error) {
	labels := prometheus.Labels{OperationLabel: operation}
	switch {
	case err == nil:
		operationMinioLatencySeconds.With(labels).Observe(time.Since(start).Seconds())
		operationMinioObjectsCount.With(labels).Add(float64(objects))
	case operation == OperationGet && IsNotFound(err):
		operationMinioLatencySeconds.With(labels).Observe(time.Since(start).Seconds())
	case ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)):
		// Abandoned: neither a completed call nor an S3 failure.
	default:
		operationMinioErrorsCount.With(labels).Inc()
	}
}

// IsNotFound reports whether err is or wraps an S3 NoSuchKey response.
func IsNotFound(err error) bool {
	var resp minio.ErrorResponse
	return errors.As(err, &resp) && resp.Code == "NoSuchKey"
}
