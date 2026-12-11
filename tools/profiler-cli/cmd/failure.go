package cmd

import (
	"context"
	"fmt"

	"github.com/Netcracker/qubership-profiler-backend/libs/insight"
	"github.com/pkg/errors"
)

// The exit codes, documented in the root help and the skill, let a caller
// retry the transient failures and stop on its own mistakes without parsing
// the message.
const (
	exitOK        = 0
	exitFailure   = 1
	exitUsage     = 2
	exitTransport = 3
	exitProblem   = 4
)

// usageError is a flag, an argument, or a setting the caller has to fix.
type usageError struct{ error }

func (e usageError) Unwrap() error { return e.error }

// failure is what a failed command prints: as a "profiler: <message>" line,
// or with --json as this object. The members after Message are the problem
// response's, present when the query service sent them.
type failure struct {
	// Code is the problem code of the query service, or one of usage_error,
	// unreachable, timeout, filter_model_unsupported, order_unsupported, and
	// error.
	Code             string           `json:"code"`
	Message          string           `json:"message"`
	ExitCode         int              `json:"exit_code"`
	Status           int              `json:"status,omitempty"`
	SuggestedFilters []string         `json:"suggested_filters,omitempty"`
	EstimatedFiles   *int             `json:"estimated_files,omitempty"`
	EstimatedBytes   *int64           `json:"estimated_bytes,omitempty"`
	ByClass          map[string]int64 `json:"by_class,omitempty"`
	// RetryAfterSeconds is the Retry-After of the last busy answer; Retried
	// says the client already retried once.
	RetryAfterSeconds *int `json:"retry_after_seconds,omitempty"`
	Retried           bool `json:"retried,omitempty"`
}

// describe classifies a command's error into its exit code and failure.
func describe(err error, flags *rootFlags) failure {
	var (
		usage       usageError
		input       *insight.InputError
		mismatch    *insight.CursorMismatchError
		noNode      *insight.NodeNotFoundError
		transport   *insight.TransportError
		apiErr      *insight.APIError
		unsupported *insight.FilterModelUnsupportedError
		noOrder     *insight.OrderUnsupportedError
	)
	switch {
	case errors.As(err, &usage), errors.As(err, &input), errors.As(err, &mismatch), errors.As(err, &noNode),
		!flags.started:
		return failure{Code: "usage_error", Message: err.Error(), ExitCode: exitUsage}
	case errors.As(err, &transport) && transport.RequestTimeout > 0:
		return failure{Code: "timeout", ExitCode: exitTransport, Message: err.Error() + "; narrow the query, or retry"}
	case errors.Is(err, context.DeadlineExceeded):
		return failure{Code: "timeout", ExitCode: exitTransport, Message: fmt.Sprintf(
			"the command did not finish within the timeout of %s; narrow the query, or raise --timeout or %s",
			flags.timeout, timeoutEnv)}
	case errors.As(err, &transport):
		return failure{Code: "unreachable", ExitCode: exitTransport, Message: err.Error() +
			"; check --url or " + urlEnv + ", and that the port-forward to the query service is running"}
	case errors.As(err, &apiErr):
		f := failure{
			Code: apiErr.Code, Message: err.Error(), ExitCode: exitProblem, Status: apiErr.Status,
			SuggestedFilters: apiErr.SuggestedFilters, EstimatedFiles: apiErr.EstimatedFiles,
			EstimatedBytes: apiErr.EstimatedBytes, ByClass: apiErr.ByClass, Retried: apiErr.Retried,
		}
		if f.Code == "" {
			f.Code = "http_error"
		}
		if apiErr.RetryAfter > 0 {
			secs := int(apiErr.RetryAfter.Seconds())
			f.RetryAfterSeconds = &secs
		}
		return f
	case errors.As(err, &unsupported):
		return failure{Code: "filter_model_unsupported", Message: err.Error(), ExitCode: exitFailure}
	case errors.As(err, &noOrder):
		return failure{Code: "order_unsupported", Message: err.Error(), ExitCode: exitFailure}
	}
	return failure{Code: "error", Message: err.Error(), ExitCode: exitFailure}
}
