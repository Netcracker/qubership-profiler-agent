package insight

import (
	"fmt"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/Netcracker/qubership-profiler-backend/libs/httpproblem"
	"github.com/pkg/errors"
)

// The problem codes of 02-read-contract §8 the operations react to.
const (
	CodeInvalidRequest      = httpproblem.CodeInvalidRequest
	CodeCursorRejected      = httpproblem.CodeCursorRejected
	CodeQueryTooWide        = httpproblem.CodeQueryTooWide
	CodeReadBudgetExhausted = httpproblem.CodeReadBudgetExhausted
	CodeCallNotFound        = httpproblem.CodeCallNotFound
	CodeTraceUnavailable    = httpproblem.CodeTraceUnavailable
)

// APIError is a problem response of the query service (02 §8), with the
// wide-query guard's extension members.
type APIError struct {
	Status           int              `json:"status"`
	Title            string           `json:"title"`
	Detail           string           `json:"detail"`
	Code             string           `json:"code"`
	SuggestedFilters []string         `json:"suggested_filters"`
	EstimatedFiles   *int             `json:"estimated_files"`
	EstimatedBytes   *int64           `json:"estimated_bytes"`
	ByClass          map[string]int64 `json:"by_class"`
	// RetryAfter is the Retry-After header of a 503, zero when absent.
	RetryAfter time.Duration `json:"-"`
	// Retried reports that the client already retried once after
	// RetryAfter and got this answer again.
	Retried bool `json:"-"`
}

// Error renders the problem for an agent: what failed and what to do next.
func (e *APIError) Error() string {
	switch e.Code {
	case CodeQueryTooWide:
		return e.tooWideMessage()
	case CodeReadBudgetExhausted:
		return e.busyMessage()
	case CodeCallNotFound:
		return "no call with this reference: it aged out of retention, or the reference is wrong"
	case CodeTraceUnavailable:
		return "the call has no call tree: the collector dropped it (" + e.Detail + ")"
	}
	text := e.Detail
	if text == "" {
		text = e.Title
	}
	if e.Code != "" {
		return fmt.Sprintf("%s (%s, HTTP %d)", text, e.Code, e.Status)
	}
	return fmt.Sprintf("%s (HTTP %d)", text, e.Status)
}

func (e *APIError) busyMessage() string {
	// RetryAfter is the latest answer's: guidance for the next attempt, not
	// the time the client already waited.
	when := "narrow the query or retry later"
	if e.RetryAfter > 0 {
		when = fmt.Sprintf("narrow the query or retry after %s", e.RetryAfter)
	}
	if e.Retried {
		when = "the client already retried once; " + when
	}
	return "the profiler is busy: " + when + " (" + e.Detail + ")"
}

// suggestionText phrases each narrowing filter the guard suggests as the
// condition to add (02 §2.3.2).
var suggestionText = map[string]string{
	"pod":             "pod=<pod>",
	"namespace":       "namespace=<namespace>",
	"service":         "service=<service>",
	"retention_class": "retention_class=any_error",
	"duration_min_ms": "duration>1s",
	"error_only":      "error=true",
}

func (e *APIError) tooWideMessage() string {
	var b strings.Builder
	b.WriteString("the query is too wide to scan: ")
	b.WriteString(e.Detail)
	if len(e.SuggestedFilters) > 0 {
		var adds []string
		for _, f := range e.SuggestedFilters {
			if text, ok := suggestionText[f]; ok {
				adds = append(adds, text)
			} else {
				adds = append(adds, f)
			}
		}
		b.WriteString(". Add one of these conditions or shorten the window: ")
		b.WriteString(strings.Join(adds, ", "))
	} else {
		b.WriteString(". Shorten the window")
	}
	if len(e.ByClass) > 0 {
		classes := make([]string, 0, len(e.ByClass))
		for c := range e.ByClass {
			classes = append(classes, c)
		}
		sort.Slice(classes, func(i, j int) bool { return e.ByClass[classes[i]] > e.ByClass[classes[j]] })
		parts := make([]string, len(classes))
		for i, c := range classes {
			parts[i] = fmt.Sprintf("%s %d MiB", c, e.ByClass[c]>>20)
		}
		b.WriteString(". Estimated scan by class: ")
		b.WriteString(strings.Join(parts, ", "))
	}
	return b.String()
}

// CursorMismatchError rejects a cursor passed with filters other than the
// ones of the listing it continues. The cursor's own filters would apply to
// the page, so it would hold calls the given filters exclude.
type CursorMismatchError struct {
	// CursorFilters are the conditions of the listing the cursor continues.
	CursorFilters []string
	// Filters are the conditions passed with the cursor.
	Filters []string
}

// Error names both sets of filters and the two ways forward.
func (e *CursorMismatchError) Error() string {
	return fmt.Sprintf("the cursor continues a listing filtered by %s, not by %s: "+
		"pass the cursor with that listing's filters or with none, or drop it to start a new listing",
		filterList(e.CursorFilters), filterList(e.Filters))
}

func filterList(conditions []string) string {
	if len(conditions) == 0 {
		return "no condition"
	}
	return strings.Join(conditions, ", ")
}

// InputError is a caller's input that an operation rejected before it sent
// a request: a window, a filter's syntax, a limit, a cursor, or a reference.
type InputError struct{ Err error }

func (e *InputError) Error() string { return e.Err.Error() }
func (e *InputError) Unwrap() error { return e.Err }

// invalid marks err, when not nil, as an InputError.
func invalid(err error) error {
	if err == nil {
		return nil
	}
	return &InputError{Err: err}
}

// TransportError is a request that got no HTTP answer from the query
// service: a refused connection, a timeout, or a broken body.
type TransportError struct {
	// BaseURL is the query service URL without userinfo.
	BaseURL string
	// RequestTimeout is set when the client's per-request timeout (see
	// WithRequestTimeout) ended the request, not the caller's context.
	RequestTimeout time.Duration
	Err            error
}

func (e *TransportError) Error() string {
	if e.RequestTimeout > 0 {
		return fmt.Sprintf("the query service at %s did not answer within the request timeout of %s",
			e.BaseURL, e.RequestTimeout)
	}
	cause := e.Err
	// url.Error repeats the full request URL, query string and userinfo
	// included.
	var u *url.Error
	if errors.As(cause, &u) {
		cause = u.Err
	}
	return fmt.Sprintf("the query service at %s is unreachable: %v", e.BaseURL, cause)
}
func (e *TransportError) Unwrap() error { return e.Err }

// FilterModelUnsupportedError rejects filter conditions for a query service
// that predates the filter model: it would ignore them and list calls that
// do not match.
type FilterModelUnsupportedError struct {
	// BaseURL is the query service URL without userinfo.
	BaseURL string
}

func (e *FilterModelUnsupportedError) Error() string {
	return fmt.Sprintf("the query service at %s predates the filter model "+
		"(its /api/v1/config has no filter_capabilities), so it would ignore the filter conditions "+
		"and list calls that do not match; upgrade the query service, or list calls without conditions", e.BaseURL)
}

// OrderUnsupportedError rejects an order the query service does not list in
// its filter capabilities. A query service that predates the order ignores
// it, so its first page would hold the newest calls, not the slowest.
type OrderUnsupportedError struct {
	// BaseURL is the query service URL without userinfo.
	BaseURL string
	// Order is the order that was asked for.
	Order string
}

func (e *OrderUnsupportedError) Error() string {
	return fmt.Sprintf("the query service at %s does not support order %s "+
		"(its /api/v1/config does not list it), so it would list the newest calls instead; "+
		"upgrade the query service, or list calls without an order", e.BaseURL, e.Order)
}

// IsCode reports whether err is an APIError with the given code.
func IsCode(err error, code string) bool {
	var e *APIError
	return errors.As(err, &e) && e.Code == code
}
