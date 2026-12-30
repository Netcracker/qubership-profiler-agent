// Package insight holds the task-level operations that agents run against
// the profiler's read API: list services, find calls, explain a call, rank
// hotspots, count calls over time, and compare two windows. The `profiler`
// CLI is a thin front end over it, and a later MCP server is meant to be one
// too, so both return the same results.
//
// Every operation talks HTTP to the query service's /api/v1 (02-read-contract
// §2). The package knows nothing about flags, MCP, or output formats.
package insight

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/Netcracker/qubership-profiler-backend/libs/query/model"
	"github.com/pkg/errors"
)

// BasePath is the prefix of every read API route the client calls.
const BasePath = "/api/v1"

// DefaultRequestTimeout bounds one HTTP request unless WithRequestTimeout
// says otherwise.
const DefaultRequestTimeout = 60 * time.Second

// maxRetryWait caps how long the client honors a Retry-After before its one
// retry of a read_budget_exhausted answer (section 6.6 of the agent-access
// plan); a longer hint fails at once so an agent is not left waiting.
const maxRetryWait = 10 * time.Second

// Client calls the query service. It is safe for concurrent use.
type Client struct {
	baseURL string
	// shownURL is baseURL without userinfo, for messages: a password in
	// PROFILER_URL must not reach a log or an agent's transcript.
	shownURL       string
	http           *http.Client
	requestTimeout time.Duration
	credential     CredentialSource
	authorize      Authorizer

	// capsMu guards caps, the filter capabilities of a query service that
	// supports the filter model. The lock covers the cache only, never the
	// /config request.
	capsMu sync.Mutex
	caps   *model.FilterCapabilities
}

// Option configures a Client.
type Option func(*Client)

// WithHTTPClient replaces the default http.Client.
func WithHTTPClient(c *http.Client) Option {
	return func(cl *Client) { cl.http = c }
}

// WithRequestTimeout bounds each HTTP request, retries apart; zero leaves
// requests bounded by the caller's context alone. The default is
// DefaultRequestTimeout.
func WithRequestTimeout(d time.Duration) Option {
	return func(cl *Client) { cl.requestTimeout = d }
}

// WithCredentialSource attaches a credential to every request. The default
// reads the credential a caller put in the context with WithCredential.
func WithCredentialSource(s CredentialSource) Option {
	return func(cl *Client) { cl.credential = s }
}

// WithAuthorizer sets the check every operation runs on the namespaces it
// reads. The default allows every namespace.
func WithAuthorizer(a Authorizer) Option {
	return func(cl *Client) { cl.authorize = a }
}

// New returns a client for the query service at baseURL, such as
// http://localhost:8080. A trailing BasePath is accepted and dropped.
func New(baseURL string, opts ...Option) (*Client, error) {
	u, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, &InputError{Err: errors.Errorf("profiler URL %q is not an http or https URL", baseURL)}
	}
	base := strings.TrimSuffix(strings.TrimSuffix(u.String(), "/"), BasePath)
	u.User = nil
	c := &Client{
		baseURL:        base,
		shownURL:       strings.TrimSuffix(strings.TrimSuffix(u.String(), "/"), BasePath),
		http:           &http.Client{},
		requestTimeout: DefaultRequestTimeout,
		credential:     ContextCredential{},
		authorize:      AllowAll,
	}
	for _, opt := range opts {
		opt(c)
	}
	return c, nil
}

// BaseURL returns the query service URL the client calls, without BasePath
// and without userinfo.
func (c *Client) BaseURL() string { return c.shownURL }

// filterCapabilities reads /config until a query service answers with filter
// capabilities, then keeps that answer. A query service that predates the
// filter model has no filter_capabilities member, or no /config at all, and
// drops the `filter` parameter without an error; that answer is not kept,
// so a reused client sees the service once it is upgraded. Concurrent
// callers may each read /config: each waits under its own context only.
func (c *Client) filterCapabilities(ctx context.Context) (*model.FilterCapabilities, error) {
	if caps := c.keptCapabilities(); caps != nil {
		return caps, nil
	}
	return c.fetchFilterCapabilities(ctx)
}

// keptCapabilities returns the kept /config answer, or nil before one.
func (c *Client) keptCapabilities() *model.FilterCapabilities {
	c.capsMu.Lock()
	defer c.capsMu.Unlock()
	return c.caps
}

// fetchFilterCapabilities reads /config and keeps its answer. An answer
// without filter capabilities, or a 404, shows a query service without the
// filter model and drops the kept answer; a failed read leaves it in place.
func (c *Client) fetchFilterCapabilities(ctx context.Context) (*model.FilterCapabilities, error) {
	var resp struct {
		FilterCapabilities *model.FilterCapabilities `json:"filter_capabilities"`
	}
	err := c.getJSON(ctx, "/config", nil, &resp)
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.Status == http.StatusNotFound {
		err, resp.FilterCapabilities = nil, nil
	}
	if err != nil {
		return nil, err
	}
	c.capsMu.Lock()
	c.caps = resp.FilterCapabilities
	c.capsMu.Unlock()
	return resp.FilterCapabilities, nil
}

// requireFilterModel fails when the query service would ignore `filter`:
// its answer would then list calls that do not match.
func (c *Client) requireFilterModel(ctx context.Context) (*model.FilterCapabilities, error) {
	caps, err := c.filterCapabilities(ctx)
	if err != nil {
		return nil, err
	}
	if caps == nil {
		return nil, &FilterModelUnsupportedError{BaseURL: c.shownURL}
	}
	return caps, nil
}

// getJSON fetches BasePath+path and decodes a 200 body into out. Errors and
// the budget retry are as in getBytes.
func (c *Client) getJSON(ctx context.Context, path string, query url.Values, out any) error {
	body, err := c.getBytes(ctx, path, query, nil)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, out); err != nil {
		return errors.Wrapf(err, "decode the response of GET %s", BasePath+path)
	}
	return nil
}

// getBytes fetches BasePath+path with the given extra headers and returns a
// 200 body as is. A problem
// response becomes an *APIError. A read_budget_exhausted answer is retried
// once after its Retry-After, unless the context's deadline cannot hold the
// wait plus another attempt as long as the first.
func (c *Client) getBytes(ctx context.Context, path string, query url.Values, header http.Header) ([]byte, error) {
	start := time.Now()
	body, err := c.getOnce(ctx, path, query, header)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Code != CodeReadBudgetExhausted || apiErr.RetryAfter > maxRetryWait {
		return body, err
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < apiErr.RetryAfter+time.Since(start) {
		return body, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(apiErr.RetryAfter):
	}
	body, err = c.getOnce(ctx, path, query, header)
	if errors.As(err, &apiErr) && apiErr.Code == CodeReadBudgetExhausted {
		apiErr.Retried = true
	}
	return body, err
}

func (c *Client) getOnce(ctx context.Context, path string, query url.Values, header http.Header) ([]byte, error) {
	reqCtx := ctx
	if c.requestTimeout > 0 {
		var cancel context.CancelFunc
		reqCtx, cancel = context.WithTimeout(ctx, c.requestTimeout)
		defer cancel()
	}
	// transportError tells the request timeout from the caller's deadline,
	// so the message names the one that fired.
	transportError := func(err error) error {
		te := &TransportError{BaseURL: c.shownURL, Err: err}
		if ctx.Err() == nil && reqCtx.Err() != nil {
			te.RequestTimeout = c.requestTimeout
		}
		return te
	}
	target := c.baseURL + BasePath + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, target, nil)
	if err != nil {
		return nil, errors.Wrap(err, "build request")
	}
	for name, vs := range header {
		req.Header[name] = vs
	}
	req.Header.Set("Accept", "application/json")
	// The lookup runs under the request timeout, like the request itself.
	credential, err := c.credential.Credential(reqCtx)
	if err != nil {
		return nil, errors.Wrap(err, "get credential")
	}
	if credential != "" {
		req.Header.Set("Authorization", credential)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, transportError(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, transportError(err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, decodeProblem(resp, body)
	}
	return body, nil
}

func decodeProblem(resp *http.Response, body []byte) error {
	e := &APIError{Status: resp.StatusCode}
	if err := json.Unmarshal(body, e); err != nil || e.Title == "" && e.Code == "" {
		// Not a Problem Details body: a proxy or an older build answered.
		e.Detail = truncate(strings.TrimSpace(string(body)), 200)
	}
	e.Status = resp.StatusCode
	if secs, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && secs >= 0 {
		e.RetryAfter = time.Duration(secs) * time.Second
	}
	return e
}

// truncate cuts s to at most n bytes plus "...", at a rune start so the
// result stays valid UTF-8.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "..."
}
