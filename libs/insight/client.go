// Package insight holds the task-level operations that agents run against
// the profiler's read API: list services, find calls, and explain a call.
// The `profiler` CLI is a thin front end over it, and a later MCP server is
// meant to be one too, so both return the same results.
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

// maxRetryWait caps how long the client honors a Retry-After before its one
// retry of a read_budget_exhausted answer (section 6.6 of the agent-access
// plan); a longer hint fails at once so an agent is not left waiting.
const maxRetryWait = 10 * time.Second

// Client calls the query service. It is safe for concurrent use.
type Client struct {
	baseURL    string
	http       *http.Client
	credential CredentialSource
	authorize  Authorizer

	// capsMu guards caps, the filter capabilities read once from /config.
	capsMu sync.Mutex
	caps   *serverCaps
}

// Option configures a Client.
type Option func(*Client)

// WithHTTPClient replaces the default http.Client.
func WithHTTPClient(c *http.Client) Option {
	return func(cl *Client) { cl.http = c }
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
	c := &Client{
		baseURL:    base,
		http:       &http.Client{Timeout: 60 * time.Second},
		credential: ContextCredential{},
		authorize:  AllowAll,
	}
	for _, opt := range opts {
		opt(c)
	}
	return c, nil
}

// BaseURL returns the query service URL the client calls, without BasePath.
func (c *Client) BaseURL() string { return c.baseURL }

// serverCaps is what /config says about the filter model; nil filter
// capabilities mean the query service predates it.
type serverCaps struct {
	filter *model.FilterCapabilities
}

// filterCapabilities reads /config once per client. A query service that
// predates the filter model has no filter_capabilities member, or no /config
// at all, and drops the `filter` parameter without an error.
func (c *Client) filterCapabilities(ctx context.Context) (*model.FilterCapabilities, error) {
	c.capsMu.Lock()
	defer c.capsMu.Unlock()
	if c.caps != nil {
		return c.caps.filter, nil
	}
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
	c.caps = &serverCaps{filter: resp.FilterCapabilities}
	return c.caps.filter, nil
}

// requireFilterModel fails when the query service would ignore `filter`:
// its answer would then list calls that do not match.
func (c *Client) requireFilterModel(ctx context.Context) (*model.FilterCapabilities, error) {
	caps, err := c.filterCapabilities(ctx)
	if err != nil {
		return nil, err
	}
	if caps == nil {
		return nil, &FilterModelUnsupportedError{BaseURL: c.baseURL}
	}
	return caps, nil
}

// getJSON fetches BasePath+path and decodes a 200 body into out. Errors and
// the budget retry are as in getBytes.
func (c *Client) getJSON(ctx context.Context, path string, query url.Values, out any) error {
	body, err := c.getBytes(ctx, path, query)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, out); err != nil {
		return errors.Wrapf(err, "decode the response of GET %s", BasePath+path)
	}
	return nil
}

// getBytes fetches BasePath+path and returns a 200 body as is. A problem
// response becomes an *APIError. A read_budget_exhausted answer is retried
// once after its Retry-After, unless the context's deadline cannot hold the
// wait plus another attempt as long as the first.
func (c *Client) getBytes(ctx context.Context, path string, query url.Values) ([]byte, error) {
	start := time.Now()
	body, err := c.getOnce(ctx, path, query)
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
	body, err = c.getOnce(ctx, path, query)
	if errors.As(err, &apiErr) && apiErr.Code == CodeReadBudgetExhausted {
		apiErr.Retried = true
	}
	return body, err
}

func (c *Client) getOnce(ctx context.Context, path string, query url.Values) ([]byte, error) {
	target := c.baseURL + BasePath + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, errors.Wrap(err, "build request")
	}
	req.Header.Set("Accept", "application/json")
	credential, err := c.credential.Credential(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "get credential")
	}
	if credential != "" {
		req.Header.Set("Authorization", credential)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, &TransportError{BaseURL: c.baseURL, Err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, &TransportError{BaseURL: c.baseURL, Err: err}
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
