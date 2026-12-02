package profilerdumps

import (
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/collector/confmap"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/units"
)

// Config is the profiler_dumps extension config. The gateway README lists
// each key with its default and the budget it sets.
type Config struct {
	Endpoint string `mapstructure:"endpoint"`
	// Upstream is the base URL of the dump store. Empty means no upstream.
	Upstream           string     `mapstructure:"upstream"`
	Mode               rules.Mode `mapstructure:"mode"`
	PathPrefix         string     `mapstructure:"path_prefix"`
	AllowedMethods     []string   `mapstructure:"allowed_methods"`
	StaticPathPrefixes []string   `mapstructure:"static_path_prefixes"`

	ConnectTimeout        time.Duration `mapstructure:"connect_timeout"`
	ReadHeaderTimeout     time.Duration `mapstructure:"read_header_timeout"`
	IdleTimeout           time.Duration `mapstructure:"idle_timeout"`
	ResponseHeaderTimeout time.Duration `mapstructure:"response_header_timeout"`
	SlotWaitTimeout       time.Duration `mapstructure:"slot_wait_timeout"`
	DrainTimeout          time.Duration `mapstructure:"drain_timeout"`

	MaxBodySize          units.ByteSize            `mapstructure:"max_body_size"`
	MaxBodySizePerType   map[string]units.ByteSize `mapstructure:"max_body_size_per_type"`
	MaxConcurrentUploads int                       `mapstructure:"max_concurrent_uploads"`

	Rules     []rules.Rule `mapstructure:"rules"`
	RulesFile string       `mapstructure:"rules_file"`

	// Forbid unkeyed literals.
	_ struct{}
}

func createDefaultConfig() *Config {
	return &Config{
		Endpoint:              "0.0.0.0:8080",
		Mode:                  rules.Passthrough,
		PathPrefix:            "/diagnostic",
		AllowedMethods:        []string{http.MethodPut, http.MethodPost, http.MethodDelete},
		StaticPathPrefixes:    []string{"/api/v1/"},
		ConnectTimeout:        5 * time.Second,
		ReadHeaderTimeout:     10 * time.Second,
		IdleTimeout:           60 * time.Second,
		ResponseHeaderTimeout: 10 * time.Minute,
		SlotWaitTimeout:       30 * time.Second,
		DrainTimeout:          30 * time.Second,
		MaxBodySize:           10 << 30,
		MaxBodySizePerType:    map[string]units.ByteSize{},
		MaxConcurrentUploads:  16,
	}
}

var uploadMethods = []string{http.MethodPut, http.MethodPost, http.MethodDelete}

// Unmarshal rejects a null inline rule key, which the decoder would turn into
// an omitted key, and then decodes conf into c.
func (c *Config) Unmarshal(conf *confmap.Conf) error {
	if err := rules.CheckNulls(conf.Get("rules")); err != nil {
		return fmt.Errorf("rules: %w", err)
	}
	return conf.Unmarshal(c)
}

// Validate checks every key and returns all problems joined into one error.
func (c *Config) Validate() error {
	var errs []error
	add := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }

	if c.Endpoint == "" {
		add("endpoint is empty")
	}
	if c.Mode != rules.Passthrough && c.Mode != rules.Discard {
		add("mode is %q; use %s or %s", c.Mode, rules.Passthrough, rules.Discard)
	}
	if c.Upstream == "" {
		if c.Mode == rules.Passthrough {
			add("upstream is required when mode is %s", rules.Passthrough)
		}
	} else if err := checkUpstream(c.Upstream); err != nil {
		errs = append(errs, err)
	}
	if !strings.HasPrefix(c.PathPrefix, "/") || c.PathPrefix != path.Clean(c.PathPrefix) || c.PathPrefix == "/" {
		add("path_prefix %q must start with /, be canonical, and have no trailing slash", c.PathPrefix)
	}
	if len(c.AllowedMethods) == 0 {
		add("allowed_methods is empty; use some of %s", strings.Join(uploadMethods, ", "))
	}
	for _, m := range c.AllowedMethods {
		if !slices.Contains(uploadMethods, m) {
			add("allowed_methods: %q is not one of %s", m, strings.Join(uploadMethods, ", "))
		}
	}
	for _, sp := range c.StaticPathPrefixes {
		switch {
		case !strings.HasPrefix(sp, "/") || !strings.HasSuffix(sp, "/") || sp != "/" && path.Clean(sp)+"/" != sp:
			add("static_path_prefixes: %q must start and end with /, and be canonical", sp)
		case strings.HasPrefix(c.PathPrefix+"/", sp) || strings.HasPrefix(sp, c.PathPrefix+"/"):
			add("static_path_prefixes: %q overlaps path_prefix %q", sp, c.PathPrefix)
		}
	}
	for _, d := range []struct {
		key string
		v   time.Duration
	}{
		{"connect_timeout", c.ConnectTimeout},
		{"read_header_timeout", c.ReadHeaderTimeout},
		{"idle_timeout", c.IdleTimeout},
		{"response_header_timeout", c.ResponseHeaderTimeout},
		{"drain_timeout", c.DrainTimeout},
	} {
		if d.v <= 0 {
			add("%s must be positive, got %s", d.key, d.v)
		}
	}
	if c.SlotWaitTimeout < 0 {
		add("slot_wait_timeout must not be negative, got %s", c.SlotWaitTimeout)
	}
	if c.MaxBodySize <= 0 {
		add("max_body_size must be positive, got %s", c.MaxBodySize)
	}
	for _, t := range slices.Sorted(maps.Keys(c.MaxBodySizePerType)) {
		if !slices.Contains(rules.DumpTypes, t) {
			add("max_body_size_per_type: dump type %q is unknown; use one of %s", t, strings.Join(rules.DumpTypes, ", "))
		} else if size := c.MaxBodySizePerType[t]; size <= 0 {
			add("max_body_size_per_type.%s must be positive, got %s", t, size)
		}
	}
	if c.MaxConcurrentUploads <= 0 {
		add("max_concurrent_uploads must be positive, got %d", c.MaxConcurrentUploads)
	}
	if _, err := rules.Inline(c.Rules, rules.Dumps); err != nil {
		add("rules: %w", err)
	}
	if c.RulesFile != "" && !filepath.IsAbs(c.RulesFile) {
		add("rules_file %q must be an absolute path", c.RulesFile)
	}
	return errors.Join(errs...)
}

// checkUpstream reports why raw is not a usable upstream URL. Its messages
// carry no part of raw, which may hold a credential in its userinfo or its
// query. The parse error is dropped for the same reason: it quotes raw.
func checkUpstream(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return errors.New("upstream is not a valid URL")
	}
	switch {
	case u.User != nil:
		return errors.New("upstream must not carry userinfo; the URL would reach the logs")
	case u.Scheme != "http" && u.Scheme != "https" || u.Hostname() == "":
		return errors.New("upstream must be an http or https URL with a host")
	case strings.ContainsAny(raw, "?#"):
		return errors.New("upstream must not carry a query or a fragment")
	}
	return nil
}

// upstreamURL returns the parsed upstream, or nil when there is none.
// Validate has checked it.
func (c *Config) upstreamURL() *url.URL {
	if c.Upstream == "" {
		return nil
	}
	u, _ := url.Parse(c.Upstream)
	return u
}
