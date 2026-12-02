package profilerdumps

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/confmap/confmaptest"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/units"
)

func TestDefaultConfig(t *testing.T) {
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	require.NoError(t, componenttest.CheckConfigStruct(cfg))
	assert.Equal(t, &Config{
		Endpoint:              "0.0.0.0:8080",
		Mode:                  rules.Passthrough,
		PathPrefix:            "/diagnostic",
		AllowedMethods:        []string{"PUT", "POST", "DELETE"},
		StaticPathPrefixes:    []string{"/api/v1/"},
		ConnectTimeout:        5 * time.Second,
		ReadHeaderTimeout:     10 * time.Second,
		IdleTimeout:           60 * time.Second,
		ResponseHeaderTimeout: 10 * time.Minute,
		SlotWaitTimeout:       30 * time.Second,
		DrainTimeout:          30 * time.Second,
		MaxBodySize:           10 * (1 << 30),
		MaxBodySizePerType:    map[string]units.ByteSize{},
		MaxConcurrentUploads:  16,
	}, cfg)
	assert.EqualError(t, cfg.Validate(), "upstream is required when mode is passthrough")
}

func load(t *testing.T, id string) (*Config, error) {
	t.Helper()
	cm, err := confmaptest.LoadConf(filepath.Join("testdata", "config.yaml"))
	require.NoError(t, err)
	sub, err := cm.Sub(id)
	require.NoError(t, err)
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	return cfg, sub.Unmarshal(cfg)
}

func TestConfigFromTestdata(t *testing.T) {
	cfg, err := load(t, "profiler_dumps")
	require.NoError(t, err)
	assert.Equal(t, NewFactory().CreateDefaultConfig(), cfg)

	cfg, err = load(t, "profiler_dumps/custom")
	require.NoError(t, err)
	require.NoError(t, cfg.Validate())
	ns, pod := "load-test-*", "billing-*"
	assert.Equal(t, &Config{
		Endpoint:              "127.0.0.1:9080",
		Upstream:              "https://dumps-collector.profiler.svc.cluster.local.:8080/store",
		Mode:                  rules.Discard,
		PathPrefix:            "/uploads",
		AllowedMethods:        []string{"PUT"},
		StaticPathPrefixes:    []string{},
		ConnectTimeout:        2 * time.Second,
		ReadHeaderTimeout:     3 * time.Second,
		IdleTimeout:           2 * time.Minute,
		ResponseHeaderTimeout: 20 * time.Minute,
		SlotWaitTimeout:       0,
		DrainTimeout:          45 * time.Second,
		MaxBodySize:           4 << 30,
		MaxBodySizePerType:    map[string]units.ByteSize{"hprof": 20 << 30, "td": 64 << 20},
		MaxConcurrentUploads:  4,
		Rules: []rules.Rule{
			{Match: rules.Match{Namespace: &ns, DumpType: []string{"hprof"}}, Mode: rules.Discard},
			{Match: rules.Match{Pod: &pod}, Mode: rules.Passthrough},
		},
		RulesFile: "/etc/gateway/rules/rules.yaml",
	}, cfg)

	_, err = load(t, "profiler_dumps/unknown_key")
	assert.ErrorContains(t, err, "max_upload_size")
	_, err = load(t, "profiler_dumps/si_size")
	assert.ErrorContains(t, err, `size "10GB" is ambiguous: write 10GiB`)
}

func TestValidateNamesEachInvalidValue(t *testing.T) {
	svc := "api"
	tests := []struct {
		name   string
		modify func(*Config)
		want   string
	}{
		{"empty endpoint", func(c *Config) { c.Endpoint = "" }, "endpoint is empty"},
		{"unknown mode", func(c *Config) { c.Mode = "drop" }, `mode is "drop"; use passthrough or discard`},
		{"passthrough without upstream", func(c *Config) { c.Upstream = "" },
			"upstream is required when mode is passthrough"},
		{"unparsable upstream", func(c *Config) { c.Upstream = "http://dumps:80%zz" },
			"upstream is not a valid URL"},
		{"upstream with userinfo", func(c *Config) { c.Upstream = "http://user:secret@dumps:8080" },
			"upstream must not carry userinfo; the URL would reach the logs"},
		{"upstream with another scheme", func(c *Config) { c.Upstream = "ftp://dumps" },
			"upstream must be an http or https URL with a host"},
		{"upstream without a host", func(c *Config) { c.Upstream = "http:///store" },
			"upstream must be an http or https URL with a host"},
		{"upstream with an empty host name", func(c *Config) { c.Upstream = "http://:8080" },
			"upstream must be an http or https URL with a host"},
		{"upstream with a query", func(c *Config) { c.Upstream = "http://dumps/store?a=b" },
			"upstream must not carry a query or a fragment"},
		{"upstream with a fragment", func(c *Config) { c.Upstream = "http://dumps/store#top" },
			"upstream must not carry a query or a fragment"},
		{"relative path_prefix", func(c *Config) { c.PathPrefix = "diagnostic" },
			`path_prefix "diagnostic" must start with /, be canonical, and have no trailing slash`},
		{"path_prefix with a trailing slash", func(c *Config) { c.PathPrefix = "/diagnostic/" },
			`path_prefix "/diagnostic/" must start with /, be canonical, and have no trailing slash`},
		{"non-canonical path_prefix", func(c *Config) { c.PathPrefix = "/a/../diagnostic" },
			`path_prefix "/a/../diagnostic" must start with /, be canonical, and have no trailing slash`},
		{"root path_prefix", func(c *Config) { c.PathPrefix = "/" },
			`path_prefix "/" must start with /, be canonical, and have no trailing slash`},
		{"no allowed_methods", func(c *Config) { c.AllowedMethods = nil },
			"allowed_methods is empty; use some of PUT, POST, DELETE"},
		{"GET in allowed_methods", func(c *Config) { c.AllowedMethods = []string{"PUT", "GET"} },
			`allowed_methods: "GET" is not one of PUT, POST, DELETE`},
		{"static prefix without a trailing slash", func(c *Config) { c.StaticPathPrefixes = []string{"/api/v1"} },
			`static_path_prefixes: "/api/v1" must start and end with /, and be canonical`},
		{"relative static prefix", func(c *Config) { c.StaticPathPrefixes = []string{"api/v1/"} },
			`static_path_prefixes: "api/v1/" must start and end with /, and be canonical`},
		{"non-canonical static prefix", func(c *Config) { c.StaticPathPrefixes = []string{"/api//v1/"} },
			`static_path_prefixes: "/api//v1/" must start and end with /, and be canonical`},
		{"root static prefix", func(c *Config) { c.StaticPathPrefixes = []string{"/"} },
			`static_path_prefixes: "/" overlaps path_prefix "/diagnostic"`},
		{"static prefix equal to path_prefix", func(c *Config) { c.StaticPathPrefixes = []string{"/diagnostic/"} },
			`static_path_prefixes: "/diagnostic/" overlaps path_prefix "/diagnostic"`},
		{"static prefix under path_prefix", func(c *Config) { c.StaticPathPrefixes = []string{"/diagnostic/x/"} },
			`static_path_prefixes: "/diagnostic/x/" overlaps path_prefix "/diagnostic"`},
		{"zero connect_timeout", func(c *Config) { c.ConnectTimeout = 0 }, "connect_timeout must be positive, got 0s"},
		{"zero read_header_timeout", func(c *Config) { c.ReadHeaderTimeout = 0 },
			"read_header_timeout must be positive, got 0s"},
		{"negative idle_timeout", func(c *Config) { c.IdleTimeout = -time.Second },
			"idle_timeout must be positive, got -1s"},
		{"zero response_header_timeout", func(c *Config) { c.ResponseHeaderTimeout = 0 },
			"response_header_timeout must be positive, got 0s"},
		{"zero drain_timeout", func(c *Config) { c.DrainTimeout = 0 }, "drain_timeout must be positive, got 0s"},
		{"negative slot_wait_timeout", func(c *Config) { c.SlotWaitTimeout = -time.Second },
			"slot_wait_timeout must not be negative, got -1s"},
		{"zero max_body_size", func(c *Config) { c.MaxBodySize = 0 }, "max_body_size must be positive, got 0B"},
		{"unknown dump type cap", func(c *Config) { c.MaxBodySizePerType = map[string]units.ByteSize{"heap": 1} },
			`max_body_size_per_type: dump type "heap" is unknown; use one of hprof, td, gc, other`},
		{"zero dump type cap", func(c *Config) { c.MaxBodySizePerType = map[string]units.ByteSize{"td": 0} },
			"max_body_size_per_type.td must be positive, got 0B"},
		{"zero max_concurrent_uploads", func(c *Config) { c.MaxConcurrentUploads = 0 },
			"max_concurrent_uploads must be positive, got 0"},
		{"invalid inline rule", func(c *Config) { c.Rules = []rules.Rule{{Mode: "drop"}} },
			`rules: rule 1: mode is "drop"; use passthrough or discard`},
		{"inline rule with a tcp key", func(c *Config) {
			c.Rules = []rules.Rule{{Match: rules.Match{Service: &svc}, Mode: rules.Discard}}
		}, "rules: rule 1: the dumps surface does not evaluate all of its keys"},
		{"relative rules_file", func(c *Config) { c.RulesFile = "rules.yaml" },
			`rules_file "rules.yaml" must be an absolute path`},
		{"every error joined", func(c *Config) {
			c.Endpoint = ""
			c.MaxBodySizePerType = map[string]units.ByteSize{"td": 0, "gc": 0}
			c.MaxConcurrentUploads = 0
		}, "endpoint is empty\nmax_body_size_per_type.gc must be positive, got 0B\n" +
			"max_body_size_per_type.td must be positive, got 0B\nmax_concurrent_uploads must be positive, got 0"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := createDefaultConfig()
			cfg.Upstream = "http://dumps:8080"
			tt.modify(cfg)
			assert.EqualError(t, cfg.Validate(), tt.want)
		})
	}
}

func TestValidateAcceptsADiscardOnlySurface(t *testing.T) {
	cfg := createDefaultConfig()
	cfg.Mode = rules.Discard
	cfg.StaticPathPrefixes = nil
	cfg.Rules = []rules.Rule{{Mode: rules.Passthrough}}
	assert.NoError(t, cfg.Validate(), "a passthrough rule without an upstream discards")
}

func TestNullInlineRuleKeysAreRejected(t *testing.T) {
	for id, want := range map[string]string{
		"null_namespace": "rules: rule 1: namespace has no value; set one or remove the key",
		"null_match":     "rules: rule 1: match has no value; set one or remove the key",
		"null_mode":      "rules: rule 1: mode has no value; set one or remove the key",
	} {
		_, err := load(t, "profiler_dumps/"+id)
		assert.ErrorContains(t, err, want, id)
	}
	for id, ns := range map[string]*string{"empty_match": nil, "empty_namespace": ptr("")} {
		cfg, err := load(t, "profiler_dumps/"+id)
		require.NoError(t, err, id)
		assert.Equal(t, []rules.Rule{{Match: rules.Match{Namespace: ns}, Mode: rules.Discard}}, cfg.Rules, id)
	}
}

func ptr[T any](v T) *T { return &v }
