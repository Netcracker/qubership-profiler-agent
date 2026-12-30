package profilertcp

import (
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"time"

	"go.opentelemetry.io/collector/confmap"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/server"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/units"
)

// Config is the profiler_tcp extension config. apps/gateway/README.md lists
// every key with its default.
type Config struct {
	// Endpoint is the listen address.
	Endpoint string `mapstructure:"endpoint"`
	// Upstream is the collector's host:port. It is required when Mode is
	// passthrough.
	Upstream string `mapstructure:"upstream"`
	// Mode applies to a session no rule matches.
	Mode                 rules.Mode    `mapstructure:"mode"`
	ConnectTimeout       time.Duration `mapstructure:"connect_timeout"`
	HandshakeTimeout     time.Duration `mapstructure:"handshake_timeout"`
	UpstreamReplyTimeout time.Duration `mapstructure:"upstream_reply_timeout"`
	IdleTimeout          time.Duration `mapstructure:"idle_timeout"`
	UpstreamWriteTimeout time.Duration `mapstructure:"upstream_write_timeout"`
	HalfCloseTimeout     time.Duration `mapstructure:"half_close_timeout"`
	// MaxConnections is the number of sessions open at once.
	MaxConnections int `mapstructure:"max_connections"`
	// CopyBufferSize is the buffer of each passthrough copy direction.
	CopyBufferSize units.ByteSize `mapstructure:"copy_buffer_size"`
	Discard        DiscardConfig  `mapstructure:"discard"`
	// Rules apply after the rules file and before Mode.
	Rules []rules.Rule `mapstructure:"rules"`
	// RulesFile is an absolute path to a rules file, reloaded on change.
	RulesFile string `mapstructure:"rules_file"`

	_ struct{}
}

// DiscardConfig holds the stream rotation that the INIT_STREAM_V2 reply of a
// discarded session sends to the agent.
type DiscardConfig struct {
	// RotationPeriod is sent in whole milliseconds; 0 turns time-based
	// rotation off.
	RotationPeriod       time.Duration  `mapstructure:"rotation_period"`
	RequiredRotationSize units.ByteSize `mapstructure:"required_rotation_size"`

	_ struct{}
}

func createDefaultConfig() *Config {
	return &Config{
		Endpoint:             "0.0.0.0:1715",
		Mode:                 rules.Passthrough,
		ConnectTimeout:       5 * time.Second,
		HandshakeTimeout:     10 * time.Second,
		UpstreamReplyTimeout: 30 * time.Second,
		IdleTimeout:          60 * time.Second,
		UpstreamWriteTimeout: 10 * time.Minute,
		HalfCloseTimeout:     30 * time.Second,
		MaxConnections:       256,
		CopyBufferSize:       32 << 10,
		Discard:              DiscardConfig{RequiredRotationSize: units.ByteSize(server.DefaultRequiredRotationSize)},
	}
}

// Unmarshal rejects a null inline rule key, which the decoder would turn into
// an omitted key, and then decodes conf into c.
func (c *Config) Unmarshal(conf *confmap.Conf) error {
	if err := rules.CheckNulls(conf.Get("rules")); err != nil {
		return fmt.Errorf("rules: %w", err)
	}
	return conf.Unmarshal(c)
}

// Validate returns every problem in the config, joined.
func (c *Config) Validate() error {
	var errs []error
	add := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }
	if c.Endpoint == "" {
		add("endpoint must not be empty")
	}
	if c.Upstream != "" && !hostPort(c.Upstream) {
		add("upstream %q must be host:port with a port from 1 to 65535", c.Upstream)
	}
	switch c.Mode {
	case rules.Passthrough:
		if c.Upstream == "" {
			add("upstream is required when mode is passthrough")
		}
	case rules.Discard:
	default:
		add("mode %q must be passthrough or discard", c.Mode)
	}
	for _, d := range []struct {
		key string
		v   time.Duration
	}{
		{"connect_timeout", c.ConnectTimeout},
		{"handshake_timeout", c.HandshakeTimeout},
		{"upstream_reply_timeout", c.UpstreamReplyTimeout},
		{"idle_timeout", c.IdleTimeout},
		{"upstream_write_timeout", c.UpstreamWriteTimeout},
		{"half_close_timeout", c.HalfCloseTimeout},
	} {
		if d.v <= 0 {
			add("%s %s must be positive", d.key, d.v)
		}
	}
	if c.MaxConnections <= 0 {
		add("max_connections %d must be positive", c.MaxConnections)
	}
	if c.CopyBufferSize < 1<<10 {
		add("copy_buffer_size %s must be at least 1KiB", c.CopyBufferSize)
	}
	if p := c.Discard.RotationPeriod; p < 0 || p%time.Millisecond != 0 {
		add("discard.rotation_period %s must be a non-negative whole number of milliseconds", p)
	}
	if c.Discard.RequiredRotationSize <= 0 {
		add("discard.required_rotation_size %s must be positive", c.Discard.RequiredRotationSize)
	}
	if _, err := rules.Inline(c.Rules, rules.TCP); err != nil {
		add("rules: %w", err)
	}
	if c.RulesFile != "" && !filepath.IsAbs(c.RulesFile) {
		add("rules_file %q must be an absolute path", c.RulesFile)
	}
	return errors.Join(errs...)
}

func hostPort(s string) bool {
	host, port, err := net.SplitHostPort(s)
	if err != nil || host == "" {
		return false
	}
	n, err := strconv.ParseUint(port, 10, 16)
	return err == nil && n > 0
}
