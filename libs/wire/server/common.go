package server

import (
	"errors"
	"time"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/io"
	"github.com/Netcracker/qubership-profiler-agent/libs/wire/log"
	model "github.com/Netcracker/qubership-profiler-agent/libs/wire/protocol"
)

const (
	// ProtocolVersion is the reply to the agent's GET_PROTOCOL_VERSION_V2
	// handshake. It MUST be PROTOCOL_VERSION_V2: replying V3 switches the agent
	// to the posDictionary stream the collector cannot demux
	// (06-wire-protocol-server.md §3).
	ProtocolVersion = model.PROTOCOL_VERSION_V2

	// DefaultRequiredRotationSize is the segment size the collector asks the
	// agent to rotate its stream files at, when ConnectionOpts leaves it unset
	// (06-wire-protocol-server.md §4; PROFILER_SEGMENT_ROTATION_SIZE default).
	DefaultRequiredRotationSize uint64 = 4 * 1024 * 1024

	// FlushCheckInterval bounds how long a buffered RCV_DATA ack may wait before
	// the collector flushes it on its own cadence, matching the agent's
	// FLUSH_CHECK_INTERVAL_MILLIS = 500 (06-wire-protocol-server.md §5). The
	// agent drains every pending ack synchronously before it rotates a stream
	// (INIT_STREAM_V2), so a buffered ack that no command flushes would otherwise
	// stall the rotation until the agent's 30 s ack-read timeout fires and it
	// reconnects with a full dictionary resend.
	FlushCheckInterval = 500 * time.Millisecond
)

// DefaultAgentTimeout holds the agent-socket deadlines of the collector. The
// read timeout exceeds the agent's keep-alive cadence, so an idle but healthy
// connection is not dropped. The server applies ReadTimeout to every read and
// WriteTimeout to every write. ConnectTimeout and SessionTimeout stay in the
// set for callers that dial with it, such as the emulator's ConnectionOpts.
var DefaultAgentTimeout = io.TcpTimeout{
	ConnectTimeout: 10 * time.Second,
	SessionTimeout: 60 * time.Second,
	ReadTimeout:    40 * time.Second,
	WriteTimeout:   2 * time.Second,
}

// errAgentClosed is returned when the agent sends COMMAND_CLOSE, so the
// handler loop stops without logging it as a failure.
var errAgentClosed = errors.New("agent requested close")

type (
	ConnectionOpts struct {
		ProtocolPort int
		Timeout      io.TcpTimeout
		// RotationPeriod and RequiredRotationSize are echoed to the agent in the
		// INIT_STREAM_V2 reply (06 §4). A zero RequiredRotationSize falls back to
		// DefaultRequiredRotationSize.
		RotationPeriod       uint64
		RequiredRotationSize uint64
		// Logger receives the server's log records. A nil Logger selects
		// log.Stdout, which filters by the level stored in the context.
		Logger log.Logger
	}
)
