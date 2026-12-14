package model

import (
	"context"
	"fmt"
)

// Handshake is the payload of the GET_PROTOCOL_VERSION_V2 command that opens
// every agent connection.
type Handshake struct {
	ClientVersion           uint64
	Pod, Service, Namespace string
}

// HandshakeReader reads the handshake fields. io.TcpReader implements it; the
// interface exists because io imports this package.
type HandshakeReader interface {
	ReadFixedByte(ctx context.Context) (byte, error)
	ReadFixedLong(ctx context.Context) (uint64, error)
	ReadFixedString(ctx context.Context) (string, error)
}

// ReadHandshake reads the first command of a connection, which must be
// GET_PROTOCOL_VERSION_V2, and its client version, pod, service, and
// namespace. Any other first byte, including the legacy
// GET_PROTOCOL_VERSION, is an error.
func ReadHandshake(ctx context.Context, r HandshakeReader) (h Handshake, err error) {
	op, err := r.ReadFixedByte(ctx)
	if err != nil {
		return h, err
	}
	if Command(op) != COMMAND_GET_PROTOCOL_VERSION_V2 {
		return h, fmt.Errorf("first command %02X is not GET_PROTOCOL_VERSION_V2", op)
	}
	if h.ClientVersion, err = r.ReadFixedLong(ctx); err != nil {
		return h, err
	}
	if h.Pod, err = r.ReadFixedString(ctx); err != nil {
		return h, err
	}
	if h.Service, err = r.ReadFixedString(ctx); err != nil {
		return h, err
	}
	h.Namespace, err = r.ReadFixedString(ctx)
	return h, err
}
