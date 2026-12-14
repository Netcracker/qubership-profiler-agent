// Command profiler reads the Qubership profiler backend for coding agents and
// people at a terminal: list services, find calls, and explain a call. It is
// a thin front end over libs/insight, which a later MCP server is meant to
// share.
package main

import (
	"context"
	"os"

	"github.com/Netcracker/qubership-profiler-backend/tools/profiler-cli/cmd"
)

func main() {
	os.Exit(cmd.Run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}
