// Package server serves agent connections for the collector and the gateway.
// Start accepts connections, and ServeConn serves one connection accepted
// elsewhere and returns when it ends. Stop closes the listener and every served
// connection, and returns after each handler, PodDisconnected included, has
// finished, so no listener or logger call follows it. The full lifecycle table
// is in docs/design/06-wire-protocol-server.md §6.1.
package server

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/log"
)

type (
	Service struct {
		Opts     ConnectionOpts
		listener Listener

		mu      sync.Mutex
		tcp     net.Listener
		stopped bool
		active  map[*ConnectionHandler]struct{}
		conns   sync.WaitGroup
	}
)

func PrepareServer(ctx context.Context, opts ConnectionOpts, listener Listener) (sc *Service) {
	if opts.Logger == nil {
		opts.Logger = log.Stdout
	}
	return &Service{
		Opts:     opts,
		listener: listener,
	}
}

// Start listen to incoming connection (call this method in separated goroutine!)
func (ss *Service) Start(ctx context.Context) (err error) {
	var l net.Listener
	l, err = net.Listen("tcp4", fmt.Sprintf(":%d", ss.Opts.ProtocolPort))
	if err != nil {
		fmt.Println(err)
		return err
	}
	ss.mu.Lock()
	if ss.stopped {
		ss.mu.Unlock()
		return l.Close()
	}
	ss.tcp = l
	ss.mu.Unlock()
	defer func() { _ = l.Close() }()

	for {
		c, e := l.Accept()
		if e != nil {
			ss.mu.Lock()
			stopped := ss.stopped
			ss.mu.Unlock()
			if stopped {
				return nil // Stop closed the listener; not a failure
			}
			fmt.Println(e)
			return e
		}
		go ss.serve(ctx, c)
	}
}

// ServeConn serves one agent connection accepted elsewhere and returns when
// the connection ends. It needs PrepareServer only, not Start. c must deliver
// the agent's stream from its first byte. ServeConn owns c and closes it
// before it returns; after Stop it closes c at once. Canceling ctx does not
// interrupt socket I/O: close c or call Stop to end the session.
func (ss *Service) ServeConn(ctx context.Context, c net.Conn) {
	ss.serve(ctx, c)
}

// serve registers the connection under the lock, so Stop either sees it in
// active or makes serve close it, and then runs the handler.
func (ss *Service) serve(ctx context.Context, c net.Conn) {
	ss.mu.Lock()
	if ss.stopped {
		ss.mu.Unlock()
		_ = c.Close()
		return
	}
	sc := ss.prepareConnectionHandler(ctx, c)
	if ss.active == nil {
		ss.active = map[*ConnectionHandler]struct{}{}
	}
	ss.active[sc] = struct{}{}
	ss.conns.Add(1)
	ss.mu.Unlock()

	defer func() {
		ss.mu.Lock()
		delete(ss.active, sc)
		ss.mu.Unlock()
		ss.conns.Done()
	}()
	sc.Handle()
}

// Stop closes the TCP listener so Start returns, closes every active agent
// connection, and waits for their teardown (including PodDisconnected), so
// the caller can safely release the resources the listener writes to. The
// connections are closed, not drained: an idle agent would otherwise hold
// Stop until its read deadline (tens of seconds), blowing the 03 §5.4
// shutdown budget — the agent treats the abrupt close like a crash and
// reconnects to another replica as a fresh pod-restart (03 §5.2).
func (ss *Service) Stop() {
	ss.mu.Lock()
	ss.stopped = true
	if ss.tcp != nil {
		_ = ss.tcp.Close()
	}
	active := make([]*ConnectionHandler, 0, len(ss.active))
	for sc := range ss.active {
		active = append(active, sc)
	}
	ss.mu.Unlock()
	for _, sc := range active {
		_ = sc.Close()
	}
	ss.conns.Wait()
}

// Addr reports the bound listener address, nil before Start binds it; tests
// dial it when the configured port is 0.
func (ss *Service) Addr() net.Addr {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.tcp == nil {
		return nil
	}
	return ss.tcp.Addr()
}

// prepareConnectionHandler stamps the pod-restart time when serving starts:
// at TCP accept for Start, at hand-off for ServeConn.
func (ss *Service) prepareConnectionHandler(ctx context.Context, c net.Conn) (sc *ConnectionHandler) {
	return &ConnectionHandler{
		ctx:        ctx,
		closeCtx:   ctx,
		listener:   ss.listener,
		conn:       c,
		opts:       ss.Opts,
		acceptedAt: time.Now(),
	}
}
