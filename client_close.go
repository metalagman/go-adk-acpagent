package acpagent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
)

func closeClientAfterError(client *Client, err error, closeMsg string) error {
	if closeErr := client.Close(); closeErr != nil {
		return errors.Join(err, fmt.Errorf("%s: %w", closeMsg, closeErr))
	}
	return err
}

// Close closes the owned stream exactly once and unblocks pending operations.
// Repeated and concurrent calls return the same result.
func (c *Client) Close() error { return c.shutdown(io.EOF) }

func (c *Client) shutdown(cause error) error {
	c.shutdownOnce.Do(func() {
		c.closing.Store(true)
		err := c.stream.Close()
		c.failAll(cause)
		c.shutdownErr = errors.Join(c.finalizeCloseErr(), err)
	})
	return c.shutdownErr
}

func (c *Client) watch(ctx context.Context) {
	select {
	case <-ctx.Done():
		_ = c.Close()
	case <-c.conn.Done():
		_ = c.shutdown(c.calls.cause())
	case <-c.closed:
	}
}

func (c *Client) finalizeCloseErr() error {
	if c.closeErr != nil && !errors.Is(c.closeErr, io.EOF) {
		return fmt.Errorf("acp client close: %w", c.closeErr)
	}
	return nil
}

// The SDK can discard a queued response when its reader sees EOF. Track only
// the requests that actually got a complete response. Waiting for all pending
// RPCs here would deadlock calls that depend on EOF to report disconnect.
type pendingCalls struct {
	start    sync.Mutex
	mu       sync.Mutex
	starting *pendingCall
	sent     map[string]*pendingCall
	terminal error
}

type pendingCall struct {
	id      string
	replied bool
	drained chan struct{}
}

func callRPC[Q, R any](c *Client, ctx context.Context, send func(context.Context, Q) (R, error), req Q) (R, error) {
	p := &c.calls
	// The SDK assigns the request id inside send. Serialize only until the
	// request reaches the writer, before any potentially blocking I/O.
	p.start.Lock()
	p.mu.Lock()
	if p.terminal != nil || c.closing.Load() {
		p.mu.Unlock()
		p.start.Unlock()
		var zero R
		return zero, ErrClientClosed
	}
	call := &pendingCall{}
	p.starting = call
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.starting == call {
			// The SDK rejected the request before writing it.
			p.starting = nil
			p.start.Unlock()
			return
		}
		delete(p.sent, call.id)
		if call.drained != nil {
			close(call.drained)
		}
	}()
	return send(ctx, req)
}

func (p *pendingCalls) request(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.starting == nil {
		return
	}
	if p.sent == nil {
		p.sent = make(map[string]*pendingCall)
	}
	p.starting.id = id
	p.sent[id] = p.starting
	p.starting = nil
	p.start.Unlock()
}

func (p *pendingCalls) response(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if call := p.sent[id]; call != nil {
		call.replied = true
	}
}

func (p *pendingCalls) cause() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.terminal == nil {
		return io.EOF
	}
	return p.terminal
}

type streamReader struct {
	client   *Client
	terminal error
}

func (r *streamReader) Read(buf []byte) (int, error) {
	c := r.client
	if r.terminal == nil {
		n, err := c.stream.Read(buf)
		r.terminal = err
		// Let the scanner consume n>0 bytes, even when Read also reports EOF.
		if n > 0 || err == nil {
			return n, nil
		}
	}
	p := &c.calls
	p.mu.Lock()
	p.terminal = r.terminal
	var waiting []chan struct{}
	for _, call := range p.sent {
		if call.replied {
			call.drained = make(chan struct{})
			waiting = append(waiting, call.drained)
		}
	}
	p.mu.Unlock()
	for _, drained := range waiting {
		select {
		case <-drained:
		case <-c.closed:
			return 0, r.terminal
		}
	}
	return 0, r.terminal
}

type streamWriter struct{ client *Client }

func (w streamWriter) Write(buf []byte) (int, error) {
	n, err := w.client.stream.Write(buf)
	if err == nil && n != len(buf) {
		err = io.ErrShortWrite
	}
	if err != nil {
		go func() { _ = w.client.shutdown(err) }()
	}
	return n, err
}
