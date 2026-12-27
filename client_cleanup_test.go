package acpagent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	acp "github.com/coder/acp-go-sdk"
)

type countedStream struct {
	net.Conn
	writing  chan struct{}
	closes   atomic.Int32
	closeErr error
}

func (s *countedStream) Write(p []byte) (int, error) {
	select {
	case s.writing <- struct{}{}:
	default:
	}
	return s.Conn.Write(p)
}

func (s *countedStream) Close() error {
	s.closes.Add(1)
	return errors.Join(s.Conn.Close(), s.closeErr)
}

func newPipeClient(t *testing.T, ctx context.Context, closeErr error) (*Client, *countedStream, net.Conn) {
	t.Helper()
	conn, peer := net.Pipe()
	t.Cleanup(func() { _ = peer.Close() })
	stream := &countedStream{Conn: conn, writing: make(chan struct{}, 1), closeErr: closeErr}
	client, err := NewClient(ctx, stream, ClientConfig{})
	if err != nil {
		_ = conn.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client, stream, peer
}

func TestClientCloseConcurrent(t *testing.T) {
	t.Parallel()
	want := errors.New("stream cleanup failure")
	client, stream, _ := newPipeClient(t, t.Context(), want)
	results := make(chan error, 16)
	for range cap(results) {
		go func() { results <- client.Close() }()
	}
	timeout := time.After(3 * time.Second)
	for range cap(results) {
		select {
		case err := <-results:
			if !errors.Is(err, want) {
				t.Fatalf("Close() = %v, want %v", err, want)
			}
		case <-timeout:
			t.Fatal("concurrent Close stalled")
		}
	}
	if !errors.Is(client.Close(), want) || stream.closes.Load() != 1 {
		t.Fatalf("repeated Close lost the error or closed stream %d times", stream.closes.Load())
	}
}

func TestClientCancelUnblocksInitialize(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client, stream, _ := newPipeClient(t, ctx, nil)
	result := make(chan error, 1)
	go func() {
		_, err := client.Initialize(t.Context())
		result <- err
	}()
	// The peer never reads, so the first write blocks while the SDK is reading.
	select {
	case <-stream.writing:
	case <-time.After(3 * time.Second):
		t.Fatal("initialize did not start")
	}
	cancel()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("initialize succeeded without a response")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cancel did not unblock initialize")
	}
	select {
	case <-client.dispatchDone:
	case <-time.After(3 * time.Second):
		t.Fatal("cancel did not stop the dispatcher")
	}
	_ = client.Close()
	if got := stream.closes.Load(); got != 1 {
		t.Fatalf("stream closed %d times", got)
	}
}

func TestClientPeerEOF(t *testing.T) {
	t.Parallel()
	client, stream, peer := newPipeClient(t, t.Context(), nil)
	if err := peer.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-client.closed:
	case <-time.After(3 * time.Second):
		t.Fatal("client did not observe EOF")
	}
	if !errors.Is(client.closeErr, io.EOF) {
		t.Fatalf("closeErr = %v, want EOF", client.closeErr)
	}
	if err := client.Close(); err != nil || stream.closes.Load() != 1 {
		t.Fatalf("Close() after EOF = %v, stream closed %d times", err, stream.closes.Load())
	}
}

type finalReplyStream struct {
	net.Conn
}

func (s finalReplyStream) Read(buf []byte) (int, error) {
	n, err := s.Conn.Read(buf)
	if n > 0 {
		return n, io.EOF
	}
	return n, err
}

func TestClientReceivesResponseWithEOF(t *testing.T) {
	conn, peer := net.Pipe()
	defer func() { _ = peer.Close() }()
	c, err := NewClient(t.Context(), finalReplyStream{conn}, ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestCloser(t, c)
	go func() {
		defer func() { _ = peer.Close() }()
		var msg struct{ ID json.RawMessage }
		if json.NewDecoder(peer).Decode(&msg) != nil {
			return
		}
		reply, _ := json.Marshal(map[string]any{"id": msg.ID, "jsonrpc": "2.0", "result": acp.InitializeResponse{ProtocolVersion: acp.ProtocolVersionNumber}})
		_, _ = peer.Write(append(reply, '\n'))
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if _, err := c.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
}

type brokenStream struct{ net.Conn }

func (brokenStream) Write([]byte) (int, error) { return 0, nil }
func TestClientShortWriteClosesReader(t *testing.T) {
	conn, peer := net.Pipe()
	defer func() { _ = peer.Close() }()
	c, err := NewClient(t.Context(), brokenStream{conn}, ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Initialize(t.Context()); err == nil {
		t.Fatal("short write succeeded")
	}
	select {
	case <-c.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("reader still blocked")
	}
	if !errors.Is(c.Close(), io.ErrShortWrite) {
		t.Fatal("lost write error")
	}
}

type delayedWriteStream struct {
	net.Conn
	release chan struct{}
}

func (s delayedWriteStream) Write(p []byte) (int, error) {
	n, err := s.Conn.Write(p)
	<-s.release
	return n, err
}

func TestClientEOFAfterReplyBeforeWriteReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, peer := net.Pipe()
		release := make(chan struct{})
		c, err := NewClient(t.Context(), delayedWriteStream{conn, release}, ClientConfig{})
		if err != nil {
			t.Fatal(err)
		}
		defer closeTestCloser(t, c)
		done := make(chan error, 1)
		go func() {
			_, err := c.Initialize(t.Context())
			done <- err
		}()
		var request struct{ ID json.RawMessage }
		if err := json.NewDecoder(peer).Decode(&request); err != nil {
			t.Fatal(err)
		}
		if err := json.NewEncoder(peer).Encode(map[string]any{
			"jsonrpc": "2.0", "id": request.ID,
			"result": acp.InitializeResponse{ProtocolVersion: acp.ProtocolVersionNumber},
		}); err != nil {
			t.Fatal(err)
		}
		_ = peer.Close()
		synctest.Wait()
		// Advance virtual time past the old EOF grace period.
		time.Sleep(time.Second)
		synctest.Wait()
		select {
		case <-c.conn.Done():
			t.Error("SDK observed EOF before the caller consumed the response")
		default:
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatalf("final response lost: %v", err)
		}
	})
}

func TestClientEOFDoesNotWaitForMissingReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, peer := newPipeClient(t, t.Context(), nil)
		result := make(chan error, 1)
		go func() {
			_, err := c.Initialize(t.Context())
			result <- err
		}()
		if err := json.NewDecoder(peer).Decode(new(json.RawMessage)); err != nil {
			t.Fatal(err)
		}
		_ = peer.Close()
		synctest.Wait()
		select {
		case err := <-result:
			if err == nil {
				t.Fatal("initialize succeeded without a response")
			}
		default:
			t.Fatal("EOF did not release the unanswered request")
		}
	})
}

func TestClientRejectedRequestReleasesNextCall(t *testing.T) {
	c, _, _ := newPipeClient(t, t.Context(), nil)
	// The SDK can't encode a function and returns before writing a request.
	if _, err := c.NewSessionWithMeta(t.Context(), "/work", nil, map[string]any{"invalid": func() {}}); err == nil {
		t.Fatal("invalid metadata accepted")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Initialize(t.Context()); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("initialize after Close: %v", err)
	}
}
