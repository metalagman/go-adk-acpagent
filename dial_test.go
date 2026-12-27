package acpagent

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/metalagman/go-adk-acpagent/v3/stdio"
)

func TestNewValidatesBeforeDial(t *testing.T) {
	var missing context.Context
	dial := func(context.Context) (io.ReadWriteCloser, error) {
		t.Error("Dial called before validation")
		return nil, errors.New("unexpected Dial")
	}
	for _, tc := range []struct {
		ctx  context.Context
		name string
		dial DialFunc
	}{
		{missing, "agent", dial},
		{t.Context(), "", dial},
		{t.Context(), " \t", dial},
		{t.Context(), "agent", nil},
	} {
		if a, err := New(tc.ctx, Config{Name: tc.name, Dial: tc.dial}); err == nil || a != nil {
			t.Fatalf("invalid input accepted for name %q: %v", tc.name, err)
		}
	}
}

func TestNewRejectsNilStream(t *testing.T) {
	cfg := Config{Name: "agent", Dial: func(context.Context) (io.ReadWriteCloser, error) {
		return nil, nil
	}}
	if a, err := New(t.Context(), cfg); err == nil || a != nil {
		t.Fatal("accepted nil stream")
	}
}

func TestLazyDialRetriesOnlyOnNextCall(t *testing.T) {
	unavailable := errors.New("offline")
	cmd := stdio.Command{Args: helperCommand(t)}
	calls := 0
	dial := func(ctx context.Context) (io.ReadWriteCloser, error) {
		calls++
		if calls == 1 {
			return nil, unavailable
		}
		return cmd.Dial(ctx)
	}
	a, err := New(t.Context(), Config{Name: "agent", Dial: dial, LazyInitialization: true})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestCloser(t, a)
	if calls != 0 {
		t.Fatal("eager Dial")
	}
	if err := a.ensureInitialized(t.Context()); !errors.Is(err, unavailable) || calls != 1 || a.client != nil {
		t.Fatalf("first initialization: calls=%d err=%v", calls, err)
	}
	for range 2 {
		if err := a.ensureInitialized(t.Context()); err != nil || calls != 2 || a.client == nil {
			t.Fatalf("reusing successful retry: calls=%d err=%v", calls, err)
		}
	}
}

func TestCanceledDialClosesLateStream(t *testing.T) {
	conn, peer := net.Pipe()
	defer func() { _ = peer.Close() }()
	stream := &countedStream{Conn: conn, writing: make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dial := func(context.Context) (io.ReadWriteCloser, error) {
		cancel()
		return stream, nil
	}
	a, err := New(t.Context(), Config{Name: "agent", Dial: dial, LazyInitialization: true})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestCloser(t, a)
	if err := a.ensureInitialized(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("late result: %v", err)
	}
	if a.client != nil || stream.closes.Load() != 1 || len(stream.writing) != 0 {
		t.Fatalf("late stream: published=%t closes=%d writes=%d", a.client != nil, stream.closes.Load(), len(stream.writing))
	}
}
