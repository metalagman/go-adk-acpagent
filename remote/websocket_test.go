package remote

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestWebSocketRoundTrip(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	peers := make(chan *websocket.Conn, 1)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		want := "Bearer first"
		if cookie, err := r.Cookie("affinity"); err == nil && cookie.Value == "node" {
			want = "Bearer second"
		}
		if r.Method != http.MethodGet || r.URL.Path != "/acp" || r.Header.Get("Authorization") != want {
			t.Errorf("wrong Upgrade request, credentials or affinity")
		}
		http.SetCookie(w, &http.Cookie{Name: "affinity", Value: "node", Secure: true, Path: "/"})
		w.Header().Set("Acp-Connection-Id", "conn")
		peer, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		peers <- peer
	}))
	defer srv.Close()
	tr := &endpointAuthTransport{base: srv.Client().Transport, token: "first"}
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	ep := Endpoint{URL: srv.URL + "/acp", Client: &http.Client{Transport: tr, Jar: jar}}
	dial := func() (io.ReadWriteCloser, *websocket.Conn) {
		t.Helper()
		start, stop := context.WithCancel(ctx)
		stream, err := ep.DialWebSocket(start)
		stop()
		if err != nil {
			t.Fatal(err)
		}
		select {
		case peer := <-peers:
			t.Cleanup(func() { _ = peer.CloseNow(); _ = stream.Close() })
			return stream, peer
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return nil, nil
		}
	}
	stream, peer := dial()
	const initMsg = `{"jsonrpc":"2.0","id":1,"method":"initialize"}`
	const newMsg = `{"jsonrpc":"2.0","id":2,"method":"session/new"}`
	for _, part := range []string{initMsg[:4], initMsg[4:] + "\n" + newMsg + "\n"} {
		if _, err := io.WriteString(stream, part); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []string{initMsg, newMsg} {
		typ, data, err := peer.Read(ctx)
		if err != nil || typ != websocket.MessageText || string(data) != want {
			t.Fatalf("message = %d %q, %v", typ, data, err)
		}
	}
	if err := peer.Write(ctx, websocket.MessageBinary, []byte{0xff}); err != nil {
		t.Fatal(err)
	}
	if err := peer.Write(ctx, websocket.MessageText, []byte("["+newMsg+"]")); err != nil {
		t.Fatal(err)
	}
	w, err := peer.Writer(ctx, websocket.MessageText)
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range []string{"{\n" + strings.Repeat(" ", 16384), `"jsonrpc":"2.0","id":1,"result":{} }`} {
		if _, err := io.WriteString(w, part); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	go func() {
		typ, data, err := peer.Read(ctx)
		var reply struct {
			ID    json.RawMessage
			Error struct{ Code int }
		}
		if err != nil || typ != websocket.MessageText || json.Unmarshal(data, &reply) != nil || string(reply.ID) != "null" || reply.Error.Code != -32600 {
			t.Errorf("batch rejection = %s, %v", data, err)
		}
		_ = peer.Close(websocket.StatusNormalClosure, "")
	}()
	got, err := io.ReadAll(stream)
	if err != nil || string(got) != `{"jsonrpc":"2.0","id":1,"result":{}}`+"\n" {
		t.Fatalf("last response = %q, %v", got, err)
	}

	tr.token = "second"
	stream2, peer2 := dial()
	peer2.CloseRead(ctx)
	stopped := make(chan error, 1)
	go func() { _, err := stream2.Read(make([]byte, 1)); stopped <- err }()
	if err := stream2.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-stopped:
		if err == nil {
			t.Error("blocked reader returned no error")
		}
	case <-ctx.Done():
		t.Fatal("Close did not unblock Read")
	}
}

func TestWebSocketRejected(t *testing.T) {
	t.Parallel()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/missing":
			// A valid upgrade without Acp-Connection-Id must be rejected.
			peer, err := websocket.Accept(w, r, nil)
			if err == nil {
				_ = peer.CloseNow()
			}
		case "/stall":
			<-r.Context().Done()
		default:
			code, _ := strconv.Atoi(r.URL.Path[1:])
			http.Error(w, "secret", code)
		}
	}))
	defer srv.Close()
	ep := Endpoint{Client: srv.Client()}
	for _, path := range []string{"/401", "/403", "/missing"} {
		ep.URL = srv.URL + path + "?token=secret"
		c, err := ep.DialWebSocket(t.Context())
		if c != nil {
			_ = c.Close()
			t.Fatalf("%s connected", path)
		}
		if err == nil || strings.Contains(err.Error(), "secret") {
			t.Errorf("%s: expected redacted error", path)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	ep.URL = srv.URL + "/stall"
	if _, err := ep.DialWebSocket(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("timeout = %v", err)
	}
}
