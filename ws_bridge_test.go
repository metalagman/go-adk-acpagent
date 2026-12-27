package acpagent

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/coder/websocket"
	"github.com/metalagman/go-adk-acpagent/v3/remote"
)

type testBearer struct{ http.RoundTripper }

func (b testBearer) RoundTrip(r *http.Request) (*http.Response, error) {
	req := r.Clone(r.Context())
	req.Header.Set("Authorization", "Bearer test")
	return b.RoundTripper.RoundTrip(req)
}

func authorizedTestClient(base *http.Client) *http.Client {
	c := *base
	c.Transport = testBearer{base.Transport}
	return &c
}

func wsBridge(t *testing.T, peer io.ReadWriteCloser) DialFunc {
	t.Helper()
	life, cancel := context.WithCancel(t.Context())
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/acp" || r.Header.Get("Authorization") != "Bearer test" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Acp-Connection-Id", "test-conn")
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer cancel()
		defer func() { _ = conn.CloseNow(); _ = peer.Close() }()
		go func() {
			defer cancel()
			scanner := bufio.NewScanner(peer)
			for scanner.Scan() {
				if err := conn.Write(life, websocket.MessageText, scanner.Bytes()); err != nil {
					return
				}
			}
		}()
		for {
			_, data, err := conn.Read(life)
			if err != nil {
				return
			}
			if _, err := peer.Write(append(data, '\n')); err != nil {
				return
			}
		}
	}))
	t.Cleanup(func() { cancel(); _ = peer.Close(); srv.Close() })
	return remote.Endpoint{URL: srv.URL + "/acp", Client: authorizedTestClient(srv.Client())}.DialWebSocket
}
