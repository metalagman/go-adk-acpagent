package acpagent

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/metalagman/go-adk-acpagent/v3/remote"
)

// httpBridge carries the same NDJSON helper used by the local tests over
// HTTP/2. Only initialize replies synchronously. Later replies share an SSE
// stream with notifications for the corresponding session.
func httpBridge(t *testing.T, peer io.ReadWriteCloser) DialFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	stop := sync.OnceFunc(func() { cancel(); _ = peer.Close() })

	var mu sync.Mutex
	streams := make(map[string]chan string)
	events := func(scope string) chan string {
		mu.Lock()
		defer mu.Unlock()
		if streams[scope] == nil {
			streams[scope] = make(chan string, 16)
		}
		return streams[scope]
	}
	initReply := make(chan string, 1)
	pending := make(map[string]chan string)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		scanner := bufio.NewScanner(peer)
		for scanner.Scan() {
			var m struct {
				ID     json.RawMessage
				Method string
				Params struct {
					SessionID string `json:"sessionId"`
				}
			}
			if err := json.Unmarshal(scanner.Bytes(), &m); err != nil {
				t.Error(err)
				return
			}
			var dest chan string
			if m.Method != "" {
				dest = events(m.Params.SessionID)
			} else {
				mu.Lock()
				dest = pending[string(m.ID)]
				delete(pending, string(m.ID))
				mu.Unlock()
				if dest == nil {
					t.Errorf("unexpected response id %s", m.ID)
					return
				}
			}
			select {
			case dest <- scanner.Text():
			case <-ctx.Done():
				return
			}
		}
		if err := scanner.Err(); err != nil && ctx.Err() == nil {
			t.Error(err)
		}
	}()

	var writeMu sync.Mutex
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 || r.URL.Path != "/acp" || r.Header.Get("Authorization") != "Bearer test" {
			t.Error("expected an authorized HTTP/2 request to /acp")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		scope := r.Header.Get("Acp-Session-Id")
		switch r.Method {
		case http.MethodGet:
			out := events(scope)
			w.Header().Set("Content-Type", "text/event-stream")
			w.(http.Flusher).Flush()
			for {
				select {
				case line := <-out:
					if _, err := fmt.Fprintf(w, "data: %s\n\n", line); err != nil {
						return
					}
					w.(http.Flusher).Flush()
				case <-r.Context().Done():
					return
				case <-finished:
					return
				}
			}
		case http.MethodPost:
			data, err := io.ReadAll(r.Body)
			var m helperEnvelope
			if err != nil || json.Unmarshal(data, &m) != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if m.Method != "" && len(m.ID) > 0 {
				dest := events(scope)
				switch m.Method {
				case "initialize":
					dest = initReply
				case "session/new", "session/resume":
					dest = events("")
				}
				mu.Lock()
				pending[string(m.ID)] = dest
				mu.Unlock()
			}
			writeMu.Lock()
			_, err = peer.Write(append(data, '\n'))
			writeMu.Unlock()
			if err != nil {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			if m.Method != "initialize" {
				w.WriteHeader(http.StatusAccepted)
				return
			}
			select {
			case reply := <-initReply:
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Acp-Connection-Id", "test-conn")
				_, _ = io.WriteString(w, reply)
			case <-finished:
				w.WriteHeader(http.StatusBadGateway)
			case <-r.Context().Done():
			}
		case http.MethodDelete:
			stop()
			w.WriteHeader(http.StatusAccepted)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(func() { stop(); srv.Close(); <-finished })
	return remote.Endpoint{URL: srv.URL + "/acp", Client: authorizedTestClient(srv.Client())}.DialHTTP
}
