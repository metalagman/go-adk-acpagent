package remote

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHTTPRestore(t *testing.T) {
	for _, method := range []string{"session/load", "session/resume", "unknown", "cancel"} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			var subscribed atomic.Bool
			release := make(chan struct{})
			stream, lines, _ := openHTTPTest(t, true, func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get(connectionHeader) == "" {
					w.Header().Set(connectionHeader, "conn")
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, httpInitReply)
					return
				}
				session := r.Header.Get(sessionHeader)
				switch r.Method {
				case "GET":
					if session != "" {
						if session != "old" || subscribed.Swap(true) {
							t.Error("unexpected session subscription")
						}
						if method == "unknown" {
							http.NotFound(w, r)
							return
						}
						if method == "cancel" {
							<-r.Context().Done()
							return
						}
					}
					w.Header().Set("Content-Type", "text/event-stream")
					w.(http.Flusher).Flush()
					if session == "old" && method == "session/load" {
						_, _ = io.WriteString(w, "data: {\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{\"sessionId\":\"old\"}}\n\n")
						w.(http.Flusher).Flush()
					}
					if session == "" {
						select {
						case <-release:
						case <-r.Context().Done():
							return
						}
						_, _ = io.WriteString(w, "data: {\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"sessionId\":\"old\"}}\n\n")
						w.(http.Flusher).Flush()
					}
					<-r.Context().Done()
				case "POST":
					if !subscribed.Load() || session != "old" {
						t.Error("missing subscription before POST")
					}
					w.WriteHeader(http.StatusAccepted)
				case "DELETE":
					w.WriteHeader(http.StatusAccepted)
				}
			})
			if _, err := io.WriteString(stream, httpInitRequest+"\n"); err != nil {
				t.Fatal(err)
			}
			if got := nextHTTPLine(t, lines); got.err != nil {
				t.Fatal(got.err)
			}
			request := fmt.Sprintf(`{"jsonrpc":"2.0","method":%q,"id":2,"params":{"sessionId":"old","cwd":"/work"}}`, method)
			if method == "cancel" {
				done := make(chan error, 1)
				go func() { _, err := io.WriteString(stream, request+"\n"); done <- err }()
				until := time.Now().Add(2 * time.Second)
				for !subscribed.Load() && time.Now().Before(until) {
					time.Sleep(time.Millisecond)
				}
				if !subscribed.Load() {
					t.Fatal("missing GET")
				}
				if err := stream.Close(); err != nil {
					t.Fatal(err)
				}
				select {
				case err := <-done:
					if err == nil {
						t.Fatal("blocked send succeeded")
					}
				case <-time.After(2 * time.Second):
					t.Fatal("Close did not interrupt GET")
				}
				return
			}
			_, err := io.WriteString(stream, request+"\n")
			if method == "unknown" {
				if err == nil || !strings.Contains(err.Error(), "404") {
					t.Fatalf("unknown session: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if method == "session/load" {
				if got := nextHTTPLine(t, lines); !strings.Contains(got.data, "session/update") {
					t.Fatal(got)
				}
			}
			close(release)
			if got := nextHTTPLine(t, lines); !strings.Contains(got.data, "result") {
				t.Fatal(got)
			}
		})
	}
}

func TestHTTPRouteValidation(t *testing.T) {
	h := &httpConn{outbound: map[string]route{}, inbound: map[string]string{}}
	request := message{Method: "session/prompt", ID: json.RawMessage("1")}
	request.Params.SessionID = "A"
	if _, err := h.outboundScope(request); err != nil {
		t.Fatal(err)
	}
	if _, err := h.outboundScope(request); err == nil {
		t.Fatal("duplicate request accepted")
	}
	if err := h.inboundScope("B", []byte(`{"id":1,"result":{}}`)); err == nil {
		t.Fatal("result delivered on wrong stream")
	}
	if _, err := h.outboundScope(message{ID: request.ID}); err == nil {
		t.Fatal("unknown response accepted")
	}
	h.outbound["1"] = route{"session/close", "A"}
	if err := h.inboundScope("A", []byte(`{"id":1,"result":{}}`)); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPAsyncCancel(t *testing.T) {
	h := &httpConn{life: t.Context(), outbound: map[string]route{"42": {"session/prompt", "A"}}}
	raw := []byte(`{"method":"$/cancel_request","params":{"requestId":42}}`)
	var m message
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	if scope, err := h.outboundScope(m); scope != "A" || err != nil {
		t.Fatalf("cancel route %q, %v", scope, err)
	}
	if err := h.inboundScope("A", []byte(`{"id":42,"result":{}}`)); err != nil {
		t.Fatal(err)
	}
	h.id = "conn"
	if err := h.send(raw); err != nil {
		t.Fatalf("late cancel: %v", err)
	}
}

func TestRestoreFailureReleasesOnlyItsSubscription(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	h := &httpConn{
		sessions: map[string]*subscription{"A": {ctx: ctx, cancel: cancel}, "B": {}},
		outbound: map[string]route{"1": {"session/load", "A"}, "2": {"session/prompt", "B"}},
		inbound:  map[string]string{"1": "A", "2": "B"},
	}
	if err := h.inboundScope("", []byte(`{"id":1,"error":{"code":-1}}`)); err != nil {
		t.Fatal(err)
	}
	if ctx.Err() == nil || h.sessions["A"] != nil || h.inbound["1"] != "" {
		t.Fatal("stale subscription or callback")
	}
	if h.sessions["B"] == nil || h.inbound["2"] != "B" || h.outbound["2"].session != "B" {
		t.Fatal("unrelated session was dropped")
	}
	if err := h.inboundScope("B", []byte(`{"id":2,"error":{"code":-1}}`)); err != nil || h.sessions["B"] == nil {
		t.Fatal("prompt failure unsubscribed session")
	}
}

func TestInvalidSessionEvents(t *testing.T) {
	h := &httpConn{inbound: map[string]string{"1": "A"}, outbound: map[string]route{
		"1": {"session/prompt", "A"}, "2": {"session/prompt", "A"}, "3": {"session/prompt", "A"}, "4": {"session/close", "A"},
	}}
	for _, bad := range []string{
		`{"id":1,"method":"session/request_permission","params":{"sessionId":"A"}}`,
		`{"method":"session/update"}`,
		`{"id":1,"result":{"sessionId":"B"}}`,
		`{"id":2,"result":{"sessionId":42}}`,
		`{"id":9,"result":{}}`,
		`{"id":4,"result":{}}`, // close with a pending prompt
		`{"method":true}`,
	} {
		if err := h.inboundScope("A", []byte(bad)); err == nil {
			t.Errorf("accepted invalid event %s", bad)
		}
	}
}

func TestClosedHTTPConnection(t *testing.T) {
	life, cancel := context.WithCancel(t.Context())
	cancel()
	h := &httpConn{life: life}
	if err := h.send([]byte(httpInitRequest)); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("write after shutdown: %v", err)
	}
	if _, err := h.receive(); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("read after shutdown: %v", err)
	}
}
