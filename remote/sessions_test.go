package remote

import (
	"io"
	"net/http"
	"sync"
	"testing"
)

func TestHTTPSessionRouting(t *testing.T) {
	t.Parallel()
	events := map[string]chan string{"": make(chan string, 1), "A": make(chan string, 1), "B": make(chan string, 1)}
	var connected sync.Map
	posts := make(chan string, 4)
	stream, lines, _ := openHTTPTest(t, true, func(w http.ResponseWriter, r *http.Request) {
		scope := r.Header.Get("Acp-Session-Id")
		if r.Header.Get("Acp-Connection-Id") != "conn" {
			if r.Method != "POST" || r.Header.Get("Acp-Connection-Id") != "" || scope != "" {
				t.Error("request missing connection id")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.Header().Set("Acp-Connection-Id", "conn")
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, httpInitReply)
			return
		}
		switch r.Method {
		case "GET":
			if _, duplicate := connected.LoadOrStore(scope, true); duplicate || events[scope] == nil {
				t.Errorf("duplicate or invalid subscription %q", scope)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.(http.Flusher).Flush()
			for {
				select {
				case msg := <-events[scope]:
					_, _ = io.WriteString(w, "data: "+msg+"\n\n")
					w.(http.Flusher).Flush()
				case <-r.Context().Done():
					return
				}
			}
		case "POST":
			posts <- scope
			w.WriteHeader(http.StatusAccepted)
		case "DELETE":
			w.WriteHeader(http.StatusAccepted)
		default:
			t.Errorf("unexpected %s", r.Method)
		}
	})
	read := func(want string) {
		t.Helper()
		if line := nextHTTPLine(t, lines); line.err != nil || line.data != want+"\n" {
			t.Fatalf("got %+v, want %q", line, want)
		}
	}
	send := func(scope, msg string) {
		t.Helper()
		if _, err := io.WriteString(stream, msg+"\n"); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-posts:
			if got != scope {
				t.Fatalf("%s routed via %q, want %q", msg, got, scope)
			}
		default:
			t.Fatal("missing POST")
		}
	}
	receive := func(scope, msg string) {
		t.Helper()
		events[scope] <- msg
		read(msg)
	}

	if _, err := io.WriteString(stream, httpInitRequest+"\n"); err != nil {
		t.Fatal(err)
	}
	read(httpInitReply)
	for _, s := range []string{"A", "B"} {
		send("", `{"jsonrpc":"2.0","id":"new-`+s+`","method":"session/new","params":{"cwd":"/work"}}`)
		receive("", `{"jsonrpc":"2.0","id":"new-`+s+`","result":{"sessionId":"`+s+`"}}`)
		if _, ok := connected.Load(s); !ok {
			t.Fatalf("session %s published before its SSE stream opened", s)
		}
	}

	// Client and server use the same IDs in opposite sessions. Neither the
	// request direction nor the distinction between 4 and "4" can be lost.
	send("A", `{"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":"A","prompt":[]}}`)
	send("B", `{"jsonrpc":"2.0","id":"4","method":"session/prompt","params":{"sessionId":"B","prompt":[]}}`)
	const updateB = `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"B","update":{}}}`
	receive("B", updateB)
	receive("B", `{"jsonrpc":"2.0","id":4,"method":"session/request_permission","params":{"sessionId":"B"}}`)
	receive("A", `{"jsonrpc":"2.0","id":"4","method":"session/request_permission","params":{"sessionId":"A"}}`)
	send("B", `{"jsonrpc":"2.0","id":4,"result":{"outcome":{"outcome":"cancelled"}}}`)
	send("A", `{"jsonrpc":"2.0","id":"4","result":{"outcome":{"outcome":"cancelled"}}}`)

	send("A", `{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"A"}}`)
	receive("A", `{"jsonrpc":"2.0","id":4,"result":{"stopReason":"cancelled"}}`)
	receive("B", updateB)
	receive("B", `{"jsonrpc":"2.0","id":"4","result":{"stopReason":"end_turn"}}`)

	events["A"] <- updateB
	if line := nextHTTPLine(t, lines); line.err == nil || line.data != "" {
		t.Fatalf("foreign event reached client: %+v", line)
	}
	if _, err := io.WriteString(stream, httpListRequest+"\n"); err == nil {
		t.Fatal("connection survived a cross-session message")
	}
}
