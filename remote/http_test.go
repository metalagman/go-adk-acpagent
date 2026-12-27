package remote

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const (
	httpInitRequest = `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}`
	httpInitReply   = `{"jsonrpc":"2.0","id":1,"result":{"connectionId":"conn","protocolVersion":1}}`
	httpListRequest = `{"jsonrpc":"2.0","id":2,"method":"session/list","params":{}}`
	httpListReply   = `{"jsonrpc":"2.0","id":2,"result":{"sessions":[]}}`
)

type rpcLine struct {
	data string
	err  error
}

// Start the SDK-side reader before Write so a synchronous response cannot block it.
func openHTTPTest(t *testing.T, h2 bool, handler http.HandlerFunc) (io.ReadWriteCloser, <-chan rpcLine, *endpointAuthTransport) {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	server.EnableHTTP2 = h2
	server.StartTLS()
	t.Cleanup(server.Close)
	tr := &endpointAuthTransport{base: server.Client().Transport, token: "first"}
	ep := Endpoint{URL: server.URL + "/acp?signature=secret", Client: &http.Client{Transport: tr, Timeout: 5 * time.Second}}
	ctx, cancel := context.WithCancel(t.Context())
	stream, err := ep.DialHTTP(ctx)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	lines := make(chan rpcLine, 4)
	go func() {
		r := bufio.NewReader(stream)
		for {
			data, err := r.ReadString('\n')
			select {
			case lines <- rpcLine{data, err}:
			case <-t.Context().Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return stream, lines, tr
}

func nextHTTPLine(t *testing.T, lines <-chan rpcLine) rpcLine {
	t.Helper()
	select {
	case line := <-lines:
		return line
	case <-time.After(3 * time.Second):
		t.Fatal("stalled HTTP read")
		return rpcLine{}
	}
}

func TestHTTPConnection(t *testing.T) {
	t.Parallel()
	var gets, posts, deletes atomic.Int32
	sendResult := make(chan struct{})
	stream, lines, tr := openHTTPTest(t, true, func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 || r.URL.Path != "/acp" || r.Header.Get("Acp-Session-Id") != "" {
			t.Error("wrong connection scope or protocol")
		}
		initRequest := r.Method == "POST" && posts.Add(1) == 1
		token := "Bearer first"
		if !initRequest && r.Method != "GET" {
			token = "Bearer second"
		}
		if r.Header.Get("Authorization") != token {
			t.Errorf("stale credentials on %s", r.Method)
		}
		if initRequest {
			if r.Header.Get("Acp-Connection-Id") != "" {
				t.Error("id on initialize")
			}
		} else {
			cookie, err := r.Cookie("affinity")
			if err != nil || cookie.Value != "node" || r.Header.Get("Acp-Connection-Id") != "conn" {
				t.Errorf("missing cookie or id on %s", r.Method)
			}
		}
		switch r.Method {
		case "POST":
			body, err := io.ReadAll(r.Body)
			if err != nil || r.Header.Get("Content-Type") != "application/json" {
				t.Error("invalid POST")
			}
			if initRequest {
				if string(body) != httpInitRequest {
					t.Error("wrong initialize body")
				}
				http.SetCookie(w, &http.Cookie{Name: "affinity", Value: "node", Secure: true, Path: "/"})
				w.Header().Set("Acp-Connection-Id", "conn")
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, httpInitReply)
				return
			}
			if string(body) != httpListRequest {
				t.Error("wrong list body")
			}
			w.WriteHeader(http.StatusAccepted)
		case "GET":
			gets.Add(1)
			if !strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
				t.Error("missing SSE Accept")
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.(http.Flusher).Flush()
			select {
			case <-sendResult:
				_, _ = io.WriteString(w, ": keepalive\r\n\r\ndata: "+httpListReply+"\r\n\r\n")
				w.(http.Flusher).Flush()
				<-r.Context().Done()
			case <-r.Context().Done():
			}
		case "DELETE":
			deletes.Add(1)
			w.WriteHeader(http.StatusAccepted)
		default:
			t.Errorf("unexpected %s", r.Method)
		}
	})
	if _, err := io.WriteString(stream, httpInitRequest+"\n"); err != nil {
		t.Fatal(err)
	}
	if line := nextHTTPLine(t, lines); line.err != nil || line.data != httpInitReply+"\n" || gets.Load() != 1 {
		t.Fatalf("initialize before SSE ready or bad reply: %+v", line)
	}
	tr.token = "second"
	if _, err := io.WriteString(stream, httpListRequest+"\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case line := <-lines:
		t.Fatalf("202 treated as response: %+v", line)
	default:
	}
	close(sendResult)
	if line := nextHTTPLine(t, lines); line.err != nil || line.data != httpListReply+"\n" {
		t.Fatalf("list = %+v", line)
	}
	for range 2 {
		if err := stream.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if line := nextHTTPLine(t, lines); line.err == nil {
		t.Error("read survived Close")
	}
	if gets.Load() != 1 || posts.Load() != 2 || deletes.Load() != 1 {
		t.Errorf("GET/POST/DELETE = %d/%d/%d", gets.Load(), posts.Load(), deletes.Load())
	}
}

func TestHTTPFailures(t *testing.T) {
	for _, bad := range []string{"HTTP/1.1", "missing id", "wrong id", "401", "403", "GET type", "POST status", "disconnect", "missing initialize", "reinitialize", "bad envelope", "invalid JSON", "wrong response", "bad session", "DELETE status"} {
		t.Run(bad, func(t *testing.T) {
			t.Parallel()
			drop := make(chan struct{})
			stream, lines, _ := openHTTPTest(t, bad != "HTTP/1.1", func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case "POST":
					if r.Header.Get("Acp-Connection-Id") != "" {
						http.Error(w, "secret", http.StatusOK)
						return
					}
					switch bad {
					case "401":
						http.Error(w, "secret", http.StatusUnauthorized)
						return
					case "403":
						http.Error(w, "secret", http.StatusForbidden)
						return
					case "missing id":
					case "wrong id":
						w.Header().Set("Acp-Connection-Id", "other")
					default:
						w.Header().Set("Acp-Connection-Id", "conn")
					}
					w.Header().Set("Content-Type", "application/json")
					switch bad {
					case "invalid JSON":
						_, _ = io.WriteString(w, "{")
					case "wrong response":
						_, _ = io.WriteString(w, httpListReply)
					default:
						_, _ = io.WriteString(w, httpInitReply)
					}
				case "GET":
					if bad == "GET type" {
						http.Error(w, "secret", http.StatusOK)
						return
					}
					w.Header().Set("Content-Type", "text/event-stream")
					w.(http.Flusher).Flush()
					select {
					case <-drop:
					case <-r.Context().Done():
					}
				case "DELETE":
					if bad == "wrong id" || bad == "invalid JSON" || bad == "wrong response" {
						t.Error("DELETE on an unverified connection")
					}
					if bad == "DELETE status" {
						http.Error(w, "secret", http.StatusForbidden)
						return
					}
					w.WriteHeader(http.StatusAccepted)
				}
			})
			initial := httpInitRequest
			if bad == "missing initialize" {
				initial = httpListRequest
			}
			if bad == "bad envelope" {
				initial = `{"id":1,"method":42}`
			}
			_, err := io.WriteString(stream, initial+"\n")
			switch bad {
			case "POST status", "disconnect", "reinitialize", "DELETE status", "bad session":
				if err != nil {
					t.Fatal(err)
				}
				if line := nextHTTPLine(t, lines); line.err != nil {
					t.Fatal(line.err)
				}
				switch bad {
				case "DELETE status":
					err = stream.Close()
				case "reinitialize":
					_, err = io.WriteString(stream, httpInitRequest+"\n")
				case "bad session":
					_, err = io.WriteString(stream, `{"id":2,"method":"session/prompt","params":{"sessionId":" "}}`+"\n")
				case "POST status":
					_, err = io.WriteString(stream, httpListRequest+"\n")
				case "disconnect":
					close(drop)
					err = nextHTTPLine(t, lines).err
				}
			}
			if err == nil || strings.Contains(err.Error(), "secret") {
				t.Errorf("%s: expected sanitized failure", bad)
			}
		})
	}
}
