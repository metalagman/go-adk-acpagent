package remote

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type endpointAuthTransport struct {
	base  http.RoundTripper
	token string
}

func (a *endpointAuthTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	req := r.Clone(r.Context())
	req.Header.Set("Authorization", "Bearer "+a.token)
	return a.base.RoundTrip(req)
}

func TestEndpointClient(t *testing.T) {
	t.Parallel()
	const token = "test-token"
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("authorization transport bypassed")
		}
		switch r.URL.Path {
		case "/acp":
			if r.Header.Get("Cookie") != "" {
				t.Error("new connection inherited a private cookie")
			}
			http.SetCookie(w, &http.Cookie{Name: "affinity", Value: "node", Path: "/", Secure: true})
		case "/again":
			c, err := r.Cookie("affinity")
			if err != nil || c.Value != "node" {
				t.Error("affinity cookie lost")
			}
		case "/redirect":
			http.Redirect(w, r, "/unexpected", http.StatusFound)
		default:
			t.Error("followed redirect with credentials")
		}
	}))
	defer srv.Close()

	tr := &endpointAuthTransport{base: srv.Client().Transport, token: token}
	const timeout = 5 * time.Second
	original := &http.Client{Transport: tr, Timeout: timeout}
	ep := Endpoint{URL: srv.URL + "/acp", Client: original}
	for _, ws := range []bool{false, true} {
		c, addr, err := ep.prepare(t.Context(), ws)
		if err != nil {
			t.Fatal(err)
		}
		if c == original || c.Transport != tr || c.Timeout != timeout || c.Jar == nil {
			t.Fatal("client settings or private jar missing")
		}
		if !strings.HasSuffix(addr, "/acp") {
			t.Fatalf("unexpected endpoint %q", addr)
		}
		for _, path := range []string{"/acp", "/again", "/redirect"} {
			resp, err := c.Get(srv.URL + path)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			want := http.StatusOK
			if path == "/redirect" {
				want = http.StatusFound
			}
			if resp.StatusCode != want {
				t.Fatalf("%s status = %d", path, resp.StatusCode)
			}
		}
	}
	if original.Jar != nil || original.CheckRedirect != nil || original.Timeout != timeout || original.Transport != tr {
		t.Fatal("caller client was mutated")
	}
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	original.Jar = jar
	c, _, err := ep.prepare(t.Context(), false)
	if err != nil || c.Jar != jar {
		t.Fatalf("configured jar lost: %v", err)
	}
}

func TestEndpointValidation(t *testing.T) {
	t.Parallel()
	for _, addr := range []string{"https://host/acp", "http://localhost/acp", "wss://host/acp", "ws://localhost/acp"} {
		c, _, err := (Endpoint{URL: addr}).prepare(t.Context(), true)
		if err != nil || c == nil || c.Jar == nil {
			t.Fatalf("prepare(%q) = %v", addr, err)
		}
	}
	for _, addr := range []string{"", "https:///acp", "ftp://host/acp", "wss://host/acp", "https://user:secret@host/acp", "https://host/acp#secret", "https://host/%zz?token=secret"} {
		_, _, err := (Endpoint{URL: addr}).prepare(t.Context(), false)
		if err == nil || strings.Contains(err.Error(), "secret") {
			t.Error("invalid endpoint accepted or secret leaked")
		}
	}
	ep := Endpoint{URL: "https://host/acp"}
	var nilContext context.Context
	if _, _, err := ep.prepare(nilContext, true); err == nil {
		t.Error("nil context accepted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := ep.prepare(ctx, false); !errors.Is(err, context.Canceled) {
		t.Errorf("cancel: %v", err)
	}
}

func TestTransportErrorRedactsSecrets(t *testing.T) {
	t.Parallel()
	for _, cause := range []error{io.ErrUnexpectedEOF, context.Canceled, context.DeadlineExceeded} {
		err := transportError("send", fmt.Errorf("token=secret: %w", cause))
		if err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatal("unsanitized transport error")
		}
		if cause != io.ErrUnexpectedEOF && !errors.Is(err, cause) {
			t.Errorf("lost cause %v", cause)
		}
	}
}

func TestCanceledEndpoint(t *testing.T) {
	ep := Endpoint{URL: "https://example.invalid/acp"}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, dial := range []func(context.Context) (io.ReadWriteCloser, error){ep.DialHTTP, ep.DialWebSocket} {
		if s, err := dial(ctx); s != nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled dial: %v, %v", s, err)
		}
	}
}

func TestTransportsRejectRedirectWithoutChangingClient(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("redirect contacted a second origin")
	}))
	defer target.Close()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test" {
			t.Error("authorization missing")
		}
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer server.Close()
	client := &http.Client{Transport: &endpointAuthTransport{base: server.Client().Transport, token: "test"}}
	ep := Endpoint{URL: server.URL + "/acp?secret=value", Client: client}
	for _, dial := range []func(context.Context) (io.ReadWriteCloser, error){ep.DialHTTP, ep.DialWebSocket} {
		s, err := dial(t.Context())
		if err == nil {
			_, err = io.WriteString(s, httpInitRequest+"\n")
			_ = s.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "302") || strings.Contains(err.Error(), "secret") {
			t.Fatalf("unexpected redirect result: %v", err)
		}
		resp, err := client.Get(server.URL + "/health")
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent || client.Jar != nil || client.CheckRedirect != nil {
			t.Fatal("caller lost control of HTTP client")
		}
	}
}
