package remote

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/coder/websocket"
)

// Some logging transports wrap response bodies and accidentally drop Write.
type readOnlyUpgrade struct{ http.RoundTripper }

func (rt readOnlyUpgrade) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := rt.RoundTripper.RoundTrip(r)
	if err == nil {
		resp.Body = struct{ io.ReadCloser }{resp.Body}
	}
	return resp, err
}

func TestUpgradeMustPreserveWriter(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(connectionHeader, "abc")
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		_, _, _ = c.Read(r.Context())
	}))
	defer server.Close()
	client := &http.Client{Transport: readOnlyUpgrade{server.Client().Transport}}
	ep := Endpoint{URL: server.URL + "/acp?auth=private", Client: client}
	if c, err := ep.DialWebSocket(t.Context()); err == nil || c != nil || strings.Contains(err.Error(), "private") {
		t.Fatalf("broken transport returned %v, %v", c, err)
	}
}
