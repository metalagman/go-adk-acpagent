package remote

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"testing/synctest"
	"time"
)

type stalledTransport struct{}

func (stalledTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	<-r.Context().Done()
	return nil, r.Context().Err()
}

func TestTransportDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, op := range []string{"initialize", "POST", "GET", "upgrade"} {
			life, cancel := context.WithCancel(t.Context())
			h := &httpConn{life: life, cancel: cancel, url: "https://example.invalid/acp", client: &http.Client{Transport: stalledTransport{}}}
			start := time.Now()
			var err error
			switch op {
			case "initialize":
				err = h.send([]byte(httpInitRequest))
			case "POST":
				h.id = "conn"
				err = h.send([]byte(`{"method":"notification"}`))
			case "GET":
				_, err = h.openEvents(life, "")
			case "upgrade":
				_, err = (Endpoint{URL: h.url, Client: h.client}).DialWebSocket(life)
			}
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != requestTimeout {
				t.Fatalf("%s: %v after %v", op, err, time.Since(start))
			}
		}
	})
}
