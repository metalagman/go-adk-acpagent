// Package remote provides experimental ACP client transports for the
// Streamable HTTP and WebSocket RFD. The same endpoint supports both modes.
package remote

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/cookiejar"
	"net/url"
)

// Endpoint describes one ACP endpoint. Select the transport explicitly by
// passing DialWebSocket or DialHTTP to the agent. No fallback is attempted.
type Endpoint struct {
	// URL is the complete endpoint, including its path (typically /acp).
	URL string
	// Client supplies authorization via its Transport. Use a dedicated Jar
	// per identity to preserve affinity across connections. A nil Jar is
	// replaced privately for each connection. A nil Client uses Go defaults.
	// Client.Timeout also limits SSE reads. Use zero for long-lived streams.
	Client *http.Client
}

func (e Endpoint) prepare(ctx context.Context, ws bool) (*http.Client, string, error) {
	if ctx == nil {
		return nil, "", errors.New("remote: missing context")
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	u, err := url.Parse(e.URL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return nil, "", errors.New("remote: invalid ACP endpoint")
	}
	switch u.Scheme {
	case "http", "https":
	case "ws", "wss":
		if !ws {
			return nil, "", errors.New("remote: WebSocket URL requires DialWebSocket")
		}
	default:
		return nil, "", errors.New("remote: unsupported endpoint scheme")
	}
	var client http.Client
	if e.Client != nil {
		client = *e.Client
	}
	if client.Jar == nil {
		client.Jar, _ = cookiejar.New(nil)
	}
	// Even a cross-origin redirect with stripped headers would run the
	// caller's authorizing RoundTripper again. Only contact the supplied URL.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &client, u.String(), nil
}

// Do not forward raw network errors. They can contain a signed URL, a
// response body, a close reason, or credentials from a custom transport.
func transportError(op string, err error) error {
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		if errors.Is(err, cause) {
			return fmt.Errorf("remote: %s: %w", op, cause)
		}
	}
	return fmt.Errorf("remote: %s failed", op)
}
