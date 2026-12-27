package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/coder/websocket"
)

const connectionHeader = "Acp-Connection-Id"

// DialWebSocket upgrades the endpoint with Client and opens a new stream.
// The first ACP message must be initialize. Authorization is negotiated at
// Upgrade only. The caller must close the returned stream.
func (e Endpoint) DialWebSocket(ctx context.Context) (io.ReadWriteCloser, error) {
	client, addr, err := e.prepare(ctx, true)
	if err != nil {
		return nil, err
	}
	upgrade, done := context.WithTimeout(ctx, requestTimeout)
	defer done()
	conn, resp, err := websocket.Dial(upgrade, addr, &websocket.DialOptions{HTTPClient: client})
	if err != nil {
		if resp != nil && resp.StatusCode != http.StatusSwitchingProtocols {
			return nil, fmt.Errorf("remote: upgrade: HTTP %d", resp.StatusCode)
		}
		return nil, transportError("WebSocket upgrade", err)
	}
	if strings.TrimSpace(resp.Header.Get(connectionHeader)) == "" {
		_ = conn.CloseNow()
		return nil, errors.New("remote: upgrade missing Acp-Connection-Id")
	}
	conn.SetReadLimit(maxMessage)
	// The handshake deadline is independent of the connection lifetime.
	life, cancel := context.WithCancel(context.WithoutCancel(ctx))
	send := func(b []byte) error {
		write, stop := context.WithTimeout(life, requestTimeout)
		defer stop()
		if err := conn.Write(write, websocket.MessageText, b); err != nil {
			return transportError("WebSocket write", err)
		}
		return nil
	}
	return &stream{
		send: send,
		receive: func() ([]byte, error) {
			for {
				kind, b, err := conn.Read(life)
				if err != nil {
					if errors.Is(err, websocket.ErrMessageTooBig) {
						return nil, errMessageSize
					}
					switch websocket.CloseStatus(err) {
					case websocket.StatusNormalClosure, websocket.StatusGoingAway:
						return nil, io.EOF
					}
					return nil, transportError("WebSocket read", err)
				}
				if kind == websocket.MessageBinary {
					continue
				}
				if bytes.HasPrefix(bytes.TrimSpace(b), []byte("[")) && utf8.Valid(b) && json.Valid(b) {
					if err := send([]byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid Request"}}`)); err != nil {
						return nil, err
					}
					continue
				}
				return b, nil
			}
		},
		stop: func() error {
			cancel()
			if err := conn.CloseNow(); err != nil && !errors.Is(err, net.ErrClosed) {
				return transportError("WebSocket close", err)
			}
			return nil
		},
	}, nil
}
