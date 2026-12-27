package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	sessionHeader  = "Acp-Session-Id"
	requestTimeout = 30 * time.Second
)

// DialHTTP opens a logical Streamable HTTP connection. The first write must
// be initialize. Its response is released after the SSE subscription opens.
// The transport must support HTTP/2 and honor request context cancellation.
// Close cancels outstanding operations and attempts a bounded DELETE.
func (e Endpoint) DialHTTP(ctx context.Context) (io.ReadWriteCloser, error) {
	client, url, err := e.prepare(ctx, false)
	if err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(context.WithoutCancel(ctx))
	h := &httpConn{
		client: client, url: url, life: life, cancel: cancel,
		events:   make(chan event, 1),
		sessions: make(map[string]*subscription),
		inbound:  make(map[string]string),
		outbound: make(map[string]route),
	}
	return &stream{send: h.send, receive: h.receive, stop: h.close}, nil
}

type httpConn struct {
	client   *http.Client
	url      string
	life     context.Context
	cancel   context.CancelFunc
	events   chan event
	mu       sync.Mutex
	wg       sync.WaitGroup
	sessions map[string]*subscription
	inbound  map[string]string
	outbound map[string]route
	// Set by the sole writer before starting any SSE readers.
	id, version string
	rejected    bool
}

type event struct {
	source  context.Context
	session string
	data    []byte
	err     error
}

func (h *httpConn) begin() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.life.Err() != nil {
		return false
	}
	h.wg.Add(1)
	return true
}

func (h *httpConn) request(ctx context.Context, method, session string, b []byte, want int, mediaType string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, h.url, nil)
	if err != nil {
		return nil, transportError(method, err)
	}
	if b != nil {
		req.Body = io.NopCloser(bytes.NewReader(bytes.Clone(b)))
		req.ContentLength = int64(len(b))
		req.Header.Set("Content-Type", "application/json")
	}
	if mediaType != "" {
		req.Header.Set("Accept", mediaType)
	}
	if h.id != "" {
		req.Header.Set(connectionHeader, h.id)
	}
	if h.version != "" {
		req.Header.Set("Acp-Protocol-Version", h.version)
	}
	if session != "" {
		req.Header.Set(sessionHeader, session)
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return nil, transportError(method, err)
	}
	if resp.StatusCode != want {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("remote: %s: HTTP %d", method, resp.StatusCode)
	}
	if resp.ProtoMajor != 2 {
		_ = resp.Body.Close()
		return nil, errors.New("remote: Streamable HTTP requires HTTP/2")
	}
	if mediaType != "" {
		mt, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
		if err != nil || mt != mediaType {
			_ = resp.Body.Close()
			return nil, fmt.Errorf("remote: expected %s", mediaType)
		}
	}
	return resp, nil
}

// Bound setup only. An established SSE body stays open for the lifetime of
// its subscription. Losing an essential stream ends the whole connection.
func (h *httpConn) openEvents(ctx context.Context, session string) (*http.Response, error) {
	timer := time.AfterFunc(requestTimeout, h.cancel)
	resp, err := h.request(ctx, http.MethodGet, session, nil, http.StatusOK, "text/event-stream")
	if !timer.Stop() {
		if resp != nil {
			_ = resp.Body.Close()
		}
		return nil, context.DeadlineExceeded
	}
	return resp, err
}

func (h *httpConn) send(data []byte) error {
	if !h.begin() {
		return io.ErrClosedPipe
	}
	defer h.wg.Done()
	if h.rejected {
		return errors.New("remote: initialize rejected")
	}
	var m message
	if json.Unmarshal(data, &m) != nil {
		return errInvalidMessage
	}
	if h.id == "" {
		if m.Method != "initialize" || len(m.ID) == 0 {
			return errors.New("remote: initialize required")
		}
		return h.initialize(data, m.ID)
	}
	if m.Method == "initialize" {
		return errors.New("remote: already initialized")
	}
	session, err := h.outboundScope(m)
	if errors.Is(err, errCompleted) {
		return nil
	}
	if err != nil {
		return err
	}
	if session != "" {
		if err := h.subscribe(session); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(h.life, requestTimeout)
	defer cancel()
	resp, err := h.request(ctx, http.MethodPost, session, data, http.StatusAccepted, "")
	if err != nil {
		return err
	}
	if err := resp.Body.Close(); err != nil {
		return transportError("close response", err)
	}
	return nil
}

func (h *httpConn) initialize(data, id []byte) error {
	ctx, cancel := context.WithTimeout(h.life, requestTimeout)
	defer cancel()
	resp, err := h.request(ctx, http.MethodPost, "", data, http.StatusOK, "application/json")
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	connectionID := strings.TrimSpace(resp.Header.Get(connectionHeader))
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxMessage+1))
	if err != nil {
		return transportError("read initialize", err)
	}
	if err := checkMessage(body); err != nil {
		return err
	}
	var reply struct {
		ID     json.RawMessage  `json:"id"`
		Error  *json.RawMessage `json:"error"`
		Result *struct {
			ConnectionID    string `json:"connectionId"`
			ProtocolVersion int    `json:"protocolVersion"`
		} `json:"result"`
	}
	if json.Unmarshal(body, &reply) != nil || !bytes.Equal(reply.ID, id) {
		return errInvalidMessage
	}
	if reply.Error != nil {
		h.rejected = true
		h.events <- event{data: body}
		return nil
	}
	if connectionID == "" || reply.Result == nil || reply.Result.ConnectionID != "" && reply.Result.ConnectionID != connectionID {
		return errors.New("remote: missing or inconsistent Acp-Connection-Id")
	}
	// Only claim a connection (including ownership of DELETE) after validation.
	h.id = connectionID
	if reply.Result.ProtocolVersion > 0 {
		h.version = strconv.Itoa(reply.Result.ProtocolVersion)
	}
	events, err := h.openEvents(h.life, "")
	if err != nil {
		return err
	}
	// Publish initialize before any server-initiated messages.
	h.events <- event{data: body}
	h.wg.Go(func() { h.readEvents(h.life, "", events.Body) })
	return nil
}

func (h *httpConn) readEvents(ctx context.Context, session string, body io.ReadCloser) {
	defer func() { _ = body.Close() }()
	send := func(ev event) error {
		ev.source, ev.session = ctx, session
		select {
		case h.events <- ev:
			return nil
		case <-ctx.Done():
			return io.ErrClosedPipe
		}
	}
	err := scanEvents(body, func(data []byte) error { return send(event{data: data}) })
	_ = send(event{err: err})
}

func (h *httpConn) close() error {
	h.mu.Lock()
	h.cancel()
	h.mu.Unlock()
	h.wg.Wait()
	clear(h.sessions)
	clear(h.outbound)
	clear(h.inbound)
	if h.id == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(h.life), 2*time.Second)
	defer cancel()
	resp, err := h.request(ctx, http.MethodDelete, "", nil, http.StatusAccepted, "")
	if err != nil {
		return err
	}
	if err := resp.Body.Close(); err != nil {
		return transportError("close response", err)
	}
	return nil
}
