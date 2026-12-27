package remote

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
)

const maxPending = 1024

var errCompleted = errors.New("remote: request already completed")
var errRoute = errors.New("remote: invalid ACP session or request scope")

// Only decode fields required to route HTTP traffic. Keep IDs in their wire
// representation so that e.g. 42 and "42" belong to different calls.
type message struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params struct {
		SessionID string          `json:"sessionId"`
		RequestID json.RawMessage `json:"requestId"`
	} `json:"params"`
	Result json.RawMessage  `json:"result"`
	Error  *json.RawMessage `json:"error"`
}

type route struct{ method, session string }

type subscription struct {
	ctx    context.Context
	cancel context.CancelFunc
	once   sync.Once
	err    error
}

func (h *httpConn) subscribe(session string) error {
	if session == "" || strings.TrimSpace(session) != session {
		return errRoute
	}
	h.mu.Lock()
	sub := h.sessions[session]
	if sub == nil {
		ctx, cancel := context.WithCancel(h.life)
		sub = &subscription{ctx: ctx, cancel: cancel}
		h.sessions[session] = sub
	}
	h.mu.Unlock()
	// The first request and a session/new result can race. No shared lock
	// is held while opening the stream for this particular session.
	sub.once.Do(func() {
		resp, err := h.openEvents(sub.ctx, session)
		if err != nil {
			sub.err = err
			return
		}
		h.wg.Go(func() { h.readEvents(sub.ctx, session, resp.Body) })
	})
	return sub.err
}

func (h *httpConn) unsubscribe(session string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if sub := h.sessions[session]; sub != nil {
		delete(h.sessions, session)
		sub.cancel()
	}
	for key, s := range h.inbound {
		if s == session {
			delete(h.inbound, key)
		}
	}
	// A pending request cannot complete after its SSE stream disappears.
	for _, r := range h.outbound {
		if r.session == session {
			return errors.New("remote: session closed with pending calls")
		}
	}
	return nil
}

// outboundScope records the route before POST. An SSE response can precede
// the 202 acknowledgment, and callbacks can reuse a client request ID.
func (h *httpConn) outboundScope(m message) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	key := string(m.ID)
	if m.Method == "" {
		session, ok := h.inbound[key]
		if !ok {
			return "", errRoute
		}
		delete(h.inbound, key)
		return session, nil
	}
	session := m.Params.SessionID
	if m.Method == "$/cancel_request" {
		// An asynchronous SDK cancellation can lose the race to the final SSE
		// response. Never send a stale cancellation on the connection scope.
		target, ok := h.outbound[string(m.Params.RequestID)]
		if !ok {
			return "", errCompleted
		}
		session = target.session
	}
	if key != "" {
		if _, exists := h.outbound[key]; exists || len(h.outbound) >= maxPending {
			return "", errRoute
		}
		h.outbound[key] = route{m.Method, session}
	}
	return session, nil
}

func (h *httpConn) inboundScope(session string, data []byte) error {
	var m message
	if json.Unmarshal(data, &m) != nil {
		return errInvalidMessage
	}
	key := string(m.ID)
	if m.Method != "" {
		if (m.Method == "session/update" || m.Method == "session/request_permission") && (session == "" || m.Params.SessionID == "") {
			return errRoute
		}
		if m.Params.SessionID != "" && session != m.Params.SessionID {
			return errRoute
		}
		if key != "" {
			h.mu.Lock()
			defer h.mu.Unlock()
			if _, exists := h.inbound[key]; exists || len(h.inbound) >= maxPending {
				return errRoute
			}
			h.inbound[key] = session
		}
		return nil
	}
	h.mu.Lock()
	r, ok := h.outbound[key]
	delete(h.outbound, key)
	h.mu.Unlock()
	if !ok {
		return errRoute
	}
	// The RFD sends the final load result on the connection stream, while
	// history notifications arrive on the session stream opened before POST.
	restoring := r.method == "session/load" || r.method == "session/resume"
	if session != r.session && (session != "" || !restoring) {
		return errRoute
	}
	if m.Error != nil {
		if restoring {
			return h.unsubscribe(r.session)
		}
		return nil
	}
	var result struct {
		SessionID string `json:"sessionId"`
	}
	if len(m.Result) > 0 && m.Result[0] == '{' {
		if json.Unmarshal(m.Result, &result) != nil {
			return errInvalidMessage
		}
	}
	if r.method == "session/new" {
		return h.subscribe(result.SessionID)
	}
	if result.SessionID != "" && result.SessionID != r.session {
		return errRoute
	}
	if r.method == "session/close" || r.method == "session/delete" {
		return h.unsubscribe(r.session)
	}
	return nil
}

func (h *httpConn) receive() ([]byte, error) {
	for {
		select {
		case <-h.life.Done():
			return nil, io.ErrClosedPipe
		case e := <-h.events:
			if e.source == nil {
				return e.data, nil
			} // synchronous initialize
			if e.source.Err() != nil {
				continue
			}
			if e.err != nil {
				return nil, e.err
			}
			if !h.begin() {
				return nil, io.ErrClosedPipe
			}
			err := h.inboundScope(e.session, e.data)
			h.wg.Done()
			if err != nil {
				return nil, err
			}
			return e.data, nil
		}
	}
}
