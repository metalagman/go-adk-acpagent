package acpagent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"sync"
	"time"

	acp "github.com/coder/acp-go-sdk"
)

// ConfigSnapshot is an independent copy of the latest complete option list.
// Options retain ACP group descriptions, boolean false and unknown variants.
// Treat all content as untrusted, including display text and extension metadata.
type ConfigSnapshot struct {
	Revision uint64
	// LegacyModes is set when session/new reports modes without config options.
	LegacyModes json.RawMessage
	Options     []json.RawMessage
}

// ConfigProbe owns a dedicated, prompt-free ACP session and its stream.
type ConfigProbe struct {
	stream   io.ReadWriteCloser
	conn     *acp.Connection
	canClose bool
	serial   sync.Mutex
	stop     sync.Once
	stopErr  error
	once     sync.Once
	closeErr error
	mu       sync.Mutex
	pending  string
	session  string
	state    ConfigSnapshot
}

// OpenConfigProbe takes ownership of stream even on failure. The context
// bounds setup only. Close the returned probe when done. Stream.Close must
// unblock concurrent I/O. The agent may retain a record of the session.
func OpenConfigProbe(ctx context.Context, stream io.ReadWriteCloser, cwd string) (*ConfigProbe, error) {
	if stream == nil {
		return nil, errors.New("acp probe: stream required")
	}
	p := &ConfigProbe{stream: stream}
	l := newLogger(nil, "probe")
	r := newWireLoggingReader(stream, l, nil)
	w := newWireLoggingWriter(stream, l)
	w.buffer.onRequest = func(id string) { p.mu.Lock(); p.pending = id; p.mu.Unlock() }
	r.buffer.onEnvelope = p.observe
	reader, start := newConnectionStartReader(r)
	p.conn = acp.NewConnection(probeCallback, w, reader)
	p.conn.SetLogger(l.slog())
	start()
	if err := p.open(ctx, cwd); err != nil {
		return nil, errors.Join(err, p.Close())
	}
	return p, nil
}

func probeCallback(_ context.Context, method string, _ json.RawMessage) (any, *acp.RequestError) {
	if method == acp.ClientMethodSessionUpdate {
		return nil, nil
	}
	return nil, acp.NewMethodNotFound(method)
}

func (p *ConfigProbe) open(ctx context.Context, cwd string) error {
	if ctx == nil {
		return errors.New("acp probe: context required")
	}
	if cwd == "" {
		return errors.New("acp probe: cwd required")
	}
	init, err := probeRequest[acp.InitializeResponse](ctx, p, "initialize", map[string]any{
		"protocolVersion":    acp.ProtocolVersionNumber,
		"clientCapabilities": map[string]any{"session": map[string]any{"configOptions": map[string]any{"boolean": struct{}{}}}},
	})
	if err != nil {
		return err
	}
	if init.ProtocolVersion != acp.ProtocolVersionNumber {
		return errors.New("acp probe: unsupported protocol")
	}
	p.canClose = init.AgentCapabilities.SessionCapabilities.Close != nil
	res, err := probeRequest[probeResult](ctx, p, "session/new", acp.NewSessionRequest{Cwd: cwd, McpServers: []acp.McpServer{}})
	if err != nil {
		return err
	}
	if res.Session == "" {
		return errors.New("acp probe: missing session ID")
	}
	return nil
}

type probeResult struct {
	Session string            `json:"sessionId"`
	Modes   json.RawMessage   `json:"modes"`
	Options []json.RawMessage `json:"configOptions"`
}

// Observe both notifications and responses in wire order. The SDK can
// dispatch a later notification before the RPC caller resumes.
func (p *ConfigProbe) observe(id, method string, params, result json.RawMessage) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var options []json.RawMessage
	var legacy json.RawMessage
	switch {
	case method == acp.ClientMethodSessionUpdate && len(id) == 0 && p.session != "":
		var n struct {
			Session string `json:"sessionId"`
			Update  struct {
				Kind    string            `json:"sessionUpdate"`
				Options []json.RawMessage `json:"configOptions"`
			}
		}
		if json.Unmarshal(params, &n) != nil || n.Session != p.session || n.Update.Kind != "config_option_update" || n.Update.Options == nil {
			return
		}
		options = n.Update.Options
	case method == "" && id != "" && id == p.pending:
		p.pending = ""
		var res probeResult
		if json.Unmarshal(result, &res) != nil {
			return
		}
		if p.session == "" {
			if res.Session == "" {
				return
			}
			p.session = res.Session
			if len(res.Options) == 0 {
				legacy = res.Modes
			}
		} else if res.Options == nil {
			return
		}
		options = res.Options
	default:
		return
	}
	p.state = ConfigSnapshot{Revision: p.state.Revision + 1, Options: options, LegacyModes: legacy}
}

// Snapshot returns the last observed state without making a request.
func (p *ConfigProbe) Snapshot() ConfigSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := ConfigSnapshot{Revision: p.state.Revision, LegacyModes: slices.Clone(p.state.LegacyModes), Options: make([]json.RawMessage, len(p.state.Options))}
	for i, raw := range p.state.Options {
		out.Options[i] = slices.Clone(raw)
	}
	return out
}

// Done closes when the underlying connection terminates.
func (p *ConfigProbe) Done() <-chan struct{} { return p.conn.Done() }

// Set changes a single advertised option. A cancelled RPC ends the probe
// because its outcome may be unknown.
func (p *ConfigProbe) Set(ctx context.Context, revision uint64, value SessionConfigValue) (ConfigSnapshot, error) {
	if !p.serial.TryLock() {
		return p.Snapshot(), errors.New("acp probe: operation in progress")
	}
	defer p.serial.Unlock()
	snapshot := p.Snapshot()
	if ctx == nil {
		return snapshot, errors.New("acp probe: context required")
	}
	if revision != snapshot.Revision {
		return snapshot, errors.New("acp probe: stale revision")
	}
	req, err := probeChange(p.session, snapshot.Options, value)
	if err != nil {
		return snapshot, err
	}
	res, err := probeRequest[probeResult](ctx, p, "session/set_config_option", req)
	if err == nil && res.Options == nil {
		_ = p.closeStream()
		err = errors.New("acp probe: missing config options")
	}
	return p.Snapshot(), err
}

func probeChoice(options acp.SessionConfigSelectOptions, id string) bool {
	matches := func(o acp.SessionConfigSelectOption) bool { return string(o.Value) == id }
	if options.Ungrouped != nil {
		return slices.ContainsFunc(*options.Ungrouped, matches)
	}
	if options.Grouped != nil {
		for _, group := range *options.Grouped {
			if slices.ContainsFunc(group.Options, matches) {
				return true
			}
		}
	}
	return false
}

func probeChange(session string, options []json.RawMessage, value SessionConfigValue) (acp.SetSessionConfigOptionRequest, error) {
	var zero acp.SetSessionConfigOptionRequest
	var selected *acp.SessionConfigOption
	for _, raw := range options {
		var header struct {
			ID   string `json:"id"`
			Type string `json:"type"`
		}
		if json.Unmarshal(raw, &header) != nil || header.ID != value.ID {
			continue
		}
		if selected != nil || value.ID == "" || (header.Type != "select" && header.Type != "boolean") {
			return zero, errors.New("acp probe: ambiguous or unsupported option")
		}
		selected = &acp.SessionConfigOption{}
		if err := json.Unmarshal(raw, selected); err != nil {
			return zero, err
		}
	}
	if selected == nil {
		return zero, errors.New("acp probe: unknown option")
	}
	if selected.Boolean != nil && value.Value != "" {
		return zero, errors.New("acp probe: invalid boolean")
	}
	if selected.Select != nil {
		if value.BoolValue != nil || !probeChoice(selected.Select.Options, value.Value) {
			return zero, errors.New("acp probe: invalid choice")
		}
	}
	return buildSetSessionConfigOptionRequest(session, value.ID, value, *selected)
}

// Close best-effort closes the remote session when supported, then releases
// the stream exactly once. An in-flight operation is interrupted instead.
func (p *ConfigProbe) Close() error {
	p.once.Do(func() {
		if p.serial.TryLock() {
			defer p.serial.Unlock()
			p.mu.Lock()
			session := p.session
			p.mu.Unlock()
			if p.canClose && session != "" {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				_, p.closeErr = probeRequest[struct{}](ctx, p, "session/close", acp.CloseSessionRequest{SessionId: acp.SessionId(session)})
			}
		}
		p.closeErr = errors.Join(p.closeErr, p.closeStream())
	})
	return p.closeErr
}

func (p *ConfigProbe) closeStream() error {
	p.stop.Do(func() { p.stopErr = p.stream.Close() })
	return p.stopErr
}

func probeRequest[T any](ctx context.Context, p *ConfigProbe, method string, params any) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	stop := context.AfterFunc(ctx, func() { _ = p.closeStream() })
	result, err := acp.SendRequest[T](p.conn, ctx, method, params)
	if !stop() || ctx.Err() != nil {
		_ = p.closeStream()
		return zero, ctx.Err()
	}
	return result, err
}
