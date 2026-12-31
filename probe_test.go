package acpagent

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

func TestConfigProbe(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	local, peer := net.Pipe()
	defer func() { _ = peer.Close() }()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = peer.Close() }()
		reader := bufio.NewScanner(peer)
		for reader.Scan() {
			var req struct {
				ID     int
				Method string
				Params json.RawMessage
			}
			if err := json.Unmarshal(reader.Bytes(), &req); err != nil {
				t.Error(err)
				return
			}
			var result string
			switch req.Method {
			case "initialize":
				if !strings.Contains(string(req.Params), `"boolean":{}`) {
					t.Error("missing boolean support")
				}
				result = `{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"close":{}}}}`
			case "session/new":
				if !strings.Contains(string(req.Params), `"mcpServers":[]`) {
					t.Error("unexpected MCP")
				}
				result = `{"sessionId":"a","configOptions":[{"type":"select","id":"effort","category":"thought_level","name":"Level","currentValue":"low","options":[{"group":"g","name":"G","options":[{"value":"max","name":"Max"}]}]},{"type":"future","id":"opaque"}]}`
			case "session/set_config_option":
				switch {
				case strings.Contains(string(req.Params), `"value":"max"`):
					result = `{"configOptions":[{"type":"boolean","id":"fast","name":"Fast","currentValue":true}]}`
				case strings.Contains(string(req.Params), `"value":false`):
					result = `{"configOptions":[]}`
					_, _ = fmt.Fprintf(peer, `{"jsonrpc":"2.0","id":%d,"result":%s}
{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"a","update":{"sessionUpdate":"config_option_update","configOptions":[{"type":"boolean","id":"fast","name":"Fast","currentValue":false}]}}}
`, req.ID, result)
					continue
				default:
					t.Errorf("wrong config request %s", req.Params)
					return
				}
			case "session/close":
				result = "{}"
			default:
				t.Errorf("unexpected method %s", req.Method)
				return
			}
			_, _ = fmt.Fprintf(peer, "{\"jsonrpc\":\"2.0\",\"id\":%d,\"result\":%s}\n", req.ID, result)
		}
	}()
	p, err := OpenConfigProbe(ctx, local, "/tmp")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	first := p.Snapshot()
	if len(first.Options) != 2 {
		t.Fatal(first)
	}
	first.Options[0][0] = '!'
	for _, v := range []SessionConfigValue{SelectSessionConfigValue("opaque", "a"), SelectSessionConfigValue("effort", "high"), BooleanSessionConfigValue("effort", false), SelectSessionConfigValue("unknown", "x")} {
		if _, err = p.Set(ctx, first.Revision, v); err == nil {
			t.Fatal("invalid choice accepted")
		}
	}
	next, err := p.Set(ctx, first.Revision, SelectSessionConfigValue("effort", "max"))
	if err != nil || len(next.Options) != 1 {
		t.Fatal(err, next)
	}
	v := BooleanSessionConfigValue("fast", false)
	if _, err = p.Set(ctx, first.Revision, v); err == nil {
		t.Fatal("stale change accepted")
	}
	if _, err = p.Set(ctx, next.Revision, v); err != nil {
		t.Fatal(err)
	}
	for p.Snapshot().Revision < 4 && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	last := p.Snapshot()
	if len(last.Options) != 1 || !strings.Contains(string(last.Options[0]), "false") {
		t.Fatal("lost later update")
	}
	if err = p.Close(); err != nil {
		t.Fatal(err)
	}
	if err = p.Close(); err != nil {
		t.Fatal(err)
	}
	<-done
	<-p.Done()
}

func TestProbeCancelBlockedWrite(t *testing.T) {
	t.Parallel()
	local, peer := net.Pipe()
	defer func() { _ = peer.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := OpenConfigProbe(ctx, local, "/tmp"); err == nil {
		t.Fatal("blocked initialize succeeded")
	}
}

func TestProbeLegacy(t *testing.T) {
	t.Parallel()
	local, peer := net.Pipe()
	defer func() { _ = peer.Close() }()
	go func() {
		reader := bufio.NewScanner(peer)
		for _, body := range []string{`{"protocolVersion":1,"agentCapabilities":{}}`, `{"sessionId":"legacy","modes":{"currentModeId":"safe"}}`} {
			if !reader.Scan() {
				return
			}
			var req struct{ ID int }
			if json.Unmarshal(reader.Bytes(), &req) != nil {
				return
			}
			_, _ = fmt.Fprintf(peer, "{\"jsonrpc\":\"2.0\",\"id\":%d,\"result\":%s}\n", req.ID, body)
		}
	}()
	p, err := OpenConfigProbe(t.Context(), local, "/tmp")
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Snapshot().Options) != 0 || !strings.Contains(string(p.Snapshot().LegacyModes), "safe") {
		t.Fatal("unexpected options")
	}
	if err = p.Close(); err != nil {
		t.Fatal(err)
	}
}
func TestProbeDisconnect(t *testing.T) {
	t.Parallel()
	local, peer := net.Pipe()
	_ = peer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := OpenConfigProbe(ctx, local, "/tmp"); err == nil {
		t.Fatal("disconnected peer accepted")
	}
}
