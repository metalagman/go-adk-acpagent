package acpagent

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/metalagman/go-adk-acpagent/v3/stdio"
)

func TestAgentContractRejectsCanceledLifetime(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := New(ctx, Config{Name: "worker", Dial: func(context.Context) (io.ReadWriteCloser, error) {
		t.Fatal("called Dial after cancellation")
		return nil, nil
	}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("New = %v", err)
	}
}

func TestAgentContractAdmissionBeforePrompt(t *testing.T) {
	logPath := t.TempDir() + "/methods"
	a := newOwnedTestAgent(t, "worker", map[string]string{"GO_METHOD_LOG": logPath})
	defer closeTestCloser(t, a)
	ctx := newStateContext(t, nil)
	held, err := a.modelRegistry.acquire(ctx, ctx.Session())
	if err != nil {
		t.Fatal(err)
	}
	run := func() error {
		t.Helper()
		for ev, err := range a.run(ctx) {
			if ev != nil {
				t.Fatal("invalid turn emitted an event")
			}
			return err
		}
		t.Fatal("missing failure")
		return nil
	}
	busy := run()
	held.release()
	if !errors.Is(busy, ErrSessionBusy) {
		t.Fatalf("concurrent run = %v", busy)
	}
	if err := run(); err == nil || !strings.Contains(err.Error(), "prompt content is empty") {
		t.Fatalf("empty input = %v", err)
	}
	if calls := strings.TrimSpace(mustRead(t, logPath)); calls != "initialize" {
		t.Fatalf("invalid turns reached peer: %q", calls)
	}
}

func TestAgentContractParksOnlyNonModelSettings(t *testing.T) {
	ctx := newStateContext(t, map[string]any{SessionStateKey: map[string]any{
		"session_id": "old", ownerStateField: "alpha",
		"config_values": []map[string]any{{"id": "engine", "value": "fast"}, {"id": "mode", "value": "plan"}},
		controlStateField: map[string]any{
			"generation": "previous", "model_option_id": "engine", "current_model": "fast",
			"models": []map[string]any{{"id": "fast", "label": "Fast"}},
		},
	}})
	next := (&Agent{ownerKey: "beta"}).ownedState(ctx.Session(), map[string]any{"session_id": "new"})
	slots, _ := next[parkedStateField].(map[string]any)
	saved, _ := slots["alpha"].(map[string]any)
	values, err := parseSessionConfigValues(saved["config_values"])
	if err != nil || saved["session_id"] != "old" || len(values) != 1 || values[0].ID != "mode" || values[0].Value != "plan" {
		t.Fatalf("parked state contains stale model or lost mode: %v, %v", saved, err)
	}
}

func TestAgentContractMCPArgumentSnapshot(t *testing.T) {
	prefix := []string{"runner", "--profile", "space here"}
	args := []string{"serve", "--stdio"}
	a, err := New(t.Context(), Config{
		Name: "worker", LazyInitialization: true, Dial: stdio.Command{}.Dial,
		MCPServers: map[string]MCPServerConfig{"tools": {Type: MCPServerTypeStdio, Cmd: prefix, Args: args}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestCloser(t, a)
	prefix[2], args[0] = "changed", "changed"
	cmd := a.mcpServers[0].Stdio
	if cmd.Command != "runner" || !slices.Equal(cmd.Args, []string{"--profile", "space here", "serve", "--stdio"}) {
		t.Fatalf("MCP argv changed: %+v", cmd)
	}
}

func TestAgentContractRequiredMode(t *testing.T) {
	for _, disabled := range []string{"0", "1"} {
		t.Run("disabled="+disabled, func(t *testing.T) {
			a := newOwnedTestAgent(t, "worker", map[string]string{
				"GO_EXPECT_SESSION_MODE": "code", "GO_CURRENT_SESSION_MODE": "ask", "GO_DISABLE_SET_MODE": disabled,
			})
			defer closeTestCloser(t, a)
			s, err := a.client.NewSession(t.Context(), "/workspace", nil)
			if err != nil {
				t.Fatal(err)
			}
			values := []SessionConfigValue{{ID: "mode", Value: "code"}}
			got, err := a.client.applySessionConfigRequired(t.Context(), string(s.SessionId), values, s.ConfigOptions, s.Modes, values)
			want := "code"
			if disabled == "1" {
				want = "ask"
				if err == nil || !strings.Contains(err.Error(), "set acp session mode") {
					t.Fatalf("required mode ignored: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if len(got) != 1 || got[0].ID != "mode" || got[0].Value != want {
				t.Fatalf("confirmed mode = %v, want %s", got, want)
			}
		})
	}
}

func TestAgentContractResumeTimeoutKeepsSession(t *testing.T) {
	logPath := t.TempDir() + "/methods"
	model := "requested"
	a, err := New(t.Context(), Config{
		Name: "worker", WorkingDir: "/workspace", DesiredModel: &model,
		SetupTimeout: 200 * time.Millisecond, InitializeTimeout: 5 * time.Second,
		Dial: stdio.Command{Args: helperCommandWithEnv(t, map[string]string{
			"GO_SUPPORT_SESSION_RESUME": "1", "GO_HANG_METHOD": "session/resume", "GO_METHOD_LOG": logPath,
		})}.Dial,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestCloser(t, a)
	ctx := newStateContext(t, map[string]any{SessionStateKey: map[string]any{"session_id": "known", ownerStateField: "worker"}})
	if _, err := a.ensureRemoteSession(ctx, ctx, newLogger(nil, ""), nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("resume = %v", err)
	}
	if id := liveACPState(ctx.Session())["session_id"]; id != "known" {
		t.Fatalf("lost known session: %v", id)
	}
	log := mustRead(t, logPath)
	if !strings.Contains(log, "session/resume") || strings.Contains(log, "session/new") || strings.Contains(log, "session/set_config_option") {
		t.Fatalf("unexpected fallback: %q", log)
	}
}
