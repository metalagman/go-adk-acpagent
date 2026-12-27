package acpagent

import (
	"context"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"github.com/metalagman/go-adk-acpagent/v3/stdio"
)

func memoryBridge(t *testing.T, peer io.ReadWriteCloser) DialFunc {
	t.Helper()
	return func(context.Context) (io.ReadWriteCloser, error) {
		client, server := net.Pipe()
		var wg sync.WaitGroup
		wg.Go(func() { _, _ = io.Copy(peer, server) })
		wg.Go(func() { _, _ = io.Copy(server, peer); _ = server.Close() })
		t.Cleanup(func() { _ = server.Close(); _ = peer.Close(); wg.Wait() })
		return client, nil
	}
}

func TestClientTransports(t *testing.T) {
	for _, tc := range []struct {
		name   string
		bridge func(*testing.T, io.ReadWriteCloser) DialFunc
	}{
		{"stdio", nil},
		{"memory", memoryBridge},
		{"ws", wsBridge},
		{"http", httpBridge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			const cwd = "/remote/project"
			const model = "openai/gpt-5.4"
			logPath := t.TempDir() + "/methods"
			cmd := stdio.Command{Args: helperCommandWithEnv(t, map[string]string{
				"GO_METHOD_LOG":                logPath,
				"GO_EXPECT_SESSION_MODEL":      model,
				"GO_CURRENT_SESSION_MODEL":     "openai/gpt-5.3",
				"GO_EXPECT_SESSION_CWD":        cwd,
				"GO_SUPPORT_SESSION_RESUME":    "1",
				"GO_EXPECT_RESUME_SESSION_ID":  "session-1",
				"GO_EXPECT_RESUME_SESSION_CWD": cwd,
			})}
			stream, err := cmd.Dial(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if tc.bridge != nil {
				stream, err = tc.bridge(t, stream)(ctx)
				if err != nil {
					t.Fatal(err)
				}
			}
			client, err := NewClient(ctx, stream, ClientConfig{
				PermissionHandler: func(_ context.Context, req acp.RequestPermissionRequest) (acp.RequestPermissionResponse, error) {
					return acp.RequestPermissionResponse{Outcome: acp.NewRequestPermissionOutcomeSelected(req.Options[0].OptionId)}, nil
				},
			})
			if err != nil {
				_ = stream.Close()
				t.Fatal(err)
			}
			defer closeTestCloser(t, client)
			if _, err := client.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			if !client.SupportsSessionResume() {
				t.Fatal("missing resume capability")
			}
			first, err := client.CreateSession(ctx, cwd, []SessionConfigValue{{ID: "model", Value: model}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			second, err := client.NewSession(ctx, cwd, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.ResumeSession(ctx, string(first.SessionId), cwd, nil); err != nil {
				t.Fatal(err)
			}

			// Start both turns before collecting either response. Wait for the
			// result channel to close before reusing that session.
			prompt := func(call context.Context, id acp.SessionId, input string) func(string) {
				t.Helper()
				updates, results, err := client.Prompt(call, string(id), input)
				if err != nil {
					t.Fatal(err)
				}
				return func(want string) {
					t.Helper()
					if got := readPromptOutput(t, updates, results); got != want {
						t.Fatalf("%s: got %q, want %q", id, got, want)
					}
					if _, ok := <-results; ok {
						t.Fatal("more than one terminal result")
					}
				}
			}
			one := prompt(ctx, first.SessionId, "slow:one")
			two := prompt(ctx, second.SessionId, "two")
			one(testSessionOneOne)
			two(testSessionTwoTwo)
			prompt(ctx, first.SessionId, "permission")("approved")

			call, stop := context.WithCancel(ctx)
			defer stop()
			updates, results, err := client.Prompt(call, string(first.SessionId), "slow:cancel")
			if err != nil {
				t.Fatal(err)
			}
			survivor := prompt(ctx, second.SessionId, "slow:two")
			stop()
			for range updates {
			}
			if result := <-results; result.Err == nil {
				t.Fatal("canceled prompt succeeded")
			}
			survivor(testSessionTwoTwo)
			log, err := os.ReadFile(logPath)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Count(string(log), "session/set_config_option\n") != 1 {
				t.Fatalf("model selection missing or repeated: %s", log)
			}
		})
	}
}

func TestAgentRemoteTransports(t *testing.T) {
	for _, tc := range []struct {
		name   string
		bridge func(*testing.T, io.ReadWriteCloser) DialFunc
	}{{"ws", wsBridge}, {"http", httpBridge}} {
		for _, lazy := range []bool{false, true} {
			mode := "eager"
			if lazy {
				mode = "lazy"
			}
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
				defer cancel()
				const cwd = "/only/on/agent"
				path := t.TempDir() + "/methods"
				cmd := stdio.Command{Args: helperCommandWithEnv(t, map[string]string{
					"GO_EXPECT_SESSION_CWD": cwd, "GO_METHOD_LOG": path, "GO_DISCONNECT_METHOD": "session/prompt",
				})}
				peer, err := cmd.Dial(ctx)
				if err != nil {
					t.Fatal(err)
				}
				dial := tc.bridge(t, peer)
				agent, err := New(ctx, Config{Name: "reviewer", WorkingDir: cwd, Dial: dial, LazyInitialization: lazy})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = agent.Close() }()
				if (agent.client == nil) != lazy {
					t.Fatal("wrong initialization mode")
				}
				if err := agent.ensureInitialized(ctx); err != nil {
					t.Fatal(err)
				}
				client := agent.client
				type result struct {
					id  string
					err error
				}
				created := make(chan result, 2)
				for range 2 {
					go func() { s, err := client.NewSession(ctx, cwd, nil); created <- result{string(s.SessionId), err} }()
				}
				a, b := <-created, <-created
				if a.err != nil || b.err != nil || a.id == b.id {
					t.Fatalf("sessions: %+v, %+v", a, b)
				}
				updates, results, err := client.Prompt(ctx, a.id, "disconnect")
				if err != nil {
					t.Fatal(err)
				}
				for range updates {
				}
				if result := <-results; result.Err == nil || ctx.Err() != nil {
					t.Fatalf("expected prompt disconnect before deadline: %v, %v", result.Err, ctx.Err())
				}
				log, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if string(log) != "initialize\nsession/new\nsession/new\nsession/prompt\n" {
					t.Fatalf("unexpected replay or session sequence: %s", log)
				}
			})
		}
	}
}
