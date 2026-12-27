package stdio

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestStdioHelper uses arguments, not environment variables, so it can run with an empty Env.
func TestStdioHelper(t *testing.T) {
	if len(os.Args) != 5 || os.Args[2] != "--" {
		return
	}
	switch os.Args[3] {
	case "echo":
		b, err := os.ReadFile("marker")
		if err != nil {
			os.Exit(2)
		}
		line := make([]byte, 4)
		if _, err := io.ReadFull(os.Stdin, line); err != nil {
			os.Exit(3)
		}
		_, _ = fmt.Fprint(os.Stderr, "diagnostic")
		_, _ = fmt.Fprintf(os.Stdout, "%s|%s|%s|%s\n", b, os.Args[4], os.Getenv("ACP_DIAL_TEST"), line)
	case "cooperate", "hang":
		_, _ = os.Stdout.WriteString("ready")
		_, _ = io.Copy(io.Discard, os.Stdin)
		if os.Args[3] == "hang" {
			time.Sleep(time.Minute)
		}
	case "stderr":
		_, _ = os.Stderr.WriteString("blocked")
	default:
		os.Exit(4)
	}
	os.Exit(0)
}

func helperCommand(t *testing.T, mode string) Command {
	t.Helper()
	path, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return Command{
		Args: []string{path, "-test.run=^TestStdioHelper$", "--", mode, "a b;$HOME"},
		Env:  append(os.Environ(), "GORACE=atexit_sleep_ms=0"),
	}
}

func TestDialProcess(t *testing.T) {
	t.Setenv("ACP_DIAL_TEST", "inherited")
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "marker"), []byte("cwd"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		env  []string
		want string
	}{
		{"inherit", nil, "inherited"},
		{"empty", []string{}, ""},
		{"replace", []string{"ACP_DIAL_TEST=explicit", "GORACE=atexit_sleep_ms=0"}, "explicit"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var stderr bytes.Buffer
			cmd := helperCommand(t, "echo")
			cmd.Dir, cmd.Env, cmd.Stderr = dir, test.env, &stderr
			ctx, cancel := context.WithCancel(t.Context())
			conn, err := cmd.Dial(ctx)
			cancel() // The startup context no longer owns the stream.
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			if _, err := io.WriteString(conn, "ping"); err != nil {
				t.Fatal(err)
			}
			out, err := io.ReadAll(conn)
			want := "cwd|a b;$HOME|" + test.want + "|ping\n"
			if err != nil || string(out) != want {
				t.Fatalf("ReadAll = %q, %v, want %q", out, err, want)
			}
			if err := conn.Close(); err != nil {
				t.Fatal(err)
			}
			got := stderr.String()
			// The instrumented helper reports a missing GOCOVERDIR when the
			// test deliberately clears its environment.
			if testing.CoverMode() != "" {
				got = strings.TrimSuffix(got, "warning: GOCOVERDIR not set, no coverage data emitted\n")
			}
			if got != "diagnostic" {
				t.Fatalf("stderr = %q", got)
			}
		})
	}
}

func TestDialStartError(t *testing.T) {
	t.Parallel()
	var missing context.Context
	if s, err := helperCommand(t, "echo").Dial(missing); s != nil || err == nil {
		t.Fatal("accepted nil startup context")
	}
	for _, cmd := range []Command{{}, {Args: []string{""}}, {Args: []string{filepath.Join(t.TempDir(), "absent")}}} {
		if conn, err := cmd.Dial(t.Context()); err == nil || conn != nil {
			t.Fatalf("Dial(%q) = %v, %v", cmd.Args, conn, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if conn, err := helperCommand(t, "cooperate").Dial(ctx); !errors.Is(err, context.Canceled) || conn != nil {
		t.Fatalf("cancelled Dial = %v, %v", conn, err)
	}
}

func TestConcurrentClose(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"cooperate", "hang"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			conn, err := helperCommand(t, mode).Dial(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			s := conn.(*stream)
			t.Cleanup(func() { _ = s.process.Kill() })
			if _, err := io.ReadFull(conn, make([]byte, 5)); err != nil {
				t.Fatal(err)
			}
			results := make(chan error, 8)
			for range cap(results) {
				go func() { results <- conn.Close() }()
			}
			timeout := time.After(7 * time.Second)
			for range cap(results) {
				select {
				case err := <-results:
					if err != nil {
						t.Fatal(err)
					}
				case <-timeout:
					t.Fatal("Close stalled")
				}
			}
			select {
			case <-s.done:
				if mode == "cooperate" && s.waitErr != nil {
					t.Fatalf("graceful shutdown: %v", s.waitErr)
				}
			default:
				t.Fatal("Close returned before Wait")
			}
		})
	}
}

type blockedWriter struct {
	started, release chan struct{}
}

func (w blockedWriter) Write(p []byte) (int, error) {
	close(w.started)
	<-w.release
	return len(p), nil
}

func TestStalledWait(t *testing.T) {
	t.Parallel()
	w := blockedWriter{make(chan struct{}), make(chan struct{})}
	cmd := helperCommand(t, "stderr")
	cmd.Stderr = w
	conn, err := cmd.Dial(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	s := conn.(*stream)
	t.Cleanup(func() { _ = s.process.Kill() })
	select {
	case <-w.started:
	case <-time.After(5 * time.Second):
		close(w.release)
		t.Fatal("missing stderr")
	}
	result := make(chan error, 1)
	go func() { result <- conn.Close() }()
	select {
	case err := <-result:
		if err == nil || conn.Close() != err {
			t.Error("expected stable cleanup timeout")
		}
	case <-time.After(7 * time.Second):
		t.Error("Close hung on stderr")
	}
	close(w.release)
	select {
	case <-s.done:
	case <-time.After(3 * time.Second):
		t.Fatal("Wait did not finish after releasing stderr")
	}
}
