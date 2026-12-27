// Package stdio opens ACP streams backed by local subprocesses.
package stdio

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"
)

// Command starts an agent directly, without a shell. Dir affects only the
// process. The caller sets the ACP session's working directory separately.
type Command struct {
	Args []string
	Dir  string
	// Env inherits the parent environment when nil. An empty slice clears it.
	Env []string
	// Stderr is separate from the protocol. A nil writer discards diagnostics.
	Stderr io.Writer
}

// Dial starts one process. ctx only controls startup. The returned stream
// owns the child and must be closed, even after a read returns EOF.
func (c Command) Dial(ctx context.Context) (io.ReadWriteCloser, error) {
	if ctx == nil {
		return nil, errors.New("stdio: context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(c.Args) == 0 || strings.TrimSpace(c.Args[0]) == "" {
		return nil, errors.New("stdio: command is required")
	}
	cmd := exec.Command(c.Args[0], c.Args[1:]...)
	cmd.Dir, cmd.Env, cmd.Stderr = c.Dir, slices.Clone(c.Env), c.Stderr
	// Own the read end ourselves. Cmd.Wait closes StdoutPipe prematurely
	// when the child exits before the SDK consumes the last response.
	stdout, childOut, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("stdio: stdout: %w", err)
	}
	defer func() { _ = childOut.Close() }()
	cmd.Stdout = childOut
	stdin, err := cmd.StdinPipe()
	if err != nil {
		_ = stdout.Close()
		return nil, fmt.Errorf("stdio: stdin: %w", err)
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, fmt.Errorf("stdio: start: %w", err)
	}
	s := &stream{ReadCloser: stdout, WriteCloser: stdin, process: cmd.Process, done: make(chan struct{})}
	go func() { s.waitErr = cmd.Wait(); close(s.done) }()
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, s.Close())
	}
	return s, nil
}

type stream struct {
	io.ReadCloser
	io.WriteCloser
	process *os.Process
	done    chan struct{}
	waitErr error
	once    sync.Once
	err     error
}

func (s *stream) Close() error {
	s.once.Do(func() {
		// Keep stdout available during graceful shutdown. Closing it first
		// can turn a final reply into SIGPIPE in the child.
		defer func() { _ = s.ReadCloser.Close() }()
		_ = s.WriteCloser.Close()
		select {
		case <-s.done:
			if s.waitErr != nil {
				s.err = fmt.Errorf("stdio: wait: %w", s.waitErr)
			}
			return
		case <-time.After(200 * time.Millisecond):
		}
		if err := s.process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			s.err = fmt.Errorf("stdio: kill: %w", err)
		}
		select {
		case <-s.done:
		case <-time.After(5 * time.Second):
			s.err = errors.Join(s.err, errors.New("stdio: cleanup timeout waiting for process"))
		}
	})
	return s.err
}
