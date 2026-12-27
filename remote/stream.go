package remote

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"unicode/utf8"
)

// The SDK's line scanner allows 10 MiB including the trailing newline.
const maxMessage = (10 << 20) - 1

var (
	errMessageSize    = errors.New("remote: message exceeds ACP size limit")
	errInvalidMessage = errors.New("remote: expected one UTF-8 JSON object")
)

// stream adapts one-message operations to the SDK's newline-delimited stream.
// Read and Write may block independently. Close never waits for either lock.
type stream struct {
	send    func([]byte) error
	receive func() ([]byte, error)
	stop    func() error

	readMu, writeMu sync.Mutex
	pending         bytes.Buffer
	partial         []byte
	closed          atomic.Bool
	once            sync.Once
	closeErr        error
}

func (s *stream) Close() error {
	s.once.Do(func() { s.closed.Store(true); s.closeErr = s.stop() })
	return s.closeErr
}

func checkMessage(b []byte) error {
	if len(b) > maxMessage {
		return errMessageSize
	}
	object := bytes.TrimSpace(b)
	if len(object) == 0 || object[0] != '{' || !utf8.Valid(b) || !json.Valid(b) {
		return errInvalidMessage
	}
	return nil
}

func (s *stream) Read(p []byte) (int, error) {
	s.readMu.Lock()
	defer s.readMu.Unlock()
	if len(p) == 0 {
		return 0, nil
	}
	if s.pending.Len() == 0 {
		if s.closed.Load() {
			return 0, io.ErrClosedPipe
		}
		b, err := s.receive()
		if err == nil {
			err = checkMessage(b)
		}
		if err != nil {
			_ = s.Close()
			return 0, err
		}
		// Compact without decoding numeric JSON-RPC ids into float64.
		if err := json.Compact(&s.pending, b); err != nil {
			return 0, errInvalidMessage
		}
		s.pending.WriteByte('\n')
	}
	return s.pending.Read(p)
}

func (s *stream) Write(p []byte) (int, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	written := 0
	for len(p) > 0 {
		if s.closed.Load() {
			return written, io.ErrClosedPipe
		}
		line, rest, complete := bytes.Cut(p, []byte{'\n'})
		if len(line) > maxMessage-len(s.partial) {
			_ = s.Close()
			return written, errMessageSize
		}
		if !complete {
			s.partial = append(s.partial, line...)
			return written + len(line), nil
		}
		consumed := len(line) + 1
		if len(s.partial) > 0 {
			line = append(s.partial, line...)
			s.partial = nil
		}
		err := checkMessage(line)
		if err == nil {
			err = s.send(line)
		}
		if err != nil {
			_ = s.Close()
			return written, err
		}
		written += consumed
		p = rest
	}
	return written, nil
}
