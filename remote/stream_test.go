package remote

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestStreamBoundaries(t *testing.T) {
	var sent []string
	s := &stream{
		send:    func(b []byte) error { sent = append(sent, string(b)); return nil },
		receive: func() ([]byte, error) { return []byte("{\r\n \"id\" : 9007199254740993\n}"), nil },
		stop:    func() error { return nil },
	}
	defer func() { _ = s.Close() }()
	for _, part := range []string{"{\"i", "d\":1}\n{\"id\":2}\n{"} {
		if n, err := io.WriteString(s, part); n != len(part) || err != nil {
			t.Fatalf("write %d: %v", n, err)
		}
	}
	if strings.Join(sent, ",") != "{\"id\":1},{\"id\":2}" {
		t.Fatalf("messages %q", sent)
	}
	if _, err := s.Read(nil); err != nil {
		t.Fatal(err)
	}
	var result bytes.Buffer
	for !strings.HasSuffix(result.String(), "\n") {
		var b [2]byte
		n, err := s.Read(b[:])
		if err != nil {
			t.Fatal(err)
		}
		result.Write(b[:n])
	}
	if got := result.String(); got != "{\"id\":9007199254740993}\n" {
		t.Fatal(got)
	}
}

func TestStreamFailures(t *testing.T) {
	for _, bad := range []string{"", "null", "[]", "{}{}", "{", "{\"id\":\"\xff\"}", strings.Repeat("a", maxMessage+1)} {
		s := &stream{receive: func() ([]byte, error) { return []byte(bad), nil }, stop: func() error { return nil }}
		buf := make([]byte, 1)
		if _, err := s.Read(buf); err == nil {
			t.Fatal("bad input accepted")
		}
		if _, err := s.Read(buf); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatal(err)
		}
		w := &stream{stop: func() error { return nil }}
		if n, err := io.WriteString(w, bad+"\n"); n != 0 || err == nil {
			t.Fatal("bad output accepted")
		}
		if _, err := io.WriteString(w, "{}\n"); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatal(err)
		}
	}
	max := append([]byte("{}"), bytes.Repeat([]byte(" "), maxMessage-2)...)
	if err := checkMessage(max); err != nil {
		t.Fatal(err)
	}
	sent := 0
	s := &stream{send: func([]byte) error {
		sent++
		if sent == 2 {
			return io.ErrUnexpectedEOF
		}
		return nil
	}, stop: func() error { return nil }}
	if n, err := io.WriteString(s, "{}\n{}\n{}\n"); n != 3 || !errors.Is(err, io.ErrUnexpectedEOF) || sent != 2 {
		t.Fatalf("n=%d err=%v sent=%d", n, err, sent)
	}
}
