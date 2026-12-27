package remote

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
)

func TestSSEFraming(t *testing.T) {
	var messages []string
	err := scanEvents(iotest.OneByteReader(strings.NewReader("\ufeff: hello\r\nevent: message\r\ndata: {\r\ndata: \"id\":1}\r\n\r\n: ping\n\ndata:{}\n\ndata: {\"incomplete\": true}")), func(b []byte) error { messages = append(messages, string(b)); return nil })
	if !errors.Is(err, io.ErrUnexpectedEOF) || strings.Join(messages, "|") != "{\n\"id\":1}|{}" {
		t.Fatalf("%v %q", err, messages)
	}
	for _, bad := range []string{"[]", "[{}]", "{", "{\"x\":\"\xff\"}"} {
		err := scanEvents(strings.NewReader("data: "+bad+"\n\n"), func([]byte) error { t.Fatal("delivered invalid SSE"); return nil })
		if !errors.Is(err, errInvalidMessage) {
			t.Fatal(err)
		}
	}
}

func TestHTTPInitializeRPCError(t *testing.T) {
	const failure = `{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"unsupported"}}`
	stream, lines, _ := openHTTPTest(t, true, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" {
			t.Error("unexpected request", r.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, failure)
	})
	if _, err := io.WriteString(stream, httpInitRequest+"\n"); err != nil {
		t.Fatal(err)
	}
	if got := nextHTTPLine(t, lines); got.data != failure+"\n" || got.err != nil {
		t.Fatal(got)
	}
	if _, err := io.WriteString(stream, httpInitRequest+"\n"); err == nil {
		t.Fatal("retried rejected connection")
	}
}

func TestSSELimitsAndCancellation(t *testing.T) {
	err := scanEvents(strings.NewReader("data:{}\n\ndata:{}\n\n"), func([]byte) error { return io.ErrClosedPipe })
	if !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
	// The limit applies to an entire event, even across many short lines.
	err = scanEvents(strings.NewReader(strings.Repeat("data:"+strings.Repeat("x", 1024)+"\n", maxMessage/1024+1)+"\n"), func([]byte) error { t.Fatal("oversized SSE event delivered"); return nil })
	if !errors.Is(err, errMessageSize) {
		t.Fatal(err)
	}
}
