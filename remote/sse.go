package remote

import (
	"bufio"
	"bytes"
	"errors"
	"io"
)

// scanEvents assembles a complete data field set before publishing it.
// End of stream is terminal. An unfinished event is never delivered.
func scanEvents(r io.Reader, emit func([]byte) error) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(nil, maxMessage+16)
	var data []byte
	first := true
	for scanner.Scan() {
		line := scanner.Bytes()
		if first {
			line = bytes.TrimPrefix(line, []byte{0xef, 0xbb, 0xbf})
			first = false
		}
		if len(line) == 0 {
			if len(data) > 0 {
				b := data[:len(data)-1]
				if err := checkMessage(b); err != nil {
					return err
				}
				if err := emit(b); err != nil {
					return err
				}
				data = nil
			}
			continue
		}
		field, value, _ := bytes.Cut(line, []byte(":"))
		if !bytes.Equal(field, []byte("data")) {
			continue
		}
		value = bytes.TrimPrefix(value, []byte(" "))
		if len(value) > maxMessage-len(data) {
			return errMessageSize
		}
		data = append(data, value...)
		data = append(data, '\n')
	}
	if err := scanner.Err(); err != nil {
		return transportError("SSE read", err)
	}
	if len(data) > 0 {
		return io.ErrUnexpectedEOF
	}
	return errors.New("remote: SSE stream disconnected")
}
