package batchinput

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"testing"
)

type readFunc func([]byte) (int, error)

func (f readFunc) Read(p []byte) (int, error) { return f(p) }

func TestReadTerminalError(t *testing.T) {
	t.Parallel()

	failure := errors.New("read failure")
	tests := []struct {
		name    string
		length  int
		readErr error
		final   bool
		wantErr error
	}{
		{name: "partial batch with EOF", length: 5, readErr: io.EOF, final: true},
		{name: "full batch with EOF", length: 32, readErr: io.EOF, final: true},
		{name: "partial batch with unexpected EOF", length: 5, readErr: io.ErrUnexpectedEOF, wantErr: io.ErrUnexpectedEOF},
		{name: "full batch with hard error", length: 32, readErr: failure, wantErr: failure},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			input := bytes.Repeat([]byte{0x7a}, tt.length)
			upstream := readFunc(func(dst []byte) (int, error) {
				n := copy(dst, input)
				input = input[n:]
				if len(input) > 0 {
					return n, nil
				}
				return n, tt.readErr
			})
			var dst [32]byte
			n, final, err := Read(t.Context(), bufio.NewReaderSize(upstream, 16), dst[:])
			if n != tt.length || final != tt.final || !errors.Is(err, tt.wantErr) {
				t.Errorf("Read() = %d, %t, %v; want %d, %t, %v", n, final, err, tt.length, tt.final, tt.wantErr)
			}
		})
	}
}
