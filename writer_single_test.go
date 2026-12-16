package glaciate

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestSingleWriterWriteBatches(t *testing.T) {
	t.Parallel()

	failure := errors.New("output failed")
	body := bytes.Repeat([]byte{'a'}, ShardBodyLength)
	framedBody := ShardTelomeres + string(body) + ShardTelomeres
	tests := []struct {
		name       string
		batches    [][]byte
		limit      int
		outputErr  error
		failOnCall int
		want       string
		wantErr    error
	}{
		{name: "nil batches", limit: -1},
		{name: "empty batches", batches: [][]byte{nil, {}}, limit: -1},
		{name: "multiple batches", batches: [][]byte{[]byte("abc"), nil, []byte("def")}, limit: -1, want: "::::abc::::::::def::::"},
		{name: "multiple shards", batches: [][]byte{bytes.Repeat(body, 2)}, limit: -1, want: framedBody + framedBody},
		{name: "short body writes", batches: [][]byte{body}, limit: 4, want: framedBody},
		{name: "short prefix write", batches: [][]byte{body}, limit: 2, want: "::", wantErr: io.ErrShortWrite},
		{name: "no progress", batches: [][]byte{body}, limit: 0, wantErr: io.ErrShortWrite},
		{name: "prefix error", batches: [][]byte{body}, limit: 2, outputErr: failure, failOnCall: 1, want: "::", wantErr: failure},
		{name: "body error", batches: [][]byte{body, []byte("must not be written")}, limit: 4, outputErr: failure, failOnCall: 2, want: "::::aaaa", wantErr: failure},
		{name: "suffix error", batches: [][]byte{body, []byte("must not be written")}, limit: -1, outputErr: failure, failOnCall: 3, want: framedBody, wantErr: failure},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			output := &limitedTestWriter{limit: tt.limit, err: tt.outputErr, failOnCall: tt.failOnCall}
			if err := NewWriter(output).WriteBatches(tt.batches); !errors.Is(err, tt.wantErr) {
				t.Errorf("WriteBatches() error = %v, want %v", err, tt.wantErr)
			}
			if got := output.String(); got != tt.want {
				t.Errorf("output = %q, want %q", got, tt.want)
			}
			if tt.failOnCall > 0 && output.calls != tt.failOnCall {
				t.Errorf("write calls = %d, want %d", output.calls, tt.failOnCall)
			}
		})
	}
}

func TestSingleWriterWithoutOutput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		input   []byte
		wantErr error
	}{
		{name: "empty input"},
		{name: "nonempty input", input: []byte("data"), wantErr: io.ErrClosedPipe},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if err := NewWriter(nil).WriteBatches([][]byte{tt.input}); !errors.Is(err, tt.wantErr) {
				t.Errorf("WriteBatches() error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}
