package glaciate

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

type limitedTestWriter struct {
	bytes.Buffer
	limit      int
	err        error
	calls      int
	failOnCall int
}

func (w *limitedTestWriter) Write(p []byte) (int, error) {
	w.calls++
	if w.limit >= 0 && len(p) > w.limit {
		p = p[:w.limit]
	}
	n, _ := w.Buffer.Write(p)
	if w.failOnCall == 0 || w.calls == w.failOnCall {
		return n, w.err
	}
	return n, nil
}

func TestWriterWrite(t *testing.T) {
	t.Parallel()

	failure := errors.New("output failed")
	tests := []struct {
		name      string
		input     string
		limit     int
		outputErr error
		want      string
		wantErr   error
		wantCalls int
	}{
		{name: "full write", input: "abcdefg", limit: -1, want: "abcdefg", wantCalls: 1},
		{name: "short writes retried", input: "abcdefg", limit: 2, want: "abcdefg", wantCalls: 4},
		{name: "one byte at a time", input: "abcdefg", limit: 1, want: "abcdefg", wantCalls: 7},
		{name: "no progress", input: "abcdefg", limit: 0, wantErr: io.ErrShortWrite, wantCalls: 1},
		{name: "error after partial write", input: "abcdefg", limit: 2, outputErr: failure, want: "ab", wantErr: failure, wantCalls: 1},
		{name: "immediate error", input: "abcdefg", limit: 0, outputErr: failure, wantErr: failure, wantCalls: 1},
		{name: "error with full write", input: "abcdefg", limit: -1, outputErr: failure, want: "abcdefg", wantErr: failure, wantCalls: 1},
		{name: "empty input", limit: -1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var other bytes.Buffer
			selected := &limitedTestWriter{limit: tt.limit, err: tt.outputErr}
			w := &multiWriter{cursor: 1, output: []io.Writer{&other, selected}}
			n, err := w.Write([]byte(tt.input))
			if n != len(tt.want) || !errors.Is(err, tt.wantErr) {
				t.Errorf("Write() = (%d, %v), want (%d, %v)", n, err, len(tt.want), tt.wantErr)
			}
			if got := selected.String(); got != tt.want {
				t.Errorf("output = %q, want %q", got, tt.want)
			}
			if selected.calls != tt.wantCalls {
				t.Errorf("write calls = %d, want %d", selected.calls, tt.wantCalls)
			}
			if other.Len() != 0 {
				t.Error("wrote to an output not selected by cursor")
			}
		})
	}
}

func TestMultiWriterWriteBatches(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		batches []string
		want    string
	}{
		{name: "nil batches"},
		{name: "empty batch", batches: []string{""}},
		{name: "one batch", batches: []string{"abc"}, want: "::::abc::::"},
		{name: "multiple batches", batches: []string{"abc", "def"}, want: "::::abc::::::::def::::"},
		{name: "skip empty batches", batches: []string{"", "abc", "", "def", ""}, want: "::::abc::::::::def::::"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			batches := make([][]byte, len(tt.batches))
			for i, batch := range tt.batches {
				batches[i] = []byte(batch)
			}
			var output bytes.Buffer
			if err := NewMultiWriter(&output).WriteBatches(batches); err != nil {
				t.Fatalf("WriteBatches() error = %v", err)
			}
			if got := output.String(); got != tt.want {
				t.Errorf("output = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestMultiWriterTelomeres(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		length int
		limit  int
	}{
		{name: "empty", limit: -1},
		{name: "short input", length: 7, limit: -1},
		{name: "one shard", length: ShardBodyLength, limit: -1},
		{name: "multiple shards", length: 3 * ShardBodyLength, limit: -1},
		{name: "partial final shard", length: ShardBodyLength + 7, limit: -1},
		{name: "short writes", length: 2 * ShardBodyLength, limit: 2},
		{name: "one byte writes", length: ShardBodyLength, limit: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			input := make([]byte, tt.length)
			for i := range input {
				input[i] = byte(i)
			}
			var want bytes.Buffer
			for start := 0; start < len(input); start += ShardBodyLength {
				want.WriteString(ShardTelomeres)
				want.Write(input[start:min(start+ShardBodyLength, len(input))])
				want.WriteString(ShardTelomeres)
			}
			output := &limitedTestWriter{limit: tt.limit}
			if err := NewMultiWriter(output).WriteBatches([][]byte{input}); err != nil {
				t.Fatalf("WriteBatches() error = %v", err)
			}
			if !bytes.Equal(output.Bytes(), want.Bytes()) {
				t.Error("output does not contain each shard body framed by telomeres")
			}
		})
	}
}

func TestMultiWriterTelomereErrors(t *testing.T) {
	t.Parallel()

	failure := errors.New("output failed")
	tests := []struct {
		name       string
		limit      int
		failOnCall int
		wantOutput string
	}{
		{name: "partial prefix", limit: 2, failOnCall: 1, wantOutput: "::"},
		{name: "complete prefix", limit: -1, failOnCall: 1, wantOutput: "::::"},
		{name: "partial body", limit: 2, failOnCall: 3, wantOutput: "::::ab"},
		{name: "partial suffix", limit: 2, failOnCall: 7, wantOutput: "::::abcdefg::"},
		{name: "complete suffix", limit: -1, failOnCall: 3, wantOutput: "::::abcdefg::::"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			output := &limitedTestWriter{limit: tt.limit, err: failure, failOnCall: tt.failOnCall}
			err := NewMultiWriter(output).WriteBatches([][]byte{[]byte("abcdefg"), []byte("must not be written")})
			if !errors.Is(err, failure) {
				t.Errorf("WriteBatches() error = %v, want %v", err, failure)
			}
			if output.calls != tt.failOnCall {
				t.Errorf("write calls = %d, want %d", output.calls, tt.failOnCall)
			}
			if got := output.String(); got != tt.wantOutput {
				t.Errorf("output = %q, want %q", got, tt.wantOutput)
			}
		})
	}
}

func TestWriterWithoutOutput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		input   []byte
		wantErr error
	}{
		{name: "nonempty input", input: []byte("data"), wantErr: io.ErrClosedPipe},
		{name: "empty input"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := NewMultiWriter().WriteBatches([][]byte{tt.input})
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("WriteBatches() error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}
