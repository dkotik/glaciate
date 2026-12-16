package glaciate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"testing"
)

// testWriteSeeker keeps writer tests in memory while supporting output rewrites.
type testWriteSeeker struct {
	data   []byte
	offset int64
}

func (w *testWriteSeeker) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	end := int(w.offset) + len(p)
	if end > len(w.data) {
		w.data = append(w.data, make([]byte, end-len(w.data))...)
	}
	copy(w.data[int(w.offset):end], p)
	w.offset = int64(end)
	return len(p), nil
}

func (w *testWriteSeeker) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if w.offset >= int64(len(w.data)) {
		return 0, io.EOF
	}
	n := copy(p, w.data[int(w.offset):])
	w.offset += int64(n)
	return n, nil
}

func (w *testWriteSeeker) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		offset += w.offset
	case io.SeekEnd:
		offset += int64(len(w.data))
	default:
		return w.offset, errors.New("invalid seek origin")
	}
	if offset < 0 {
		return w.offset, errors.New("negative seek offset")
	}
	w.offset = offset
	return offset, nil
}

func (w *testWriteSeeker) Bytes() []byte  { return w.data }
func (w *testWriteSeeker) Len() int       { return len(w.data) }
func (w *testWriteSeeker) String() string { return string(w.data) }

type limitedTestWriter struct {
	testWriteSeeker
	limit      int
	err        error
	calls      int
	failOnCall int
	failLimit  int
}

func (w *limitedTestWriter) Write(p []byte) (int, error) {
	w.calls++
	if w.limit >= 0 && len(p) > w.limit {
		p = p[:w.limit]
	}
	if w.calls == w.failOnCall && w.failLimit > 0 && len(p) > w.failLimit {
		p = p[:w.failLimit]
	}
	n, _ := w.testWriteSeeker.Write(p)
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
		{name: "full write", input: "abcdefg", limit: -1, want: "::::abcdefg::::", wantCalls: 3},
		{name: "short body writes retried", input: "abcdefg", limit: 4, want: "::::abcdefg::::", wantCalls: 4},
		{name: "short marker write", input: "abcdefg", limit: 1, want: ":", wantErr: io.ErrShortWrite, wantCalls: 1},
		{name: "no progress", input: "abcdefg", limit: 0, wantErr: io.ErrShortWrite, wantCalls: 1},
		{name: "error after partial marker", input: "abcdefg", limit: 2, outputErr: failure, want: "::", wantErr: failure, wantCalls: 1},
		{name: "immediate error", input: "abcdefg", limit: 0, outputErr: failure, wantErr: failure, wantCalls: 1},
		{name: "error with full marker", input: "abcdefg", limit: -1, outputErr: failure, want: "::::", wantErr: failure, wantCalls: 1},
		{name: "empty input", limit: -1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			selected := &limitedTestWriter{limit: tt.limit, err: tt.outputErr}
			w := &writer{output: selected}
			err := w.WriteBatches([][]byte{[]byte(tt.input)})
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("WriteBatches() error = %v, want %v", err, tt.wantErr)
			}
			if got := selected.String(); got != tt.want {
				t.Errorf("output = %q, want %q", got, tt.want)
			}
			if selected.calls != tt.wantCalls {
				t.Errorf("write calls = %d, want %d", selected.calls, tt.wantCalls)
			}

		})
	}
}

func TestMultiWriterWriteBatches(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		batches []string
		want    [2]string
	}{
		{name: "nil batches"},
		{name: "empty batch", batches: []string{""}},
		{name: "one batch", batches: []string{"abc"}, want: [2]string{"::::abc::::", ""}},
		{name: "multiple batches", batches: []string{"abc", "def"}, want: [2]string{"::::abc::::", "::::def::::"}},
		{name: "skip empty batches", batches: []string{"", "abc", "", "def", ""}, want: [2]string{"::::abc::::", "::::def::::"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			batches := make([][]byte, len(tt.batches))
			for i, batch := range tt.batches {
				batches[i] = []byte(batch)
			}
			var outputs [2]testWriteSeeker
			if err := NewMultiWriter(&outputs[0], &outputs[1]).WriteBatches(batches); err != nil {
				t.Fatalf("WriteBatches() error = %v", err)
			}
			for i := range outputs {
				if got := outputs[i].String(); got != tt.want[i] {
					t.Errorf("output %d = %q, want %q", i, got, tt.want[i])
				}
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
		{name: "short body writes", length: 2 * ShardBodyLength, limit: ShardTelomeresLength},
		{name: "uneven short body writes", length: ShardBodyLength, limit: ShardTelomeresLength + 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			input := make([]byte, tt.length)
			for i := range input {
				input[i] = byte(i)
			}
			var want [2]bytes.Buffer
			for start := 0; start < len(input); start += ShardBodyLength {
				destination := &want[(start/ShardBodyLength)%len(want)]
				destination.WriteString(ShardTelomeres)
				destination.Write(input[start:min(start+ShardBodyLength, len(input))])
				destination.WriteString(ShardTelomeres)
			}
			outputs := [2]*limitedTestWriter{{limit: tt.limit}, {limit: tt.limit}}
			if err := NewMultiWriter(outputs[0], outputs[1]).WriteBatches([][]byte{input}); err != nil {
				t.Fatalf("WriteBatches() error = %v", err)
			}
			for i := range outputs {
				if !bytes.Equal(outputs[i].Bytes(), want[i].Bytes()) {
					t.Errorf("output %d does not contain its shard bodies framed by telomeres", i)
				}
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
		failLimit  int
		wantOutput string
	}{
		{name: "partial prefix", limit: 2, failOnCall: 1, wantOutput: "::"},
		{name: "complete prefix", limit: -1, failOnCall: 1, wantOutput: "::::"},
		{name: "partial body", limit: -1, failOnCall: 2, failLimit: 2, wantOutput: "::::ab"},
		{name: "partial suffix", limit: -1, failOnCall: 3, failLimit: 2, wantOutput: "::::abcdefg::"},
		{name: "complete suffix", limit: -1, failOnCall: 3, wantOutput: "::::abcdefg::::"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			output := &limitedTestWriter{limit: tt.limit, err: failure, failOnCall: tt.failOnCall, failLimit: tt.failLimit}
			err := NewMultiWriter(output, &testWriteSeeker{}).WriteBatches([][]byte{[]byte("abcdefg"), []byte("must not be written")})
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

func TestNewMultiWriterWithoutOutput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		outputs []io.ReadWriteSeeker
	}{
		{name: "nil outputs"},
		{name: "empty outputs", outputs: []io.ReadWriteSeeker{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			defer func() {
				if got := recover(); got != "empty output" {
					t.Errorf("NewMultiWriter() panic = %v, want %q", got, "empty output")
				}
			}()
			NewMultiWriter(tt.outputs...)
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
			w := &multiWriter{}
			err := w.WriteBatches([][]byte{tt.input})
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("WriteBatches() error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestWrite(t *testing.T) {
	t.Parallel()

	final := make([]byte, ShardBodyLength)
	wantChecksum := bytes.Repeat([]byte{0x42}, ChecksumLength)
	copy(final[:ChecksumLength], wantChecksum)
	copy(final[ChecksumLength:], bytes.Repeat([]byte{0x99}, HashLength))
	binary.BigEndian.PutUint16(final[ChecksumLength+HashLength:], 1)
	failure := errors.New("output failed")
	tests := []struct {
		name       string
		input      []byte
		limit      int
		failOnCall int

		wantChecksum []byte
		wantErr      error
	}{
		{name: "empty", limit: -1},
		{name: "nonfinal shard", input: make([]byte, ShardBodyLength), limit: -1},
		{name: "final shard", input: final, limit: -1, wantChecksum: wantChecksum},
		{name: "final followed by nonfinal", input: append(bytes.Clone(final), make([]byte, ShardBodyLength)...), limit: -1, wantChecksum: wantChecksum},
		{name: "short marker write", input: final, limit: 2, wantErr: io.ErrShortWrite},
		{name: "body error", input: final, limit: -1, failOnCall: 2, wantErr: failure},
		{name: "suffix error", input: final, limit: -1, failOnCall: 3, wantErr: failure},
		{name: "error after final shard", input: append(bytes.Clone(final), final...), limit: -1, failOnCall: 4, wantChecksum: wantChecksum, wantErr: failure},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			output := &limitedTestWriter{limit: tt.limit, failOnCall: tt.failOnCall}
			if tt.failOnCall != 0 {
				output.err = failure
			}
			checksum, err := write(output, tt.input)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("write() error = %v, want %v", err, tt.wantErr)
			}
			if err == nil {
				var want bytes.Buffer
				for start := 0; start < len(tt.input); start += ShardBodyLength {
					want.WriteString(ShardTelomeres)
					want.Write(tt.input[start:min(start+ShardBodyLength, len(tt.input))])
					want.WriteString(ShardTelomeres)
				}
				if !bytes.Equal(output.Bytes(), want.Bytes()) {
					t.Error("output does not contain the entire input framed by telomeres")
				}
			}
			if !bytes.Equal(checksum, tt.wantChecksum) {
				t.Errorf("checksum = %x, want %x", checksum, tt.wantChecksum)
			}
		})
	}
}

func TestMultiWriterChecksumAcrossOutputs(t *testing.T) {
	t.Parallel()

	var first, second testWriteSeeker
	w := NewMultiWriter(&first, &second).(*multiWriter)
	final := make([]byte, ShardBodyLength)
	binary.BigEndian.PutUint32(final, 0x12345678)
	binary.BigEndian.PutUint16(final[ChecksumLength+HashLength:], 1)
	if err := w.WriteBatches([][]byte{final}); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteBatches([][]byte{make([]byte, ShardBodyLength)}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(t.Context()); err != nil {
		t.Fatalf("Close() = %v after final checksum was written to another output", err)
	}
	for i, output := range []*testWriteSeeker{&first, &second} {
		start := ShardLength - ShardTelomeresLength - 2*ChecksumLength
		if got := binary.BigEndian.Uint32(output.Bytes()[start:]); got != 0x12345678 {
			t.Errorf("output %d final checksum = %08x, want 12345678", i, got)
		}
		got := binary.BigEndian.Uint32(output.Bytes()[start+ChecksumLength:])
		if want := crc32.Checksum(final[:ChecksumLength], castagnoliTable); got != want {
			t.Errorf("output %d shard checksum = %08x, want %08x", i, got, want)
		}
	}
	if first.Len() != ShardLength || second.Len() != ShardLength {
		t.Errorf("output lengths = (%d, %d), want (%d, %d)", first.Len(), second.Len(), ShardLength, ShardLength)
	}
}
