package glaciate

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"testing"
)

type finalizeTestOutput struct {
	testWriteSeeker
	limit      int
	seekCalls  int
	failSeekAt int
	seekErr    error
	readErr    error
	writeErr   error
}

func (w *finalizeTestOutput) Read(p []byte) (int, error) {
	if w.readErr != nil {
		return 0, w.readErr
	}
	if w.offset >= int64(len(w.data)) {
		return 0, io.EOF
	}
	if w.limit > 0 && len(p) > w.limit {
		p = p[:w.limit]
	}
	n := copy(p, w.data[int(w.offset):])
	w.offset += int64(n)
	return n, nil
}

func (w *finalizeTestOutput) Write(p []byte) (int, error) {
	if w.writeErr != nil {
		return 0, w.writeErr
	}
	if w.limit > 0 && len(p) > w.limit {
		p = p[:w.limit]
	}
	return w.testWriteSeeker.Write(p)
}

func (w *finalizeTestOutput) Seek(offset int64, whence int) (int64, error) {
	w.seekCalls++
	if w.seekCalls == w.failSeekAt {
		return w.offset, w.seekErr
	}
	return w.testWriteSeeker.Seek(offset, whence)
}

func TestFinalize(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		shards   int
		checksum uint32
		limit    int
	}{
		{name: "empty output"},
		{name: "one shard", shards: 1, checksum: 0x12345678},
		{name: "multiple shards", shards: 3, checksum: 0x89abcdef},
		{name: "zero checksum", shards: 2},
		{name: "short reads and writes", shards: 3, checksum: 0x12345678, limit: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			original := make([]byte, tt.shards*ShardLength)
			want := make([]byte, len(original))
			var finalChecksum [ChecksumLength]byte
			binary.BigEndian.PutUint32(finalChecksum[:], tt.checksum)
			for i := range tt.shards {
				shard := original[i*ShardLength : (i+1)*ShardLength]
				copy(shard, ShardTelomeres)
				copy(shard[len(shard)-ShardTelomeresLength:], ShardTelomeres)
				bodyEnd := len(shard) - ShardTelomeresLength - 2*ChecksumLength
				body := shard[ShardTelomeresLength:bodyEnd]
				for j := range body {
					body[j] = byte(i + j)
				}
				checksumStart := bodyEnd + ChecksumLength
				binary.BigEndian.PutUint32(shard[checksumStart:], crc32.Checksum(body, castagnoliTable))
				expected := want[i*ShardLength : (i+1)*ShardLength]
				copy(expected, shard)
				copy(expected[bodyEnd:checksumStart], finalChecksum[:])
				// Independently hash the protected bytes and newly inserted checksum.
				binary.BigEndian.PutUint32(expected[checksumStart:], crc32.Checksum(expected[ShardTelomeresLength:checksumStart], castagnoliTable))
			}
			output := &finalizeTestOutput{
				testWriteSeeker: testWriteSeeker{data: original, offset: int64(len(original))},
				limit:           tt.limit,
			}
			if err := finalize(t.Context(), output, finalChecksum[:]); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(output.Bytes(), want) {
				t.Error("finalized output differs from expected; only the two checksum fields should change")
			}
		})
	}
}

func TestFinalizeErrors(t *testing.T) {
	t.Parallel()

	failure := errors.New("I/O failed")
	tests := []struct {
		name       string
		length     int
		checksum   []byte
		cancel     bool
		failSeekAt int
		readErr    error
		writeErr   error
		wantErr    error
	}{
		{name: "canceled", length: ShardLength, checksum: make([]byte, ChecksumLength), cancel: true, wantErr: context.Canceled},
		{name: "missing checksum", length: ShardLength},
		{name: "long checksum", length: ShardLength, checksum: make([]byte, ChecksumLength+1)},
		{name: "truncated shard", length: ShardLength - 1, checksum: make([]byte, ChecksumLength), wantErr: io.ErrUnexpectedEOF},
		{name: "seek end", length: ShardLength, checksum: make([]byte, ChecksumLength), failSeekAt: 1, wantErr: failure},
		{name: "seek start", length: ShardLength, checksum: make([]byte, ChecksumLength), failSeekAt: 2, wantErr: failure},
		{name: "seek final checksum", length: ShardLength, checksum: make([]byte, ChecksumLength), failSeekAt: 3, wantErr: failure},
		{name: "seek shard checksum", length: ShardLength, checksum: make([]byte, ChecksumLength), failSeekAt: 4, wantErr: failure},
		{name: "read checksum", length: ShardLength, checksum: make([]byte, ChecksumLength), readErr: failure, wantErr: failure},
		{name: "write checksum", length: ShardLength, checksum: make([]byte, ChecksumLength), writeErr: failure, wantErr: failure},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			if tt.cancel {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			output := &finalizeTestOutput{
				testWriteSeeker: testWriteSeeker{data: make([]byte, tt.length)},
				failSeekAt:      tt.failSeekAt,
				seekErr:         failure,
				readErr:         tt.readErr,
				writeErr:        tt.writeErr,
			}
			err := finalize(ctx, output, tt.checksum)
			if tt.wantErr == nil {
				if err == nil {
					t.Fatal("expected an invalid-checksum-length error")
				}
			} else if !errors.Is(err, tt.wantErr) {
				t.Errorf("finalize() = %v, want %v", err, tt.wantErr)
			}
		})
	}
}
