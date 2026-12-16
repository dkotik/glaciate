package glaciate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"testing"
)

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
	w.cursor = 1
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
