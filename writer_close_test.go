package glaciate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"testing"
)

func TestBatchWriterFinalChecksum(t *testing.T) {
	t.Parallel()

	constructors := []struct {
		name string
		new  func(io.ReadWriteSeeker) BatchWriter
	}{
		{name: "single", new: NewWriter},
		{name: "multiple", new: func(output io.ReadWriteSeeker) BatchWriter {
			return NewMultiWriter(output, &testWriteSeeker{})
		}},
	}
	tests := []struct {
		name         string
		serial       byte
		padding      uint16
		write        bool
		zeroChecksum bool
		wantErr      error
	}{
		{name: "no shards", wantErr: io.ErrShortWrite},
		{name: "nonfinal batch", write: true, wantErr: io.ErrShortWrite},
		{name: "nonzero shard serial", write: true, serial: 1, padding: 1, wantErr: io.ErrShortWrite},
		{name: "final full batch", write: true, padding: 1},
		{name: "final padded batch", write: true, padding: 100},
		{name: "zero final checksum", write: true, padding: 1, zeroChecksum: true},
	}
	for _, constructor := range constructors {
		t.Run(constructor.name, func(t *testing.T) {
			t.Parallel()
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					t.Parallel()
					var output testWriteSeeker
					w := constructor.new(&output)
					wantChecksum := bytes.Repeat([]byte{0x42}, ChecksumLength)
					if tt.zeroChecksum {
						clear(wantChecksum)
					}
					if tt.write {
						shard := make([]byte, ShardBodyLength)
						copy(shard[:ChecksumLength], wantChecksum)
						copy(shard[ChecksumLength:], bytes.Repeat([]byte{0x99}, HashLength))
						shard[ShardDataLength] = tt.serial
						binary.BigEndian.PutUint16(shard[ChecksumLength+HashLength:], tt.padding)
						if err := w.WriteBatches([][]byte{shard}); err != nil {
							t.Fatal(err)
						}

					}
					if err := w.Close(t.Context()); !errors.Is(err, tt.wantErr) {
						t.Errorf("Close() = %v, want %v", err, tt.wantErr)
					}
					if tt.wantErr == nil {
						start := ShardLength - ShardTelomeresLength - 2*ChecksumLength
						if got := output.Bytes()[start : start+ChecksumLength]; !bytes.Equal(got, wantChecksum) {
							t.Errorf("final checksum = %x, want %x", got, wantChecksum)
						}
						got := binary.BigEndian.Uint32(output.Bytes()[start+ChecksumLength:])
						if want := crc32.Checksum(wantChecksum, castagnoliTable); got != want {
							t.Errorf("shard checksum = %08x, want %08x", got, want)
						}
					}
					var gotChecksum []byte
					switch w := w.(type) {
					case *writer:
						gotChecksum = w.lastBatchChecksum
					case *multiWriter:
						gotChecksum = w.lastBatchChecksum
					}
					if tt.wantErr != nil {
						wantChecksum = nil
					}
					if !bytes.Equal(gotChecksum, wantChecksum) {
						t.Errorf("lastBatchChecksum = %x, want %x", gotChecksum, wantChecksum)
					}
				})
			}
		})
	}
}
