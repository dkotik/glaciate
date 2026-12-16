package glaciate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

func TestBatchWriterFinalHash(t *testing.T) {
	t.Parallel()

	constructors := []struct {
		name string
		new  func(io.Writer) BatchWriter
	}{
		{name: "single", new: NewWriter},
		{name: "multiple", new: func(output io.Writer) BatchWriter {
			return NewMultiWriter(output, io.Discard)
		}},
	}
	tests := []struct {
		name    string
		serial  byte
		padding uint16
		write   bool
		wantErr error
	}{
		{name: "no shards", wantErr: io.ErrShortWrite},
		{name: "nonfinal batch", write: true, wantErr: io.ErrShortWrite},
		{name: "nonzero shard serial", write: true, serial: 1, padding: 1, wantErr: io.ErrShortWrite},
		{name: "final full batch", write: true, padding: 1},
		{name: "final padded batch", write: true, padding: 100},
	}
	for _, constructor := range constructors {
		t.Run(constructor.name, func(t *testing.T) {
			t.Parallel()
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					t.Parallel()
					var output bytes.Buffer
					w := constructor.new(&output)
					wantHash := bytes.Repeat([]byte{0x42}, HashLength)
					if tt.write {
						shard := make([]byte, ShardBodyLength)
						copy(shard[ChecksumLength:], wantHash)
						shard[ShardDataLength] = tt.serial
						binary.BigEndian.PutUint16(shard[ChecksumLength+HashLength:], tt.padding)
						if err := w.WriteBatches([][]byte{shard}); err != nil {
							t.Fatal(err)
						}

					}
					if err := w.Close(); !errors.Is(err, tt.wantErr) {
						t.Errorf("Close() = %v, want %v", err, tt.wantErr)
					}
					var gotHash []byte
					switch w := w.(type) {
					case *writer:
						gotHash = w.lastBatchHash
					case *multiWriter:
						gotHash = w.lastBatchHash
					}
					if tt.wantErr != nil {
						wantHash = nil
					}
					if !bytes.Equal(gotHash, wantHash) {
						t.Errorf("lastBatchHash = %x, want %x", gotHash, wantHash)
					}
				})
			}
		})
	}
}
