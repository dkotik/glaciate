package glaciate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

func TestMultiWriterOutputSelection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		cursor  int
		wantErr error
	}{
		{name: "first output", cursor: 0},
		{name: "second output", cursor: 1},
		{name: "negative cursor", cursor: -1, wantErr: io.ErrClosedPipe},
		{name: "cursor past outputs", cursor: 2, wantErr: io.ErrClosedPipe},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var outputs [2]testWriteSeeker
			w := NewMultiWriter(&outputs[0], &outputs[1]).(*multiWriter)
			w.cursor = tt.cursor
			shard := make([]byte, ShardBodyLength)
			copy(shard[:ChecksumLength], bytes.Repeat([]byte{0x42}, ChecksumLength))
			binary.BigEndian.PutUint16(shard[ChecksumLength+HashLength:], 1)
			if err := w.WriteBatches([][]byte{shard}); !errors.Is(err, tt.wantErr) {
				t.Fatalf("WriteBatches() = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil {
				for i := range outputs {
					if outputs[i].Len() != 0 {
						t.Errorf("output %d received bytes for an invalid cursor", i)
					}
				}
				return
			}
			if got := w.lastBatchChecksum; !bytes.Equal(got, shard[:ChecksumLength]) {
				t.Errorf("lastBatchChecksum = %x, want %x", got, shard[:ChecksumLength])
			}
			more := make([]byte, ShardBodyLength)
			if err := w.WriteBatches([][]byte{more}); err != nil {
				t.Fatal(err)
			}

			want := append([]byte(ShardTelomeres), shard...)
			want = append(want, []byte(ShardTelomeres+ShardTelomeres)...)
			want = append(want, more...)
			want = append(want, []byte(ShardTelomeres)...)
			if !bytes.Equal(outputs[tt.cursor].Bytes(), want) {
				t.Error("selected output contains incorrect framing or payload")
			}
			if outputs[1-tt.cursor].Len() != 0 {
				t.Error("wrote to an output not selected by cursor")
			}
			if err := w.Close(t.Context()); err != nil {
				t.Fatalf("multi-writer did not retain its final checksum: %v", err)
			}
		})
	}
}
