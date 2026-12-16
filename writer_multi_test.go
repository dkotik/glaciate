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
			var outputs [2]bytes.Buffer
			w := NewMultiWriter(&outputs[0], &outputs[1]).(*multiWriter)
			w.cursor = tt.cursor
			shard := make([]byte, ShardBodyLength)
			copy(shard[ChecksumLength:], bytes.Repeat([]byte{0x42}, HashLength))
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
			if got := w.lastBatchHash; !bytes.Equal(got, shard[ChecksumLength:ChecksumLength+HashLength]) {
				t.Errorf("lastBatchHash = %x, want %x", got, shard[ChecksumLength:ChecksumLength+HashLength])
			}
			if err := w.WriteBatches([][]byte{[]byte("more data")}); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("multi-writer did not retain its final hash: %v", err)
			}

			want := append([]byte(ShardTelomeres), shard...)
			want = append(want, []byte(ShardTelomeres+ShardTelomeres+"more data"+ShardTelomeres)...)
			if !bytes.Equal(outputs[tt.cursor].Bytes(), want) {
				t.Error("selected output contains incorrect framing or payload")
			}
			if outputs[1-tt.cursor].Len() != 0 {
				t.Error("wrote to an output not selected by cursor")
			}
		})
	}
}
