package glaciate

import (
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

func TestBatchWriterCloseFinalizationErrors(t *testing.T) {
	t.Parallel()

	failure := errors.New("finalization failed")
	tests := []struct {
		name      string
		outputs   int
		failIndex int
		operation string
	}{
		{name: "single seek error", outputs: 1, operation: "seek"},
		{name: "single read error", outputs: 1, operation: "read"},
		{name: "single write error", outputs: 1, operation: "write"},
		{name: "first output error", outputs: 2, operation: "seek"},
		{name: "second output error", outputs: 2, failIndex: 1, operation: "read"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			outputs := make([]finalizeTestOutput, tt.outputs)
			destinations := make([]io.ReadWriteSeeker, tt.outputs)
			for i := range outputs {
				destinations[i] = &outputs[i]
			}
			w := NewMultiWriter(destinations...)
			shard := make([]byte, ShardBodyLength)
			binary.BigEndian.PutUint32(shard, 0x12345678)
			binary.BigEndian.PutUint16(shard[ChecksumLength+HashLength:], 1)
			if err := w.WriteBatches([][]byte{shard}); err != nil {
				t.Fatal(err)
			}
			for i := 1; i < len(outputs); i++ {
				if _, err := write(&outputs[i], make([]byte, ShardBodyLength)); err != nil {
					t.Fatal(err)
				}
			}
			failed := &outputs[tt.failIndex]
			switch tt.operation {
			case "seek":
				failed.failSeekAt, failed.seekErr = 1, failure
			case "read":
				failed.readErr = failure
			case "write":
				failed.writeErr = failure
			}
			if err := w.Close(t.Context()); !errors.Is(err, failure) {
				t.Errorf("Close() = %v, want %v", err, failure)
			}

		})
	}
}
