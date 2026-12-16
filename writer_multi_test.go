package glaciate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

func TestMultiWriterRoundRobin(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		calls [][]int
		want  [][]int
	}{
		{name: "shards within batch", calls: [][]int{{3 * ShardBodyLength}}, want: [][]int{{0, 2}, {1}}},
		{name: "across calls", calls: [][]int{{ShardBodyLength}, {2 * ShardBodyLength}, {ShardBodyLength}}, want: [][]int{{0, 2}, {1, 3}}},
		{name: "across batch boundaries", calls: [][]int{{2 * ShardBodyLength, ShardBodyLength, 2 * ShardBodyLength}}, want: [][]int{{0, 3}, {1, 4}, {2}}},
		{name: "skip empty batches and calls", calls: [][]int{nil, {0, ShardBodyLength, 0}, {}, {0, 0}, {ShardBodyLength, 0, ShardBodyLength, 0}}, want: [][]int{{0, 2}, {1}}},
		{name: "short final records stay separate", calls: [][]int{{ShardBodyLength + 7, 3}, {ShardBodyLength + 1}}, want: [][]int{{0, 2, 4}, {1, 3}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			outputs := make([]testWriteSeeker, len(tt.want))
			destinations := make([]io.ReadWriteSeeker, len(outputs))
			for i := range outputs {
				destinations[i] = &outputs[i]
			}
			w := NewMultiWriter(destinations...)
			var records [][]byte
			for _, call := range tt.calls {
				batches := make([][]byte, len(call))
				for i, length := range call {
					for length > 0 {
						body := bytes.Repeat([]byte{byte(len(records) + 1)}, min(length, ShardBodyLength))
						records = append(records, body)
						batches[i] = append(batches[i], body...)
						length -= len(body)
					}
				}
				if err := w.WriteBatches(batches); err != nil {
					t.Fatalf("WriteBatches() = %v", err)
				}
			}
			for i, routed := range tt.want {
				var want bytes.Buffer
				for _, record := range routed {
					want.WriteString(ShardTelomeres)
					want.Write(records[record])
					want.WriteString(ShardTelomeres)
				}
				if !bytes.Equal(outputs[i].Bytes(), want.Bytes()) {
					t.Errorf("output %d does not contain records %v with framing", i, routed)
				}
			}
		})
	}
}

func TestMultiWriterRoutingErrors(t *testing.T) {
	t.Parallel()

	failure := errors.New("output failed")
	tests := []struct {
		name       string
		priorShard bool
		limit      int
		failOnCall int
		wantErr    error
	}{
		{name: "short prefix", limit: 2, wantErr: io.ErrShortWrite},
		{name: "prefix error", limit: -1, failOnCall: 1, wantErr: failure},
		{name: "body error", limit: -1, failOnCall: 2, wantErr: failure},
		{name: "suffix error", limit: -1, failOnCall: 3, wantErr: failure},
		{name: "retain checksum before later prefix error", priorShard: true, limit: -1, failOnCall: 1, wantErr: failure},
		{name: "retain checksum before later body error", priorShard: true, limit: -1, failOnCall: 2, wantErr: failure},
		{name: "retain checksum before later suffix error", priorShard: true, limit: -1, failOnCall: 3, wantErr: failure},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			failed := &limitedTestWriter{limit: tt.limit, failOnCall: tt.failOnCall}
			if tt.failOnCall != 0 {
				failed.err = failure
			}
			var first, untouched testWriteSeeker
			w := &multiWriter{output: []io.ReadWriteSeeker{failed, &untouched}}
			shard := make([]byte, ShardBodyLength)
			binary.BigEndian.PutUint32(shard, 0x12345678)
			binary.BigEndian.PutUint16(shard[ChecksumLength+HashLength:], 1)
			batch := bytes.Clone(shard)
			var wantChecksum []byte
			wantCursor := 0
			if tt.priorShard {
				w.output = []io.ReadWriteSeeker{&first, failed, &untouched}
				batch = append(batch, shard...)
				wantChecksum = shard[:ChecksumLength]
				wantCursor = 1
			}
			batch = append(batch, shard...)
			if err := w.WriteBatches([][]byte{batch, shard}); !errors.Is(err, tt.wantErr) {
				t.Fatalf("WriteBatches() = %v, want %v", err, tt.wantErr)
			}
			if w.cursor != wantCursor {
				t.Errorf("cursor = %d, want failed output %d", w.cursor, wantCursor)
			}
			if !bytes.Equal(w.lastBatchChecksum, wantChecksum) {
				t.Errorf("lastBatchChecksum = %x, want %x", w.lastBatchChecksum, wantChecksum)
			}
			if untouched.Len() != 0 {
				t.Error("wrote to an output after the failed record")
			}
			if tt.priorShard && first.Len() != ShardLength {
				t.Errorf("first output length = %d, want %d", first.Len(), ShardLength)
			}
		})
	}
}

func TestMultiWriterEmptyInvalidCursor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		cursor int
	}{
		{name: "negative", cursor: -1},
		{name: "past outputs", cursor: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			w := &multiWriter{cursor: tt.cursor, output: []io.ReadWriteSeeker{&testWriteSeeker{}, &testWriteSeeker{}}}
			for _, batches := range [][][]byte{nil, {}, {nil, {}}} {
				if err := w.WriteBatches(batches); err != nil {
					t.Errorf("WriteBatches(%v) = %v for empty input", batches, err)
				}
			}
			if w.cursor != tt.cursor {
				t.Errorf("empty input moved cursor to %d, want %d", w.cursor, tt.cursor)
			}
		})
	}
}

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

			for i, body := range [][]byte{shard, more} {
				want := append([]byte(ShardTelomeres), body...)
				want = append(want, []byte(ShardTelomeres)...)
				if !bytes.Equal(outputs[(tt.cursor+i)%len(outputs)].Bytes(), want) {
					t.Errorf("record %d routed with incorrect framing or payload", i)
				}
			}
			if err := w.Close(t.Context()); err != nil {
				t.Fatalf("multi-writer did not retain its final checksum: %v", err)
			}
		})
	}
}
