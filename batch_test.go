package glaciate

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"testing"
	"testing/iotest"

	"github.com/klauspost/reedsolomon"
	"lukechampine.com/blake3"
)

func TestEachPrefixedChunk(t *testing.T) {
	const loremIpsumHash = "9d3e3da93b434352ede4a77522a016fa47e621e17c91ec07acbdd7d0fb45b1c1"

	t.Parallel()

	original, err := os.ReadFile("testdata/loremipsum.txt")
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprintf("%x", blake3.Sum256(original)); got != loremIpsumHash {
		t.Fatalf("fixture BLAKE3 = %s, want %s", got, loremIpsumHash)
	}

	const batchLength = ShardDataLength * BatchQuorum
	const dataLength = batchLength - BatchPrefixLength
	multiple := bytes.Repeat(original, 1+2*dataLength/len(original))
	tests := []struct {
		name       string
		data       []byte
		fragmented bool
	}{
		{name: "lorem ipsum", data: original},
		{name: "multiple batches with padding", data: multiple},
		{name: "one full batch", data: multiple[:dataLength]},
		{name: "two full batches", data: multiple[:2*dataLength]},
		{name: "short reader writes", data: multiple, fragmented: true},
		{name: "single byte", data: original[:1]},
		{name: "empty input"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var reader io.Reader = bytes.NewReader(tt.data)
			if tt.fragmented {
				reader = iotest.OneByteReader(reader)
			}
			wantBatches := (len(tt.data) + dataLength - 1) / dataLength
			var recovered []byte
			batches := 0
			for chunk, err := range EachPrefixedChunk(t.Context(), reader, NewCastagnoliHash()) {
				batches++
				if err != nil {
					t.Fatalf("batch %d: %v", batches, err)
				}
				if batches > wantBatches {
					t.Fatalf("received more than %d batches", wantBatches)
				}
				if wantSerial := uint64(batches - 1); chunk.BatchSerialNumber != wantSerial {
					t.Errorf("batch %d serial = %d, want %d", batches, chunk.BatchSerialNumber, wantSerial)
				}
				batch := chunk.Chunk
				if len(batch) != batchLength {
					t.Fatalf("batch %d length = %d, want %d", batches, len(batch), batchLength)
				}

				padding := int(binary.BigEndian.Uint16(batch[ChecksumLength+HashLength : BatchPrefixLength]))
				wantData := min(dataLength, len(tt.data)-len(recovered))
				if wantPadding := dataLength - wantData; padding != wantPadding {
					t.Fatalf("batch %d padding = %d, want %d", batches, padding, wantPadding)
				}
				end := len(batch) - padding
				if !bytes.Equal(batch[end:], make([]byte, padding)) {
					t.Errorf("batch %d padding is not zero-filled", batches)
				}

				recovered = append(recovered, batch[BatchPrefixLength:end]...)
				wantHash := blake3.Sum256(tt.data[:len(recovered)])
				if got := batch[ChecksumLength : ChecksumLength+HashLength]; !bytes.Equal(got, wantHash[:]) {
					t.Errorf("batch %d cumulative BLAKE3 = %x, want %x", batches, got, wantHash)
				}
			}

			if batches != wantBatches {
				t.Errorf("batch count = %d, want %d", batches, wantBatches)
			}
			if !bytes.Equal(recovered, tt.data) {
				t.Error("recovered data differs from original")
			}
			if got, want := blake3.Sum256(recovered), blake3.Sum256(tt.data); got != want {
				t.Errorf("recovered BLAKE3 = %x, want %x", got, want)
			}
		})
	}
}

func TestNewBatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		redundancy uint8
	}{
		{name: "no parity", redundancy: 0},
		{name: "one parity shard", redundancy: 1},
		{name: "two parity shards", redundancy: 2},
		{name: "maximum shard count", redundancy: 256 - BatchQuorum},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			chunk := PrefixedChunk{
				BatchSerialNumber: 42,
				Chunk:             make([]byte, BatchQuorum*ShardDataLength),
			}
			for i := range chunk.Chunk {
				chunk.Chunk[i] = byte(i*31 + i/ShardDataLength)
			}
			original := bytes.Clone(chunk.Chunk)
			batch, err := NewBatch(chunk, tt.redundancy)
			if err != nil {
				t.Fatal(err)
			}
			if want := BatchQuorum + int(tt.redundancy); len(batch) != want {
				t.Fatalf("batch length = %d, want %d", len(batch), want)
			}
			shards := make([][]byte, len(batch))
			table := crc32.MakeTable(crc32.Castagnoli)
			for i, shard := range batch {
				if len(shard.Data) != ShardDataLength {
					t.Fatalf("shard %d length = %d, want %d", i, len(shard.Data), ShardDataLength)
				}
				if shard.ShardSerial != uint8(i) || shard.BatchSerial != chunk.BatchSerialNumber {
					t.Errorf("shard %d has incorrect serial numbers: shard %d, batch %d", i, shard.ShardSerial, shard.BatchSerial)
				}
				if want := crc32.Checksum(shard.Data, table); shard.Checksum != want {
					t.Errorf("shard %d checksum = %08x, want %08x", i, shard.Checksum, want)
				}
				shards[i] = shard.Data
			}
			if !bytes.Equal(bytes.Join(shards[:BatchQuorum], nil), original) {
				t.Fatal("batch data differs from the original chunk")
			}
			if !bytes.Equal(chunk.Chunk, original) {
				t.Error("NewBatch modified the input chunk")
			}
			if tt.redundancy == 0 {
				return
			}
			encoder, err := reedsolomon.New(BatchQuorum, int(tt.redundancy))
			if err != nil {
				t.Fatal(err)
			}
			if valid, err := encoder.Verify(shards); err != nil || !valid {
				t.Fatalf("Verify() = (%v, %v), want (true, nil)", valid, err)
			}
			for i := range min(int(tt.redundancy), BatchQuorum) {
				shards[i] = nil
			}
			if err := encoder.ReconstructData(shards); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(bytes.Join(shards[:BatchQuorum], nil), original) {
				t.Error("reconstructed data differs from the original chunk")
			}
		})
	}
}

func TestNewBatchInvalidInput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		length     int
		redundancy uint8
	}{
		{name: "missing chunk", redundancy: 1},
		{name: "short chunk", length: BatchQuorum*ShardDataLength - 1, redundancy: 1},
		{name: "long chunk", length: BatchQuorum*ShardDataLength + 1, redundancy: 1},
		{name: "too many shards", length: BatchQuorum * ShardDataLength, redundancy: 257 - BatchQuorum},
		{name: "maximum uint8 redundancy", length: BatchQuorum * ShardDataLength, redundancy: 255},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			batch, err := NewBatch(PrefixedChunk{Chunk: make([]byte, tt.length)}, tt.redundancy)
			if err == nil || batch != nil {
				t.Errorf("NewBatch() = (%v, %v), want (nil, error)", batch, err)
			}
		})
	}
}
