package glaciate

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"testing"
	"testing/iotest"

	"lukechampine.com/blake3"
)

func TestEachPrefixedDataBatch(t *testing.T) {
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
			for batch, err := range EachPrefixedDataBatch(t.Context(), reader, NewCastagnoliHash()) {
				batches++
				if err != nil {
					t.Fatalf("batch %d: %v", batches, err)
				}
				if batches > wantBatches {
					t.Fatalf("received more than %d batches", wantBatches)
				}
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
