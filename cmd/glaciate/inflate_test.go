package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/dkotik/glaciate"
	"github.com/urfave/cli/v3"
	"lukechampine.com/blake3"
)

type recordingBatchWriter struct {
	groups   [][][]byte
	writeErr error
	closeErr error
	closed   bool
}

func (w *recordingBatchWriter) WriteBatches(batches [][]byte) error {
	w.groups = append(w.groups, batches)
	return w.writeErr
}

func (w *recordingBatchWriter) Close(ctx context.Context) error {
	w.closed = true
	if err := ctx.Err(); err != nil {
		return err
	}
	return w.closeErr
}

func TestInflate(t *testing.T) {
	t.Parallel()

	const capacity = glaciate.ShardDataLength*glaciate.BatchQuorum - glaciate.BatchPrefixLength
	tests := []struct {
		name       string
		length     int
		redundancy uint8
		fragmented bool
	}{
		{name: "empty", redundancy: 1},
		{name: "small", length: 100, redundancy: 1},
		{name: "one exact batch", length: capacity, redundancy: 1},
		{name: "eight exact batches", length: 8 * capacity, redundancy: 1},
		{name: "partial second group", length: 8*capacity + 1, redundancy: 2},
		{name: "two full groups", length: 16 * capacity, redundancy: 3},
		{name: "fragmented input", length: capacity + 1, redundancy: 1, fragmented: true},
		{name: "without parity", length: capacity + 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			data := make([]byte, tt.length)
			for i := range data {
				data[i] = byte(i)
			}
			var reader io.Reader = bytes.NewReader(data)
			if tt.fragmented {
				reader = iotest.OneByteReader(reader)
			}
			w := &recordingBatchWriter{}
			if err := inflate(t.Context(), w, reader, tt.redundancy); err != nil {
				t.Fatal(err)
			}
			if !w.closed {
				t.Fatal("writer was not finalized")
			}
			count := max(1, (len(data)+capacity-1)/capacity)
			if got, want := len(w.groups), (count+7)/8; got != want {
				t.Fatalf("groups = %d, want %d", got, want)
			}
			columns := glaciate.BatchQuorum + int(tt.redundancy)
			chunks := make([][]byte, count)
			for groupIndex, group := range w.groups {
				if got, want := len(group), min(8, count-8*groupIndex); got != want {
					t.Fatalf("group %d batches = %d, want %d", groupIndex, got, want)
				}
				for row, batch := range group {
					if len(batch) != columns*glaciate.ShardBodyLength {
						t.Fatalf("batch length = %d", len(batch))
					}
					for column := range columns {
						shard := batch[column*glaciate.ShardBodyLength : (column+1)*glaciate.ShardBodyLength]
						serialStart := glaciate.ShardDataLength + glaciate.ShardSerialInBatchEncodedLength
						serial := uint64(0)
						for _, b := range shard[serialStart : serialStart+glaciate.ShardBatchSerialEncodedLength] {
							serial = serial<<8 | uint64(b)
						}
						wantSerial := 8*groupIndex + (row-column%len(group)+len(group))%len(group)
						if serial != uint64(wantSerial) || shard[glaciate.ShardDataLength] != byte(column) {
							t.Fatalf("shard at (%d,%d) has batch/shard serial %d/%d, want %d/%d", row, column, serial, shard[glaciate.ShardDataLength], wantSerial, column)
						}
						if column < glaciate.BatchQuorum {
							if chunks[serial] == nil {
								chunks[serial] = make([]byte, glaciate.ShardDataLength*glaciate.BatchQuorum)
							}
							copy(chunks[serial][column*glaciate.ShardDataLength:], shard[:glaciate.ShardDataLength])
						}
					}
				}
			}
			var recovered []byte
			for i, chunk := range chunks {
				padding := int(binary.BigEndian.Uint16(chunk[glaciate.ChecksumLength+glaciate.HashLength:]))
				if i == len(chunks)-1 {
					if padding == 0 {
						t.Fatal("final batch is not marked")
					}
					padding--
				} else if padding != 0 {
					t.Fatal("nonfinal batch has padding marker")
				}
				recovered = append(recovered, chunk[glaciate.BatchPrefixLength:len(chunk)-padding]...)
				hash := blake3.Sum256(recovered)
				if !bytes.Equal(chunk[glaciate.ChecksumLength:glaciate.ChecksumLength+glaciate.HashLength], hash[:]) {
					t.Errorf("batch %d cumulative BLAKE3 is incorrect", i)
				}
				if got, want := binary.BigEndian.Uint32(chunk), crc32.Checksum(recovered, crc32.MakeTable(crc32.Castagnoli)); got != want {
					t.Errorf("batch %d cumulative CRC32C = %08x, want %08x", i, got, want)
				}
			}
			if !bytes.Equal(recovered, data) {
				t.Error("recovered data differs from source")
			}
		})
	}
}

func TestInflateErrors(t *testing.T) {
	t.Parallel()

	failure := errors.New("pipeline failed")
	tests := []struct {
		name       string
		readErr    error
		writeErr   error
		closeErr   error
		cancel     bool
		wantClosed bool
	}{
		{name: "reader", readErr: failure},
		{name: "writer", writeErr: failure},
		{name: "finalization", closeErr: failure, wantClosed: true},
		{name: "canceled", cancel: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			wantErr := failure
			if tt.cancel {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
				wantErr = context.Canceled
			}
			var reader io.Reader = bytes.NewReader(bytes.Repeat([]byte{'a'}, 20*glaciate.ShardDataLength*glaciate.BatchQuorum))
			if tt.readErr != nil {
				reader = iotest.ErrReader(tt.readErr)
			}
			w := &recordingBatchWriter{writeErr: tt.writeErr, closeErr: tt.closeErr}
			if err := inflate(ctx, w, reader, 1); !errors.Is(err, wantErr) {
				t.Errorf("inflate() = %v, want %v", err, wantErr)
			}
			if w.closed != tt.wantClosed {
				t.Errorf("writer finalized = %v, want %v", w.closed, tt.wantClosed)
			}
		})
	}
}

func TestCmdInflate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		explicit bool
		exists   bool
	}{
		{name: "default adjacent output"},
		{name: "explicit output", explicit: true},
		{name: "refuse existing output", explicit: true, exists: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			directory := t.TempDir()
			source := filepath.Join(directory, "source.txt")
			original := []byte("the source bytes must survive encoding")
			if err := os.WriteFile(source, original, 0o600); err != nil {
				t.Fatal(err)
			}
			output := source + ".gla"
			args := []string{"glaciate", "--redundancy", "20%"}
			if tt.explicit {
				output = filepath.Join(directory, "encoded.gla")
				args = append(args, "--output", output)
			}
			if tt.exists {
				if err := os.WriteFile(output, []byte("keep"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			outputFlag, redundancyFlag := *flagOutput, *flagRedundancy
			var stdout bytes.Buffer
			command := &cli.Command{
				Name: "glaciate", Flags: []cli.Flag{&outputFlag, &redundancyFlag},
				Writer: &stdout, ErrWriter: io.Discard, Action: cmdInflate,
			}
			err := command.Run(t.Context(), append(args, source))
			if tt.exists {
				if !errors.Is(err, os.ErrExist) {
					t.Fatalf("Run() = %v, want file-exists error", err)
				}
				if data, err := os.ReadFile(output); err != nil || string(data) != "keep" {
					t.Fatalf("existing output changed: %q, %v", data, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := os.ReadFile(output)
			if err != nil {
				t.Fatal(err)
			}
			// 20% of seven data shards rounds up to two parity shards.
			if len(encoded) != 9*glaciate.ShardLength {
				t.Fatalf("encoded length = %d, want %d", len(encoded), 9*glaciate.ShardLength)
			}
			table := crc32.MakeTable(crc32.Castagnoli)
			wantCRC := crc32.Checksum(original, table)
			var finalCRC [glaciate.ChecksumLength]byte
			binary.BigEndian.PutUint32(finalCRC[:], wantCRC)
			for start := 0; start < len(encoded); start += glaciate.ShardLength {
				shard := encoded[start : start+glaciate.ShardLength]
				if !strings.HasPrefix(string(shard), glaciate.ShardTelomeres) || !strings.HasSuffix(string(shard), glaciate.ShardTelomeres) {
					t.Fatal("missing shard telomeres")
				}
				crcStart := len(shard) - glaciate.ShardTelomeresLength - 2*glaciate.ChecksumLength
				if got := binary.BigEndian.Uint32(shard[crcStart:]); got != wantCRC {
					t.Errorf("final CRC32C = %08x, want %08x", got, wantCRC)
				}
				initial := crc32.Checksum(shard[glaciate.ShardTelomeresLength:glaciate.ShardTelomeresLength+glaciate.ShardDataLength], table)
				if got, want := binary.BigEndian.Uint32(shard[crcStart+glaciate.ChecksumLength:]), crc32.Update(initial, table, finalCRC[:]); got != want {
					t.Errorf("shard CRC32C = %08x, want %08x", got, want)
				}
			}
			if stdout.Len() != 0 {
				t.Error("encoded output was written to stdout")
			}
			if data, err := os.ReadFile(source); err != nil || !bytes.Equal(data, original) {
				t.Fatal("source file was changed")
			}
		})
	}
}
