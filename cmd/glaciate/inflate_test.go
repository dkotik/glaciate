package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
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

type inflateTestReadSeeker struct {
	io.Reader
	io.Seeker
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
			source := bytes.NewReader(data)
			var reader io.ReadSeeker = source
			if tt.fragmented {
				reader = inflateTestReadSeeker{Reader: iotest.OneByteReader(source), Seeker: source}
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
			source := bytes.NewReader(bytes.Repeat([]byte{'a'}, 20*inflateBatchCapacity))
			var reader io.ReadSeeker = source
			if tt.readErr != nil {
				reader = inflateTestReadSeeker{Reader: iotest.ErrReader(tt.readErr), Seeker: source}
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

	const capacity = glaciate.BatchQuorum*glaciate.ShardDataLength - glaciate.BatchPrefixLength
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
			original := bytes.Repeat([]byte{'a'}, capacity)
			if err := os.WriteFile(source, original, 0o600); err != nil {
				t.Fatal(err)
			}
			output := source + ".gla"
			args := []string{"glaciate", "--redundancy", "15%"}
			if tt.explicit {
				output = filepath.Join(directory, "encoded.gla")
				args = append(args, "--output", output)
			}
			if tt.exists {
				if err := os.WriteFile(output, []byte("keep"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			outputFlag, redundancyFlag, splitFlag := *flagOutput, *flagRedundancy, *flagSplit
			var stdout bytes.Buffer
			command := &cli.Command{
				Name: "glaciate", Flags: []cli.Flag{&outputFlag, &redundancyFlag, &splitFlag},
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
			// One parity shard is sufficient for 15% growth including metadata and framing.
			if want := (glaciate.BatchQuorum + 1) * glaciate.ShardLength; len(encoded) != want {
				t.Fatalf("encoded length = %d, want %d", len(encoded), want)
			}
			if len(encoded)*100 < len(original)*115 {
				t.Errorf("encoded %d source bytes into %d bytes, want at least 15%% growth", len(original), len(encoded))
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
				initial := crc32.Checksum(shard[glaciate.ShardTelomeresLength:crcStart], table)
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

func TestSplitOutputPath(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		destination string
		index       int
		count       int
		want        string
	}{
		{name: "single output", destination: "source.txt.gla", index: 1, count: 1, want: "source.txt.gla"},
		{name: "single extensionless output", destination: "archive", index: 1, count: 1, want: "archive"},
		{name: "default extension", destination: "source.txt.gla", index: 1, count: 3, want: "source.txt.1of3.gla"},
		{name: "existing extension", destination: "archive.bin", index: 2, count: 3, want: "archive.2of3.bin"},
		{name: "no extension", destination: "archive", index: 3, count: 3, want: "archive.3of3.gla"},
		{name: "multiple extensions", destination: "archive.tar.gla", index: 1, count: 2, want: "archive.tar.1of2.gla"},
		{name: "directory with dot", destination: filepath.Join("dir.name", "archive"), index: 1, count: 2, want: filepath.Join("dir.name", "archive.1of2.gla")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := splitOutputPath(tt.destination, tt.index, tt.count); got != tt.want {
				t.Errorf("splitOutputPath() = %q, want %q", got, tt.want)
			}
		})
	}
}

func runSplitInflateCommand(t *testing.T, source string, args ...string) error {
	t.Helper()
	outputFlag, redundancyFlag, splitFlag := *flagOutput, *flagRedundancy, *flagSplit
	command := &cli.Command{
		Name: "glaciate", Flags: []cli.Flag{&outputFlag, &redundancyFlag, &splitFlag},
		Writer: io.Discard, ErrWriter: io.Discard, Action: cmdInflate,
	}
	return command.Run(t.Context(), append(append([]string{"glaciate", "--redundancy", "20%"}, args...), source))
}

func TestCmdInflateSplit(t *testing.T) {
	t.Parallel()

	const capacity = glaciate.ShardDataLength*glaciate.BatchQuorum - glaciate.BatchPrefixLength
	tests := []struct {
		name   string
		output string
		count  int
		length int
	}{
		{name: "default names", count: 3, length: 100},
		{name: "explicit extension", output: "archive.bin", count: 2, length: capacity + 1},
		{name: "explicit no extension", output: "archive", count: 3, length: 100},
		{name: "more files than shards", count: 12, length: 100},
		{name: "multiple interweaving groups", count: 3, length: 9*capacity + 17},
		{name: "empty source", count: 2},
		{name: "one output", output: "single.bin", count: 1, length: 100},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			directory := t.TempDir()
			source := filepath.Join(directory, "source.txt")
			original := make([]byte, tt.length)
			for i := range original {
				original[i] = byte(i)
			}
			if err := os.WriteFile(source, original, 0o600); err != nil {
				t.Fatal(err)
			}
			baselinePath := filepath.Join(directory, "baseline.gla")
			if err := runSplitInflateCommand(t, source, "--output", baselinePath); err != nil {
				t.Fatal(err)
			}
			baseline, err := os.ReadFile(baselinePath)
			if err != nil {
				t.Fatal(err)
			}
			args := []string{"--split", strconv.Itoa(tt.count)}
			if tt.output != "" {
				args = append(args, "--output", filepath.Join(directory, tt.output))
			}
			if err := runSplitInflateCommand(t, source, args...); err != nil {
				t.Fatal(err)
			}
			files := make([][]byte, tt.count)
			totalShards := len(baseline) / glaciate.ShardLength
			for i := range files {
				// Derive expected filenames independently of splitOutputPath.
				name := fmt.Sprintf("source.txt.%dof%d.gla", i+1, tt.count)
				if tt.output == "archive.bin" {
					name = fmt.Sprintf("archive.%dof%d.bin", i+1, tt.count)
				} else if tt.output == "archive" {
					name = fmt.Sprintf("archive.%dof%d.gla", i+1, tt.count)
				} else if tt.count == 1 {
					name = tt.output
				}
				files[i], err = os.ReadFile(filepath.Join(directory, name))
				if err != nil {
					t.Fatal(err)
				}
				wantShards := (totalShards + tt.count - 1 - i) / tt.count
				if got, want := len(files[i]), wantShards*glaciate.ShardLength; got != want {
					t.Fatalf("split %d length = %d, want %d", i+1, got, want)
				}
			}
			var reconstructed []byte
			for i := range totalShards {
				offset := (i / tt.count) * glaciate.ShardLength
				reconstructed = append(reconstructed, files[i%tt.count][offset:offset+glaciate.ShardLength]...)
			}
			if !bytes.Equal(reconstructed, baseline) {
				t.Error("split outputs do not reproduce the complete, finalized single-file encoding")
			}
			if got, err := os.ReadFile(source); err != nil || !bytes.Equal(got, original) {
				t.Fatal("source changed during split encoding")
			}
		})
	}
}

func TestCmdInflateSplitExistingOutput(t *testing.T) {
	t.Parallel()

	directory := t.TempDir()
	source := filepath.Join(directory, "source.txt")
	if err := os.WriteFile(source, []byte("source"), 0o600); err != nil {
		t.Fatal(err)
	}
	collision := source + ".2of3.gla"
	if err := os.WriteFile(collision, []byte("preserve"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := runSplitInflateCommand(t, source, "--split", "3"); !errors.Is(err, os.ErrExist) {
		t.Fatalf("Run() = %v, want file-exists error", err)
	}
	if got, err := os.ReadFile(collision); err != nil || string(got) != "preserve" {
		t.Fatal("existing output was modified")
	}
	for _, path := range []string{source + ".1of3.gla", source + ".3of3.gla"} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("partial output %s remains after creation failure: %v", path, err)
		}
	}
}
