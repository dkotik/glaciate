package glaciate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"testing"
)

func TestMultiWriterFinalizeFiles(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		outputs int
		shards  int
	}{
		{name: "two files with uneven shard counts", outputs: 2, shards: 5},
		{name: "three files across calls and batches", outputs: 3, shards: 7},
		{name: "unused files", outputs: 3, shards: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			directory := t.TempDir()
			files := make([]*os.File, tt.outputs)
			destinations := make([]io.ReadWriteSeeker, tt.outputs)
			for i := range files {
				file, err := os.CreateTemp(directory, "output-*")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { file.Close() })
				files[i], destinations[i] = file, file
			}

			finalChecksum := []byte{0x12, 0x34, 0x56, 0x78}
			batches := make([][]byte, tt.shards)
			want := make([][]byte, tt.outputs)
			for i := range batches {
				body := bytes.Repeat([]byte{byte(i + 1)}, ShardBodyLength)
				if i == len(batches)-1 {
					copy(body, finalChecksum)
					body[ShardDataLength] = 0
					binary.BigEndian.PutUint16(body[ChecksumLength+HashLength:], 1)
				}
				finalOffset := len(body) - 2*ChecksumLength
				crcOffset := len(body) - ChecksumLength
				clear(body[finalOffset:])
				binary.BigEndian.PutUint32(body[crcOffset:], crc32.Checksum(body[:finalOffset], castagnoliTable))
				batches[i] = body

				expected := bytes.Clone(body)
				copy(expected[finalOffset:crcOffset], finalChecksum)
				binary.BigEndian.PutUint32(expected[crcOffset:], crc32.Checksum(expected[:crcOffset], castagnoliTable))
				destination := i % tt.outputs
				want[destination] = append(want[destination], ShardTelomeres...)
				want[destination] = append(want[destination], expected...)
				want[destination] = append(want[destination], ShardTelomeres...)
			}
			w := NewMultiWriter(destinations...)
			midpoint := len(batches) / 2
			if err := w.WriteBatches(batches[:midpoint]); err != nil {
				t.Fatal(err)
			}
			if err := w.WriteBatches(batches[midpoint:]); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(t.Context()); err != nil {
				t.Fatalf("Close() = %v", err)
			}
			for i, file := range files {
				if _, err := file.Stat(); err != nil {
					t.Errorf("Close() closed underlying file %d: %v", i, err)
				}
				got, err := os.ReadFile(file.Name())
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, want[i]) {
					t.Errorf("output %d differs from routed records with shared final checksum and updated shard CRCs (length %d, want %d)", i, len(got), len(want[i]))
				}
			}
		})
	}
}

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
			batches := make([][]byte, len(outputs))
			batches[0] = shard
			for i := 1; i < len(batches); i++ {
				batches[i] = make([]byte, ShardBodyLength)
			}
			if err := w.WriteBatches(batches); err != nil {
				t.Fatal(err)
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
