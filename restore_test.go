package glaciate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/klauspost/reedsolomon"
)

const restoreTestBatchCapacity = BatchQuorum*ShardDataLength - BatchPrefixLength

func restoreTestOriginal(size int) []byte {
	original := make([]byte, size)
	for i := range original {
		original[i] = byte(i ^ (i >> 8) ^ (i >> 16))
	}
	return original
}

func restoreTestShards(t *testing.T, original []byte, redundancy uint8, interweave bool) []Shard {
	t.Helper()
	ctx := t.Context()
	checksum := NewCastagnoliHash()
	var batches [][]byte
	for chunk, err := range EachPrefixedChunk(ctx, bytes.NewReader(original), checksum) {
		if err != nil {
			t.Fatal(err)
		}
		binary.BigEndian.PutUint32(chunk.Chunk[:ChecksumLength], checksum.Sum32())
		batch, err := NewBatch(chunk, redundancy)
		if err != nil {
			t.Fatal(err)
		}
		batches = append(batches, batch)
	}
	if interweave {
		Interweave(batches, BatchQuorum+redundancy)
	}
	var output testWriteSeeker
	writer := NewWriter(&output)
	if err := writer.WriteBatches(batches); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(ctx); err != nil {
		t.Fatal(err)
	}
	var shards []Shard
	for shard, err := range EachShard(ctx, bytes.NewReader(output.Bytes())) {
		if err != nil {
			t.Fatal(err)
		}
		shards = append(shards, shard)
	}
	return shards
}

// restoreTestSeal makes a deliberate metadata or payload change CRC-valid.
func restoreTestSeal(shard *Shard) {
	checksum := NewCastagnoliHash()
	_, _ = checksum.Write(shard.Data)
	_, _ = checksum.Write(EncodeShardSerial(shard.ShardSerial))
	_, _ = checksum.Write(EncodeBatchSerial(shard.BatchSerial))
	_, _ = checksum.Write(binary.BigEndian.AppendUint32(nil, shard.FileChecksum))
	shard.Checksum = checksum.Sum32()
}

func TestRestore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		length     int
		batches    int
		redundancy uint8
		interweave bool
		repairTag  bool
	}{
		{name: "empty source", batches: 1, redundancy: 1},
		{name: "short final batch without parity", length: 37, batches: 1},
		{name: "final batch ends on a shard boundary", length: ShardDataLength - BatchPrefixLength, batches: 1, redundancy: 1},
		{name: "full final batch", length: restoreTestBatchCapacity, batches: 1, redundancy: 1},
		{name: "interleaved batches with a padded final batch", length: 2*restoreTestBatchCapacity + ShardDataLength + 9, batches: 3, redundancy: 2, interweave: true},
		{name: "repair batch tags, including the final tag", length: restoreTestBatchCapacity + 23, batches: 2, redundancy: 1, interweave: true, repairTag: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			original := restoreTestOriginal(tt.length)
			shards := restoreTestShards(t, original, tt.redundancy, tt.interweave)
			if tt.repairTag {
				for _, shard := range shards {
					if shard.ShardSerial == 0 {
						shard.Data[ChecksumLength] ^= 1
					}
				}
			}
			width := BatchQuorum + int(tt.redundancy)
			var output bytes.Buffer
			restorer := NewRestorer(&output)
			for batch := range tt.batches {
				var err error
				shards, err = restorer.Restore(shards)
				if err != nil {
					t.Fatalf("Restore() batch %d: %v", batch, err)
				}
				wantLength := min((batch+1)*restoreTestBatchCapacity, tt.length)
				if !bytes.Equal(output.Bytes(), original[:wantLength]) {
					t.Fatalf("after batch %d, restored %d bytes, want the first %d original bytes", batch, output.Len(), wantLength)
				}
				if want := (tt.batches - batch - 1) * width; len(shards) != want {
					t.Fatalf("after batch %d, got %d remaining shards, want %d", batch, len(shards), want)
				}
				for i, shard := range shards {
					wantBatch, wantShard := uint64(batch+1+i/width), uint8(i%width)
					if shard.BatchSerial != wantBatch || shard.ShardSerial != wantShard {
						t.Fatalf("remainder[%d] = (%d, %d), want (%d, %d)", i, shard.BatchSerial, shard.ShardSerial, wantBatch, wantShard)
					}
				}
			}
			for range 2 {
				if err := restorer.Close(); err != nil {
					t.Fatalf("Close(): %v", err)
				}
			}
			if _, err := restorer.Restore(nil); !errors.Is(err, io.ErrClosedPipe) {
				t.Errorf("Restore() after Close = %v, want io.ErrClosedPipe", err)
			}
		})
	}
}

func TestRestoreRepairsBatch(t *testing.T) {
	t.Parallel()

	const redundancy = 4
	tests := []struct {
		name    string
		missing []uint8
		damaged []uint8
		edit    func([]Shard) []Shard
	}{
		{name: "corrupt data and parity", damaged: []uint8{0, 1, BatchQuorum}},
		{name: "missing shard zero with sparse parity", missing: []uint8{0, 2, BatchQuorum, BatchQuorum + redundancy - 1}},
		{name: "CRC-valid short payload is an erasure", edit: func(shards []Shard) []Shard {
			shards[1].Data = shards[1].Data[:ShardDataLength-1]
			restoreTestSeal(&shards[1])
			return shards
		}},
		{name: "identical and corrupt duplicate copies", missing: []uint8{1}, edit: func(shards []Shard) []Shard {
			damaged := shards[0]
			damaged.Data = slices.Clone(damaged.Data)
			damaged.Data[BatchPrefixLength] ^= 1
			return append(shards, shards[0], damaged)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			original := restoreTestOriginal(2*ShardDataLength + 17)
			shards := restoreTestShards(t, original, redundancy, false)
			shards = slices.DeleteFunc(shards, func(shard Shard) bool {
				return slices.Contains(tt.missing, shard.ShardSerial)
			})
			for _, shard := range shards {
				if slices.Contains(tt.damaged, shard.ShardSerial) {
					shard.Data[BatchPrefixLength] ^= 1
				}
			}
			if tt.edit != nil {
				shards = tt.edit(shards)
			}
			slices.Reverse(shards)
			before := slices.Clone(shards)
			payloads := make([][]byte, len(before))
			for i, shard := range before {
				payloads[i] = slices.Clone(shard.Data)
			}

			var output bytes.Buffer
			remaining, err := Restore(&output, shards)
			if err != nil {
				t.Fatalf("Restore(): %v", err)
			}
			if len(remaining) != 0 || !bytes.Equal(output.Bytes(), original) {
				t.Fatalf("restored %d bytes, want %d original bytes, with no remainder (got %d shards)", output.Len(), len(original), len(remaining))
			}
			for i, shard := range before {
				if !bytes.Equal(shard.Data, payloads[i]) {
					t.Errorf("Restore modified the payload of input shard %d", i)
				}
			}
		})
	}
}

func TestRestorerVerifiesRecoveredBatches(t *testing.T) {
	t.Parallel()

	const width = BatchQuorum + 1
	flipTag := func(batch, offset int) func([]Shard) {
		return func(shards []Shard) {
			shard := &shards[batch*width]
			shard.Data[offset] ^= 1
			restoreTestSeal(shard)
		}
	}
	tests := []struct {
		name  string
		batch int
		edit  func([]Shard)
		want  string
	}{
		{name: "intermediate CRC32C", batch: 1, edit: flipTag(1, 0), want: "cumulative CRC32C mismatch"},
		{name: "intermediate BLAKE3", batch: 1, edit: flipTag(1, ChecksumLength), want: "cumulative BLAKE3 mismatch"},
		{name: "CRC-valid corrupt parity yields incorrect reconstructed data", batch: 1, want: "cumulative BLAKE3 mismatch", edit: func(shards []Shard) {
			shards[width+1].Checksum ^= 1
			parity := &shards[width+BatchQuorum]
			parity.Data[0] ^= 1
			restoreTestSeal(parity)
		}},
		{name: "file CRC differs between batches", batch: 1, want: "supply shards from one original", edit: func(shards []Shard) {
			for i := width; i < 2*width; i++ {
				shards[i].FileChecksum ^= 1
				restoreTestSeal(&shards[i])
			}
		}},
		{name: "final batch tag CRC32C", batch: 2, edit: flipTag(2, 0), want: "final batch 2: cumulative CRC32C mismatch"},
		{name: "final BLAKE3 takes precedence over CRC32C", batch: 2, want: "final batch 2: cumulative BLAKE3 mismatch", edit: func(shards []Shard) {
			flipTag(2, 0)(shards)
			flipTag(2, ChecksumLength)(shards)
		}},
		{name: "consistent but wrong final postscript", batch: 2, want: "final batch 2: file CRC32C mismatch", edit: func(shards []Shard) {
			for i := range shards {
				shards[i].FileChecksum ^= 1
				restoreTestSeal(&shards[i])
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			original := restoreTestOriginal(2*restoreTestBatchCapacity + 23)
			shards := restoreTestShards(t, original, 1, false)
			tt.edit(shards)
			var output bytes.Buffer
			r := NewRestorer(&output)
			for i := range tt.batch {
				var err error
				shards, err = r.Restore(shards)
				if err != nil {
					t.Fatalf("Restore() unexpectedly failed on batch %d: %v", i, err)
				}
			}
			remaining, err := r.Restore(shards)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Restore() = %v, want an error containing %q", err, tt.want)
			}
			if len(remaining) != len(shards) || !bytes.Equal(output.Bytes(), original[:tt.batch*restoreTestBatchCapacity]) {
				t.Errorf("failed batch changed the output or consumed shards: wrote %d bytes, returned %d of %d shards", output.Len(), len(remaining), len(shards))
			}
			if got := r.Close(); !errors.Is(got, err) {
				t.Errorf("Close() = %v, want the original error %v", got, err)
			}
		})
	}
}

func TestRestorerRequiresFinalBatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		length int
		edit   func([]Shard) []Shard
	}{
		{name: "no shards"},
		{name: "missing final batch", length: restoreTestBatchCapacity + 23, edit: func(shards []Shard) []Shard {
			return shards[:BatchQuorum]
		}},
		{name: "matching whole-file checksums but no final marker", length: restoreTestBatchCapacity, edit: func(shards []Shard) []Shard {
			clear(shards[0].Data[ChecksumLength+HashLength : BatchPrefixLength])
			restoreTestSeal(&shards[0])
			return shards
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var output bytes.Buffer
			r := NewRestorer(&output)
			var batches, sourceBytes uint64
			if tt.edit != nil {
				original := restoreTestOriginal(tt.length)
				shards := tt.edit(restoreTestShards(t, original, 0, false))
				if remaining, err := r.Restore(shards); err != nil || len(remaining) != 0 {
					t.Fatalf("Restore() = %d remaining shards, %v; want the first batch restored", len(remaining), err)
				}
				if !bytes.Equal(output.Bytes(), original[:restoreTestBatchCapacity]) {
					t.Fatalf("restored %d bytes, want the first batch's %d bytes", output.Len(), restoreTestBatchCapacity)
				}
				batches, sourceBytes = 1, uint64(restoreTestBatchCapacity)
			}
			err := r.Close()
			var missing *MissingFinalBatchError
			if !errors.As(err, &missing) || !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("Close() = %v, want *MissingFinalBatchError wrapping io.ErrUnexpectedEOF", err)
			}
			if missing.Batches != batches || missing.SourceBytes != sourceBytes {
				t.Errorf("Close() reported %d batches and %d bytes, want %d batches and %d bytes", missing.Batches, missing.SourceBytes, batches, sourceBytes)
			}
		})
	}
}

func TestRestorerTrailingShards(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		samePile   bool
		validExtra bool
	}{
		{name: "damaged serial in the same pile", samePile: true},
		{name: "damaged serial in a separate call"},
		{name: "valid extra shard in the same pile", samePile: true, validExtra: true},
		{name: "valid extra shard in a separate call", validExtra: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			original := restoreTestOriginal(ShardDataLength + 19)
			final := restoreTestShards(t, original, 1, false)
			// Move shard zero out of the final batch without updating its CRC.
			// The restorer must recover its tag and data from parity.
			damaged := final[0]
			damaged.BatchSerial = 1
			trailing := []Shard{damaged}
			final = final[1:]
			if tt.validExtra {
				extra := final[0]
				extra.BatchSerial = 2
				restoreTestSeal(&extra)
				trailing = append(trailing, extra)
			}

			var output bytes.Buffer
			r := NewRestorer(&output)
			input := trailing
			if tt.samePile {
				input = append(final, trailing...)
			} else if remaining, err := r.Restore(final); err != nil || len(remaining) != 0 {
				t.Fatalf("Restore(final) = %d remaining shards, %v", len(remaining), err)
			}
			remaining, err := r.Restore(input)
			wantOutput, wantRemaining := original, 0
			if tt.validExtra {
				if err == nil || !strings.Contains(err.Error(), "unexpected batch 2 after final batch 0") {
					t.Fatalf("Restore() = %v, want a batch after final error for the checksum-valid shard", err)
				}
				wantRemaining = len(input)
				if tt.samePile {
					wantOutput = nil
				}
			} else if err != nil {
				t.Fatalf("Restore(): %v", err)
			}
			if len(remaining) != wantRemaining || !bytes.Equal(output.Bytes(), wantOutput) {
				t.Errorf("Restore() wrote %d bytes and returned %d shards, want %d original bytes and %d shards", output.Len(), len(remaining), len(wantOutput), wantRemaining)
			}
			if got := r.Close(); !errors.Is(got, err) {
				t.Errorf("Close() = %v, want %v", got, err)
			}
		})
	}
}

func TestRestoreKeepsUnrestoredShards(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		edit        func([]Shard) []Shard
		wantErr     error
		wantMessage string
	}{
		{name: "no input", edit: func(shards []Shard) []Shard { return nil }},
		{name: "cannot verify a later batch in isolation", wantMessage: "expected batch serial 0", edit: func(shards []Shard) []Shard {
			return shards[BatchQuorum+1:]
		}},
		{name: "CRC-valid shard zero with a wrong batch CRC32C", wantMessage: "cumulative CRC32C mismatch", edit: func(shards []Shard) []Shard {
			shards[0].Data[0] ^= 1
			restoreTestSeal(&shards[0])
			return shards
		}},
		{name: "incomplete first batch with later batch present", edit: func(shards []Shard) []Shard { return shards[2:] }},
		{name: "duplicates cannot meet quorum", edit: func(shards []Shard) []Shard {
			return append(shards[2:], shards[2], shards[3])
		}},
		{name: "not enough usable shards", wantErr: reedsolomon.ErrTooFewShards, edit: func(shards []Shard) []Shard {
			shards[0].Data[0] ^= 1
			shards[1].Data[0] ^= 1
			return shards
		}},
		{name: "conflicting valid copies", wantMessage: "conflicting", edit: func(shards []Shard) []Shard {
			duplicate := shards[0]
			duplicate.Data = slices.Clone(duplicate.Data)
			duplicate.Data[BatchPrefixLength] ^= 1
			restoreTestSeal(&duplicate)
			return append(shards, duplicate)
		}},
		{name: "different file checksums", wantMessage: "file checksum", edit: func(shards []Shard) []Shard {
			shards[1].FileChecksum ^= 1
			restoreTestSeal(&shards[1])
			return shards
		}},
		{name: "invalid padding", wantMessage: "padding", edit: func(shards []Shard) []Shard {
			binary.BigEndian.PutUint16(shards[0].Data[ChecksumLength+HashLength:BatchPrefixLength], uint16(restoreTestBatchCapacity+2))
			restoreTestSeal(&shards[0])
			return shards
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			shards := tt.edit(restoreTestShards(t, restoreTestOriginal(restoreTestBatchCapacity+23), 1, false))
			before := slices.Clone(shards)
			slices.Reverse(shards)
			var output bytes.Buffer
			remaining, err := Restore(&output, shards)
			if tt.wantMessage != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantMessage) {
					t.Errorf("Restore() error = %v, want it to contain %q", err, tt.wantMessage)
				}
			} else if !errors.Is(err, tt.wantErr) {
				t.Errorf("Restore() error = %v, want %v", err, tt.wantErr)
			}
			if output.Len() != 0 {
				t.Errorf("Restore() wrote %d bytes, want none", output.Len())
			}
			if len(remaining) != len(before) {
				t.Fatalf("Restore() returned %d shards, want all %d", len(remaining), len(before))
			}
			for _, shard := range remaining {
				i := slices.IndexFunc(before, func(want Shard) bool {
					return shard.BatchSerial == want.BatchSerial && shard.ShardSerial == want.ShardSerial &&
						shard.FileChecksum == want.FileChecksum && shard.Checksum == want.Checksum &&
						bytes.Equal(shard.Data, want.Data)
				})
				if i < 0 {
					t.Fatalf("unexpected remaining shard (%d, %d)", shard.BatchSerial, shard.ShardSerial)
				}
				before = slices.Delete(before, i, i+1)
			}
		})
	}
}

func TestRestoreWriteErrors(t *testing.T) {
	t.Parallel()

	failure := errors.New("destination failed")
	tests := []struct {
		name       string
		limit      int
		failOnCall int
		failLimit  int
		wantErr    error
		want       int
	}{
		{name: "short writes retried", limit: 127, want: ShardDataLength + 23},
		{name: "no progress", limit: 0, wantErr: io.ErrShortWrite},
		{name: "destination fails after writing bytes", limit: -1, failOnCall: 2, failLimit: 5, wantErr: failure, want: ShardDataLength - BatchPrefixLength + 5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			original := restoreTestOriginal(ShardDataLength + 23)
			shards := restoreTestShards(t, original, 1, false)
			output := &limitedTestWriter{limit: tt.limit, failOnCall: tt.failOnCall, failLimit: tt.failLimit, err: tt.wantErr}
			if tt.failOnCall == 0 {
				output.err = nil
			}
			restorer := NewRestorer(output)
			remaining, err := restorer.Restore(shards)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("Restore() error = %v, want %v", err, tt.wantErr)
			}
			if err := restorer.Close(); !errors.Is(err, tt.wantErr) {
				t.Errorf("Close() error = %v, want %v", err, tt.wantErr)
			}
			if !bytes.Equal(output.Bytes(), original[:tt.want]) {
				t.Errorf("wrote %d bytes, want the first %d original bytes", output.Len(), tt.want)
			}
			wantRemaining := 0
			if tt.wantErr != nil {
				wantRemaining = len(shards)
			}
			if len(remaining) != wantRemaining {
				t.Errorf("got %d remaining shards, want %d", len(remaining), wantRemaining)
			}
		})
	}
}
