package glaciate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"lukechampine.com/blake3"
)

func TestValidatorValidStream(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		size       int
		redundancy uint8
		interweave bool
		batchwise  bool
		omitLast   bool
	}{
		{name: "empty source", redundancy: 1},
		{name: "padded final batch without parity", size: ShardDataLength + 37},
		{name: "full final batch", size: restoreTestBatchCapacity, redundancy: 1},
		{name: "interleaved batches", size: 2*restoreTestBatchCapacity + 23, redundancy: 2, interweave: true},
		{name: "consecutive calls with full final batch", size: 2 * restoreTestBatchCapacity, redundancy: 1, batchwise: true},
		{name: "trailing parity omitted", size: 23, redundancy: 3, omitLast: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			original := restoreTestOriginal(tt.size)
			shards := restoreTestShards(t, original, tt.redundancy, tt.interweave)
			if tt.omitLast {
				shards = shards[:len(shards)-1]
			}
			v := NewValidator()
			if got, found := v.FinalBatch(); found || got != (FinalBatchStatus{}) {
				t.Fatalf("FinalBatch() before validation = %+v, %t; want no final batch", got, found)
			}
			perCall := len(shards)
			if tt.batchwise {
				perCall = BatchQuorum + int(tt.redundancy)
			}
			for pile := range slices.Chunk(shards, perCall) {
				slices.Reverse(pile)
				if err := v.Validate(pile); err != nil {
					t.Fatalf("Validate(): %v", err)
				}
				// The caller can release or reuse the shard buffers before Close.
				for _, shard := range pile {
					if err := shard.Validate(); err != nil {
						t.Fatalf("Validate() modified a supplied shard: %v", err)
					}
					clear(shard.Data)
				}
			}
			serial := uint64(max(0, tt.size-1) / restoreTestBatchCapacity)
			if got, found := v.FinalBatch(); !found || got != (FinalBatchStatus{Serial: serial}) {
				t.Errorf("FinalBatch() before Close = %+v, %t; want batch %d without verified digests", got, found, serial)
			}
			want := FinalBatchStatus{
				Serial:   serial,
				Verified: true,
				BLAKE3:   blake3.Sum256(original),
				CRC32C:   crc32.Checksum(original, crc32.MakeTable(crc32.Castagnoli)),
			}
			for range 2 {
				if err := v.Close(); err != nil {
					t.Fatalf("Close(): %v", err)
				}
				if got, found := v.FinalBatch(); !found || got != want {
					t.Errorf("FinalBatch() after Close = %+v, %t; want %+v, true", got, found, want)
				}
			}
			if err := v.Validate(shards); !errors.Is(err, io.ErrClosedPipe) {
				t.Errorf("Validate() after Close = %v, want %v", err, io.ErrClosedPipe)
			}
		})
	}
}

func TestValidatorRejectsInvalidShards(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		redundancy uint8
		edit       func([]Shard) []Shard
		want       string
	}{
		{name: "bad data CRC", want: "shard 1 checksum", edit: func(shards []Shard) []Shard {
			shards[1].Data[0] ^= 1
			return shards
		}},
		{name: "bad parity CRC", redundancy: 1, want: "shard 7 checksum", edit: func(shards []Shard) []Shard {
			shards[BatchQuorum].Data[0] ^= 1
			return shards
		}},
		{name: "CRC-valid incorrect parity", redundancy: 2, want: "parity mismatch", edit: func(shards []Shard) []Shard {
			shards[BatchQuorum+1].Data[0] ^= 1
			restoreTestSeal(&shards[BatchQuorum+1])
			return shards
		}},
		{name: "CRC-valid short payload", want: "shard 1 payload: shard length", edit: func(shards []Shard) []Shard {
			shards[1].Data = shards[1].Data[:ShardDataLength-1]
			restoreTestSeal(&shards[1])
			return shards
		}},
		{name: "missing shard zero with parity present", redundancy: 1, want: "missing shard serial 0", edit: func(shards []Shard) []Shard {
			return shards[1:]
		}},
		{name: "missing last data shard", want: "missing data shard 6", edit: func(shards []Shard) []Shard {
			return shards[:BatchQuorum-1]
		}},
		{name: "parity serial gap", redundancy: 2, want: "missing shard serial 7", edit: func(shards []Shard) []Shard {
			return slices.Delete(shards, BatchQuorum, BatchQuorum+1)
		}},
		{name: "duplicate shard", want: "duplicate shard serial 1", edit: func(shards []Shard) []Shard {
			return append(shards, shards[1])
		}},
		{name: "mismatched shard file CRC", redundancy: 1, want: "shard 7 file CRC32C", edit: func(shards []Shard) []Shard {
			shards[BatchQuorum].FileChecksum ^= 1
			restoreTestSeal(&shards[BatchQuorum])
			return shards
		}},
		{name: "batch serial outside field capacity", want: "batch serial exceeds its encoded capacity", edit: func(shards []Shard) []Shard {
			for i := range shards {
				shards[i].BatchSerial = 1 << (8 * ShardBatchSerialEncodedLength)
			}
			return shards
		}},
		{name: "padding exceeds capacity", want: "exceeds data capacity", edit: func(shards []Shard) []Shard {
			binary.BigEndian.PutUint16(shards[0].Data[ChecksumLength+HashLength:], uint16(restoreTestBatchCapacity+2))
			restoreTestSeal(&shards[0])
			return shards
		}},
		{name: "non-zero padding", want: "non-zero padding in shard 6", edit: func(shards []Shard) []Shard {
			shards[BatchQuorum-1].Data[ShardDataLength-1] = 1
			restoreTestSeal(&shards[BatchQuorum-1])
			return shards
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			shards := tt.edit(restoreTestShards(t, restoreTestOriginal(23), tt.redundancy, false))
			v := NewValidator()
			err := v.Validate(shards)
			validatorTestError(t, "Validate", err, "validate batch ")
			validatorTestError(t, "Validate", err, tt.want)
			if got := v.Validate(nil); !errors.Is(got, err) {
				t.Errorf("next Validate() = %v, want the original error %v", got, err)
			}
			if got := v.Close(); !errors.Is(got, err) {
				t.Errorf("Close() = %v, want the original error %v", got, err)
			}
		})
	}
}

func TestValidatorBatchSequence(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		piles func([]Shard) [][]Shard
		want  string
	}{
		{name: "missing first batch", want: "validate batch 1: expected batch serial 0", piles: func(shards []Shard) [][]Shard {
			return [][]Shard{shards[BatchQuorum:]}
		}},
		{name: "missing middle batch across calls", want: "validate batch 2: expected batch serial 1", piles: func(shards []Shard) [][]Shard {
			return [][]Shard{shards[:BatchQuorum], shards[2*BatchQuorum:]}
		}},
		{name: "repeated batch across calls", want: "validate batch 0: expected batch serial 1", piles: func(shards []Shard) [][]Shard {
			return [][]Shard{shards[:BatchQuorum], shards}
		}},
		{name: "batch after final", want: "validate batch 2: unexpected batch after final batch 1", piles: func(shards []Shard) [][]Shard {
			// Mark the full second batch as final, leaving a third batch behind.
			shard := &shards[BatchQuorum]
			binary.BigEndian.PutUint16(shard.Data[ChecksumLength+HashLength:], 1)
			restoreTestSeal(shard)
			return [][]Shard{shards}
		}},
		{name: "different file CRC across batches", want: "validate batch 1: shard 0 file CRC32C", piles: func(shards []Shard) [][]Shard {
			for i := BatchQuorum; i < 2*BatchQuorum; i++ {
				shards[i].FileChecksum ^= 1
				restoreTestSeal(&shards[i])
			}
			return [][]Shard{shards[:BatchQuorum], shards[BatchQuorum:]}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			shards := restoreTestShards(t, restoreTestOriginal(2*restoreTestBatchCapacity+23), 0, false)
			piles := tt.piles(shards)
			v := NewValidator()
			for _, pile := range piles[:len(piles)-1] {
				if err := v.Validate(pile); err != nil {
					t.Fatalf("Validate() unexpectedly failed on an earlier pile: %v", err)
				}
			}
			err := v.Validate(piles[len(piles)-1])
			validatorTestError(t, "Validate", err, tt.want)
			if got := v.Close(); !errors.Is(got, err) {
				t.Errorf("Close() = %v, want the original error %v", got, err)
			}
		})
	}
}

func TestValidatorCumulativeDigests(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		edit      func([]Shard)
		closeOnly bool
		want      string
	}{
		{name: "intermediate BLAKE3", want: "validate batch 1: cumulative BLAKE3 mismatch", edit: func(shards []Shard) {
			shard := &shards[BatchQuorum]
			shard.Data[ChecksumLength] ^= 1
			restoreTestSeal(shard)
		}},
		{name: "intermediate CRC32C", want: "validate batch 1: cumulative CRC32C mismatch", edit: func(shards []Shard) {
			shard := &shards[BatchQuorum]
			shard.Data[0] ^= 1
			restoreTestSeal(shard)
		}},
		{name: "final BLAKE3 takes precedence over CRC32C", closeOnly: true, want: "final batch 2: cumulative BLAKE3 mismatch", edit: func(shards []Shard) {
			shard := &shards[2*BatchQuorum]
			shard.Data[ChecksumLength] ^= 1
			shard.Data[0] ^= 1
			restoreTestSeal(shard)
		}},
		{name: "final batch tag CRC32C", closeOnly: true, want: "final batch 2: cumulative CRC32C mismatch", edit: func(shards []Shard) {
			shard := &shards[2*BatchQuorum]
			shard.Data[0] ^= 1
			restoreTestSeal(shard)
		}},
		{name: "consistent but wrong file postscript CRC32C", closeOnly: true, want: "final batch 2: file CRC32C mismatch", edit: func(shards []Shard) {
			for i := range shards {
				shards[i].FileChecksum ^= 1
				restoreTestSeal(&shards[i])
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			shards := restoreTestShards(t, restoreTestOriginal(2*restoreTestBatchCapacity+23), 0, false)
			tt.edit(shards)
			v := NewValidator()
			err := v.Validate(shards)
			if tt.closeOnly {
				if err != nil {
					t.Fatalf("Validate(): %v; want failure deferred until Close", err)
				}
				err = v.Close()
				validatorTestError(t, "Close", err, tt.want)
			} else {
				validatorTestError(t, "Validate", err, tt.want)
			}
			if got := v.Close(); !errors.Is(got, err) {
				t.Errorf("Close() = %v, want the original error %v", got, err)
			}
			want := FinalBatchStatus{}
			if tt.closeOnly {
				want.Serial = 2
			}
			if got, found := v.FinalBatch(); got != want || found != tt.closeOnly {
				t.Errorf("FinalBatch() after failed Close = %+v, %t; want %+v, %t", got, found, want, tt.closeOnly)
			}
		})
	}
}

func TestValidatorMissingFinalBatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		batches int
	}{
		{name: "no shards"},
		{name: "only non-final batches", batches: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var shards []Shard
			if tt.batches > 0 {
				original := restoreTestOriginal(tt.batches*restoreTestBatchCapacity + 1)
				shards = restoreTestShards(t, original, 0, false)[:tt.batches*BatchQuorum]
			}
			var v validator
			if err := v.Validate(shards); err != nil {
				t.Fatalf("Validate(): %v", err)
			}
			err := v.Close()
			var missing *MissingFinalBatchError
			if !errors.As(err, &missing) || !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("Close() = %v, want *MissingFinalBatchError wrapping io.ErrUnexpectedEOF", err)
			}
			wantBytes := uint64(tt.batches * restoreTestBatchCapacity)
			if missing.Batches != uint64(tt.batches) || missing.SourceBytes != wantBytes {
				t.Errorf("Close() reported %d batches and %d source bytes, want %d and %d", missing.Batches, missing.SourceBytes, tt.batches, wantBytes)
			}
			if got := v.Close(); !errors.Is(got, err) {
				t.Errorf("repeated Close() = %v, want %v", got, err)
			}
		})
	}
}

func TestValidatorNextPileOfShards(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		damaged bool
	}{
		{name: "valid pile"},
		{name: "logs and preserves a shard error", damaged: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			shards := restoreTestShards(t, []byte("source"), 0, false)
			if tt.damaged {
				shards[1].Checksum ^= 1
			}
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, nil))
			v := NewValidator()
			v.NextPileOfShards(*logger, shards)
			err := v.Close()
			if !tt.damaged {
				if err != nil || logs.Len() != 0 {
					t.Fatalf("Close()/logs = %v/%q, want nil and no logs", err, logs.String())
				}
				return
			}
			var checksum *ShardChecksumError
			if !errors.As(err, &checksum) || checksum.BatchSerial != 0 || checksum.ShardSerial != 1 {
				t.Errorf("Close() = %v, want checksum error in batch 0, shard 1", err)
			}
			for _, want := range []string{"level=ERROR", "shard validation failed", "batch 0 shard 1 checksum"} {
				if !strings.Contains(logs.String(), want) {
					t.Errorf("logs = %q, want %q", logs.String(), want)
				}
			}
		})
	}
}

func validatorTestError(t *testing.T, method string, err error, want string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("%s() error = %v, want %q", method, err, want)
	}
}
