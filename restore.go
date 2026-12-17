package glaciate

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"io"
	"slices"

	"github.com/klauspost/reedsolomon"
)

// Restore writes the original bytes of the lowest-numbered batch and returns the
// later shards. The input must belong to one source and is sorted in place by
// batch serial, then shard serial. Shard payloads are not modified.
//
// If the first batch has fewer than BatchQuorum distinct shard positions, Restore
// returns all shards without writing. Otherwise it treats invalid shards as
// erasures and uses valid parity to reconstruct missing data when needed.
//
// On error Restore returns all shards; a writer error may have already delivered
// part of the batch to w. Restore does not verify the whole source or detect
// omitted batches.
func Restore(
	w io.Writer,
	interweavedShards []Shard,
) (remainder []Shard, err error) {
	if len(interweavedShards) == 0 {
		return nil, nil
	}
	slices.SortFunc(interweavedShards, func(a, b Shard) int {
		if order := cmp.Compare(a.BatchSerial, b.BatchSerial); order != 0 {
			return order
		}
		return cmp.Compare(a.ShardSerial, b.ShardSerial)
	})

	serial := interweavedShards[0].BatchSerial
	end, distinct := 1, 1
	for end < len(interweavedShards) && interweavedShards[end].BatchSerial == serial {
		if interweavedShards[end].ShardSerial != interweavedShards[end-1].ShardSerial {
			distinct++
		}
		end++
	}
	if distinct < BatchQuorum {
		return interweavedShards, nil
	}
	if serial >= 1<<(8*ShardBatchSerialEncodedLength) {
		return interweavedShards, fmt.Errorf("restore batch %d: batch serial exceeds its encoded capacity", serial)
	}

	data, err := restoreBatchData(interweavedShards[:end])
	if err != nil {
		return interweavedShards, fmt.Errorf("restore batch %d: %w", serial, err)
	}

	// Read padding from the validated or reconstructed shard zero. A zero field
	// marks a non-final batch; one marks a full final batch with no padding.
	const capacity = BatchQuorum*ShardDataLength - BatchPrefixLength
	padding := max(0, int(binary.BigEndian.Uint16(data[0][ChecksumLength+HashLength:BatchPrefixLength]))-1)
	if padding > capacity {
		return interweavedShards, fmt.Errorf("restore batch %d: padding %d exceeds data capacity %d", serial, padding, capacity)
	}
	remaining := capacity - padding
	if remaining > 0 && w == nil {
		return interweavedShards, io.ErrClosedPipe
	}
	data[0] = data[0][BatchPrefixLength:]
	for _, part := range data {
		if remaining == 0 {
			break
		}
		n := min(remaining, len(part))
		if err := writeAll(w, part[:n]); err != nil {
			return interweavedShards, fmt.Errorf("write batch %d: %w", serial, err)
		}
		remaining -= n
	}
	if end == len(interweavedShards) {
		return nil, nil
	}
	return interweavedShards[end:], nil
}

// restoreBatchData uses sorted shards from one batch. Invalid or missing
// positions are erasures; a duplicate cannot supply another parity equation.
func restoreBatchData(batch []Shard) ([][]byte, error) {
	shards := make([][]byte, int(batch[len(batch)-1].ShardSerial)+1)
	var fileChecksum uint32
	valid, validData, total := 0, 0, BatchQuorum
	for _, shard := range batch {
		index := int(shard.ShardSerial)
		if index >= BatchQuorum && validData == BatchQuorum {
			break // The data is usable without consulting parity.
		}
		if len(shard.Data) != ShardDataLength || shard.Validate() != nil {
			continue
		}
		if valid == 0 {
			fileChecksum = shard.FileChecksum
		} else if shard.FileChecksum != fileChecksum {
			return nil, fmt.Errorf("shard %d has file checksum %08x, want %08x", index, shard.FileChecksum, fileChecksum)
		}
		if previous := shards[index]; previous != nil {
			if !bytes.Equal(previous, shard.Data) {
				return nil, fmt.Errorf("conflicting checksum-valid copies of shard %d", index)
			}
			continue
		}
		shards[index] = shard.Data
		valid++
		if index < BatchQuorum {
			validData++
		}
		total = max(total, index+1)
	}
	if valid < BatchQuorum {
		return nil, fmt.Errorf("only %d usable shards, need %d: %w", valid, BatchQuorum, reedsolomon.ErrTooFewShards)
	}
	if validData < BatchQuorum {
		if err := repairBatch(shards[:total]); err != nil {
			return nil, fmt.Errorf("reconstruct data: %w", err)
		}
	}
	return shards[:BatchQuorum], nil
}

func repairBatch(shards [][]byte) error {
	// NewBatch uses the default systematic Vandermonde matrix, whose rows do
	// not depend on the number of trailing parity shards. Keep original serial
	// positions but omit trailing positions for which no valid shard survived.
	encoder, err := reedsolomon.New(BatchQuorum, len(shards)-BatchQuorum)
	if err != nil {
		return err
	}
	return encoder.ReconstructData(shards)
}
