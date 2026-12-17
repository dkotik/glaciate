package glaciate

import (
	"bytes"
	"fmt"
	"io"

	"github.com/klauspost/reedsolomon"
)

// Restore verifies and writes batch zero, returning any remaining shards. It cannot
// verify a later batch without the preceding source bytes. For a whole stream,
// use NewRestorer from the first batch and call Close after the last batch.
func Restore(w io.Writer, interweavedShards []Shard) ([]Shard, error) {
	return NewRestorer(w).Restore(interweavedShards)
}

// Restorer repairs and verifies consecutive batches of one source before
// writing their original bytes. A Restorer must not be used concurrently.
type Restorer struct {
	output io.Writer
	stream batchStream
}

// NewRestorer starts recovery at batch zero. It does not take ownership of w.
func NewRestorer(w io.Writer) *Restorer {
	return &Restorer{output: w}
}

// Restore sorts shards in place by batch and shard serial, then restores the
// next batch and returns any later shards. It does not modify shard payloads or
// retain shards. Invalid shards are erasures, and valid parity can repair them.
// If the next batch has fewer than BatchQuorum distinct positions, Restore
// returns all shards without writing or advancing, so more shards can be supplied.
// After the final batch, unusable shards are ignored and a usable shard is an error.
// An error stops recovery and returns all shards. A writer error may have
// already delivered part of the verified batch to the output.
func (r *Restorer) Restore(interweavedShards []Shard) ([]Shard, error) {
	if r.stream.closed {
		return interweavedShards, io.ErrClosedPipe
	}
	if r.stream.err != nil {
		return interweavedShards, r.stream.err
	}
	if len(interweavedShards) == 0 {
		return nil, nil
	}
	sortShards(interweavedShards)
	if r.stream.finalSeen {
		if err := r.checkTrailingShards(interweavedShards); err != nil {
			r.stream.err = err
			return interweavedShards, err
		}
		return nil, nil
	}

	serial := interweavedShards[0].BatchSerial
	end, distinct := firstShardBatch(interweavedShards)
	err := r.stream.checkNext(serial)
	if err == nil && distinct < BatchQuorum {
		return interweavedShards, nil
	}
	if err == nil {
		err = r.restoreBatch(interweavedShards, end)
	}
	if err != nil {
		r.stream.err = fmt.Errorf("restore batch %d: %w", serial, err)
		return interweavedShards, r.stream.err
	}
	if r.stream.finalSeen || end == len(interweavedShards) {
		return nil, nil
	}
	return interweavedShards[end:], nil
}

func (r *Restorer) restoreBatch(shards []Shard, end int) error {
	data, fileChecksum, err := restoreBatchData(shards[:end])
	if err != nil {
		return err
	}
	data, err = r.stream.addBatch(data, fileChecksum)
	if err != nil {
		return err
	}
	if r.stream.finalSeen {
		if err := r.checkTrailingShards(shards[end:]); err != nil {
			return err
		}
		if err := r.stream.verifyFinal(); err != nil {
			return err
		}
	}

	for _, part := range data {
		if len(part) == 0 {
			break
		}
		if r.output == nil {
			return io.ErrClosedPipe
		}
		if err := writeAll(r.output, part); err != nil {
			return fmt.Errorf("write recovered data: %w", err)
		}
	}
	return nil
}

func (r *Restorer) checkTrailingShards(shards []Shard) error {
	// A CRC failure makes the reported batch serial untrustworthy too.
	for _, shard := range shards {
		if usableRestoreShard(shard) {
			return fmt.Errorf("unexpected batch %d after final batch %d", shard.BatchSerial, r.stream.batches-1)
		}
	}
	return nil
}

// Close reports the first error, or a *MissingFinalBatchError if recovery ended
// without a final batch. Call it after processing all shards. A nil result means
// the final BLAKE3 and both final CRC32C fields were verified. Repeated calls
// return the same result. Close does not close the underlying writer.
func (r *Restorer) Close() error {
	return r.stream.close()
}

func usableRestoreShard(shard Shard) bool {
	return len(shard.Data) == ShardDataLength && shard.Validate() == nil
}

// restoreBatchData uses sorted shards from one batch. Invalid or missing
// positions are erasures; a duplicate cannot supply another parity equation.
func restoreBatchData(batch []Shard) (batchData, uint32, error) {
	shards := make([][]byte, int(batch[len(batch)-1].ShardSerial)+1)
	var fileChecksum uint32
	valid, validData, total := 0, 0, BatchQuorum
	for _, shard := range batch {
		index := int(shard.ShardSerial)
		if index >= BatchQuorum && validData == BatchQuorum {
			break // The data is usable without consulting parity.
		}
		if !usableRestoreShard(shard) {
			continue
		}
		if valid == 0 {
			fileChecksum = shard.FileChecksum
		} else if shard.FileChecksum != fileChecksum {
			return batchData{}, 0, fmt.Errorf("shard %d has file checksum %08x, want %08x", index, shard.FileChecksum, fileChecksum)
		}
		if previous := shards[index]; previous != nil {
			if !bytes.Equal(previous, shard.Data) {
				return batchData{}, 0, fmt.Errorf("conflicting checksum-valid copies of shard %d", index)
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
		return batchData{}, 0, fmt.Errorf("only %d usable shards, need %d: %w", valid, BatchQuorum, reedsolomon.ErrTooFewShards)
	}
	if validData < BatchQuorum {
		if err := repairBatch(shards[:total]); err != nil {
			return batchData{}, 0, fmt.Errorf("reconstruct data: %w", err)
		}
	}
	return batchData(shards), fileChecksum, nil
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
