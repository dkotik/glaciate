package glaciate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"

	"github.com/klauspost/reedsolomon"
	"lukechampine.com/blake3"
)

// Validator checks the integrity of one stream of decoded shards without
// repairing it. It requires all data shards and verifies any supplied parity.
// The format does not declare a redundancy level, so missing trailing parity
// cannot be detected. A Validator must not be used concurrently.
type Validator interface {
	// Validate sorts shards in place and checks one or more complete batches.
	// Batches must start at zero and be consecutive across calls. Shards may
	// be interleaved within a call, but a batch must not span calls. Validate
	// does not modify shard payloads or retain the supplied shards. The first
	// error stops validation and is also returned by Close.
	Validate(shards []Shard) error

	// NextPileOfShards calls Validate and logs the error, if any, to logger.
	NextPileOfShards(logger slog.Logger, interweavedShards []Shard)

	// Close verifies the final batch's BLAKE3, then both final CRC32C values.
	// It returns the first validation error, or a *MissingFinalBatchError if
	// the stream otherwise ended without a final batch. Repeated calls return
	// the same result. Validate returns io.ErrClosedPipe after Close.
	Close() error
}

// NewValidator starts validation of a new stream. Always call Close, even if
// Validate succeeded, to finish checking the stream.
func NewValidator() Validator {
	return &validator{}
}

type batchDigests struct {
	crc32c uint32
	hash   [HashLength]byte
}

type validator struct {
	cumulativeHash *blake3.Hasher
	cumulativeCRC  uint32
	fileChecksum   uint32
	batches        uint64
	sourceBytes    uint64
	finalDigests   batchDigests
	finalSeen      bool
	closed         bool
	err            error
}

func (v *validator) Validate(shards []Shard) error {
	if v.closed {
		return io.ErrClosedPipe
	}
	if v.err != nil {
		return v.err
	}

	sortShards(shards)
	for len(shards) > 0 {
		end, _ := firstShardBatch(shards)
		if err := v.validateBatch(shards[:end]); err != nil {
			v.err = fmt.Errorf("validate batch %d: %w", shards[0].BatchSerial, err)
			return v.err
		}
		shards = shards[end:]
	}
	return nil
}

func (v *validator) NextPileOfShards(logger slog.Logger, interweavedShards []Shard) {
	if err := v.Validate(interweavedShards); err != nil {
		if logger.Handler() == nil {
			logger = *slog.Default()
		}
		logger.Error("shard validation failed", "error", err)
	}
}

func (v *validator) validateBatch(batch []Shard) error {
	serial := batch[0].BatchSerial
	if v.finalSeen {
		return fmt.Errorf("unexpected batch after final batch %d", v.batches-1)
	}
	if serial >= 1<<(8*ShardBatchSerialEncodedLength) {
		return errors.New("batch serial exceeds its encoded capacity")
	}
	if serial != v.batches {
		return fmt.Errorf("expected batch serial %d", v.batches)
	}

	fileChecksum := v.fileChecksum
	if v.batches == 0 {
		fileChecksum = batch[0].FileChecksum
	}
	if err := validateBatchShards(batch, fileChecksum); err != nil {
		return err
	}

	first := batch[0].Data
	padding, final, err := decodeBatchPadding(first)
	if err != nil {
		return err
	}
	want := batchDigests{
		crc32c: binary.BigEndian.Uint32(first[:ChecksumLength]),
		hash:   [HashLength]byte(first[ChecksumLength : ChecksumLength+HashLength]),
	}

	if v.cumulativeHash == nil {
		v.cumulativeHash = blake3.New(HashLength, nil)
	}
	remaining := batchDataCapacity - padding
	for i, shard := range batch[:BatchQuorum] {
		data := shard.Data
		if i == 0 {
			data = data[BatchPrefixLength:]
		}
		n := min(remaining, len(data))
		for _, b := range data[n:] {
			if b != 0 {
				return fmt.Errorf("non-zero padding in shard %d", shard.ShardSerial)
			}
		}
		v.cumulativeCRC = crc32.Update(v.cumulativeCRC, castagnoliTable, data[:n])
		_, _ = v.cumulativeHash.Write(data[:n])
		remaining -= n
	}

	if final {
		v.finalDigests, v.finalSeen = want, true
	} else if err := v.verifyDigests(want); err != nil {
		return err
	}
	v.fileChecksum = fileChecksum
	v.batches++
	v.sourceBytes += uint64(batchDataCapacity - padding)
	return nil
}

func validateBatchShards(batch []Shard, fileChecksum uint32) error {
	for i, shard := range batch {
		switch serial := int(shard.ShardSerial); {
		case serial < i:
			return fmt.Errorf("duplicate shard serial %d", serial)
		case serial > i:
			return fmt.Errorf("missing shard serial %d before shard %d", i, serial)
		}
		if len(shard.Data) != ShardDataLength {
			return fmt.Errorf("shard %d payload: %w", i, &ShardLengthError{Actual: len(shard.Data), Expected: ShardDataLength})
		}
		if err := shard.Validate(); err != nil {
			return err
		}
		if shard.FileChecksum != fileChecksum {
			return fmt.Errorf("shard %d file CRC32C = %08x, want %08x", i, shard.FileChecksum, fileChecksum)
		}
	}
	if len(batch) < BatchQuorum {
		return fmt.Errorf("missing data shard %d: got %d data shards, need %d", len(batch), len(batch), BatchQuorum)
	}
	if len(batch) == BatchQuorum {
		return nil
	}

	// The format does not record the redundancy level. Parity rows of the
	// default matrix are independent of how many trailing rows were encoded.
	encoder, err := reedsolomon.New(BatchQuorum, len(batch)-BatchQuorum)
	if err != nil {
		return fmt.Errorf("create parity verifier: %w", err)
	}
	payloads := make([][]byte, len(batch))
	for i, shard := range batch {
		payloads[i] = shard.Data
	}
	ok, err := encoder.Verify(payloads)
	if err != nil {
		return fmt.Errorf("verify parity: %w", err)
	}
	if !ok {
		return errors.New("Reed-Solomon parity mismatch")
	}
	return nil
}

func (v *validator) verifyDigests(want batchDigests) error {
	var digest [HashLength]byte
	if actual := v.cumulativeHash.Sum(digest[:0]); !bytes.Equal(actual, want.hash[:]) {
		return fmt.Errorf("cumulative BLAKE3 mismatch: computed %x, expected %x", actual, want.hash)
	}
	if v.cumulativeCRC != want.crc32c {
		return fmt.Errorf("cumulative CRC32C mismatch: computed %08x, expected %08x", v.cumulativeCRC, want.crc32c)
	}
	return nil
}

func (v *validator) Close() error {
	if !v.closed {
		v.closed = true
		if v.err == nil {
			v.err = v.verifyFinal()
		}
		v.cumulativeHash = nil
	}
	return v.err
}

func (v *validator) verifyFinal() error {
	if !v.finalSeen {
		return &MissingFinalBatchError{Batches: v.batches, SourceBytes: v.sourceBytes}
	}
	serial := v.batches - 1
	if err := v.verifyDigests(v.finalDigests); err != nil {
		return fmt.Errorf("final batch %d: %w", serial, err)
	}
	if v.cumulativeCRC != v.fileChecksum {
		return fmt.Errorf("final batch %d: file CRC32C mismatch: computed %08x, shard postscript %08x", serial, v.cumulativeCRC, v.fileChecksum)
	}
	return nil
}
