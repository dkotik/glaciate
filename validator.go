package glaciate

import (
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/klauspost/reedsolomon"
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

	// FinalBatch reports the final batch once Validate has accepted its
	// shards. Its checksums are available only after Close succeeds.
	FinalBatch() (FinalBatchStatus, bool)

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

// FinalBatchStatus describes the accepted final batch. BLAKE3 and CRC32C
// are the digests of the original stream and are set only if Verified is true.
type FinalBatchStatus struct {
	Serial   uint64
	Verified bool
	BLAKE3   [HashLength]byte
	CRC32C   uint32
}

type validator struct {
	stream batchStream
}

func (v *validator) Validate(shards []Shard) error {
	if v.stream.closed {
		return io.ErrClosedPipe
	}
	if v.stream.err != nil {
		return v.stream.err
	}

	sortShards(shards)
	for len(shards) > 0 {
		end, _ := firstShardBatch(shards)
		if err := v.validateBatch(shards[:end]); err != nil {
			v.stream.err = fmt.Errorf("validate batch %d: %w", shards[0].BatchSerial, err)
			return v.stream.err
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
	if err := v.stream.checkNext(batch[0].BatchSerial); err != nil {
		return err
	}

	fileChecksum := v.stream.fileChecksum
	if v.stream.batches == 0 {
		fileChecksum = batch[0].FileChecksum
	}
	if err := validateBatchShards(batch, fileChecksum); err != nil {
		return err
	}

	var data batchData
	for i, shard := range batch[:BatchQuorum] {
		data[i] = shard.Data
	}
	_, err := v.stream.addBatch(data, fileChecksum)
	return err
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

func (v *validator) FinalBatch() (FinalBatchStatus, bool) {
	if !v.stream.finalSeen {
		return FinalBatchStatus{}, false
	}
	status := FinalBatchStatus{Serial: v.stream.batches - 1}
	if v.stream.finalVerified {
		status.Verified = true
		status.BLAKE3 = v.stream.finalDigests.hash
		status.CRC32C = v.stream.finalDigests.crc32c
	}
	return status, true
}

func (v *validator) Close() error {
	return v.stream.close()
}
