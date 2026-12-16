package glaciate

import (
	"context"
	"encoding/binary"
	"io"
	"iter"
)

const (
	// DefaultShardRedundancy is the default number of redundant shards to store for each batch.
	DefaultShardRedundancy = 1

	// ShardLength is the total encoded shard size in bytes, including telomeres.
	ShardLength = 4 * 1024
	// ShardTelomeres marks both ends of an encoded shard.
	ShardTelomeres = "::::"
	// ShardTelomeresLength is the size of either boundary marker in bytes.
	ShardTelomeresLength = len(ShardTelomeres)
	// ShardBodyLength is the encoded shard length before the writer adds telomeres.
	ShardBodyLength = ShardLength - 2*ShardTelomeresLength
	// ShardBatchSerialEncodedLength is the size of the batch serial number in bytes.
	ShardBatchSerialEncodedLength = 5
	// ShardSerialInBatchEncodedLength is the size of the shard serial number in bytes.
	ShardSerialInBatchEncodedLength = 1
	// ShardDataLength is the data capacity of a shard in bytes without both telomeres, batch serial number, shard serial number, and two checksums.
	ShardDataLength = ShardBodyLength - (ShardBatchSerialEncodedLength + ShardSerialInBatchEncodedLength + 2*ChecksumLength)
)

type Shard struct {
	Data         []byte
	ShardSerial  uint8
	BatchSerial  uint64
	FileChecksum uint32
	Checksum     uint32
}

// EncodeShardSerial encodes serial as exactly one byte. Endianness makes no difference for a single byte—big-endian and little-endian representations are identical. []byte{i} produces exactly that byte on every architecture.
func EncodeShardSerial(i uint8) []byte {
	return []byte{i}
}

// EachShard reads fixed-size encoded shards and validates their body checksums.
// Telomeres and the stored shard checksum are excluded from checksum coverage.
func EachShard(
	ctx context.Context,
	r io.Reader,
) iter.Seq2[Shard, error] {
	return func(yield func(Shard, error) bool) {
		checksum := NewCastagnoliHash()
		for {
			if err := ctx.Err(); err != nil {
				yield(Shard{}, err)
				return
			}
			encoded := make([]byte, ShardLength)
			n, err := io.ReadFull(r, encoded)
			if err == io.EOF && n == 0 {
				return
			}
			if err != nil {
				if err == io.EOF || err == io.ErrUnexpectedEOF {
					err = &ShardLengthError{Actual: n, Expected: ShardLength}
				}
				yield(Shard{}, err)
				return
			}

			body := encoded[ShardTelomeresLength : ShardLength-ShardTelomeresLength]
			serialStart := ShardDataLength + ShardSerialInBatchEncodedLength
			fileChecksumStart := serialStart + ShardBatchSerialEncodedLength
			shardChecksumStart := len(body) - ChecksumLength
			shard := Shard{
				Data:         body[:ShardDataLength],
				ShardSerial:  body[ShardDataLength],
				FileChecksum: binary.BigEndian.Uint32(body[fileChecksumStart:shardChecksumStart]),
				Checksum:     binary.BigEndian.Uint32(body[shardChecksumStart:]),
			}
			for _, b := range body[serialStart:fileChecksumStart] {
				shard.BatchSerial = shard.BatchSerial<<8 | uint64(b)
			}
			checksum.Reset()
			_, _ = checksum.Write(body[:shardChecksumStart])
			if actual := checksum.Sum32(); actual != shard.Checksum {
				yield(shard, &ShardChecksumError{
					BatchSerial: shard.BatchSerial,
					ShardSerial: shard.ShardSerial,
					Actual:      actual,
					Expected:    shard.Checksum,
				})
				return
			}
			if !yield(shard, nil) {
				return
			}
		}
	}
}
