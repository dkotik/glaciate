package glaciate

import (
	"context"
	"encoding/binary"
	"hash/crc32"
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

// Validate checks the CRC32C of the data, serial fields, and file checksum.
func (s Shard) Validate() error {
	var tag [ShardSerialInBatchEncodedLength + ShardBatchSerialEncodedLength + ChecksumLength]byte
	tag[0] = s.ShardSerial
	for i := range ShardBatchSerialEncodedLength {
		tag[ShardBatchSerialEncodedLength-i] = byte(s.BatchSerial >> (8 * i))
	}
	binary.BigEndian.PutUint32(tag[ShardSerialInBatchEncodedLength+ShardBatchSerialEncodedLength:], s.FileChecksum)
	actual := crc32.Update(crc32.Checksum(s.Data, castagnoliTable), castagnoliTable, tag[:])
	if actual != s.Checksum {
		return &ShardChecksumError{
			BatchSerial: s.BatchSerial,
			ShardSerial: s.ShardSerial,
			Actual:      actual,
			Expected:    s.Checksum,
		}
	}
	return nil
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
			if err := shard.Validate(); err != nil {
				yield(shard, err)
				return
			}
			if !yield(shard, nil) {
				return
			}
		}
	}
}

// IsShard reports whether r begins with a valid shard, consuming only that shard.
// func IsShard(ctx context.Context, r io.Reader) bool {
// 	for _, err := range EachShard(ctx, r) {
// 		return err == nil
// 	}
// 	return false
// }
