package glaciate

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash"
	"io"
	"iter"

	"github.com/klauspost/reedsolomon"
	"lukechampine.com/blake3"
)

const (
	// BatchQuorum is the number of data shards in a batch.
	BatchQuorum = 7

	// BatchPaddingEncodedLength is the size of the batch padding field in bytes.
	BatchPaddingEncodedLength = 2

	// BatchPrefixLength is the size of the batch metadata prefix in bytes. The prefix is written before the batch data in the first shard.
	BatchPrefixLength = ChecksumLength + HashLength + BatchPaddingEncodedLength
)

type PrefixedChunk struct {
	BatchSerialNumber uint64
	Chunk             []byte
}

// EachPrefixedChunk chunks a reader into batches of data, prefixed by a checksum, hash, and padding. The checksum is not computed at this stage, because it should cover the redundancy of the batch data and cover the entire batch including the prefix.
//
// This operation must be completed sequentially, because the cumulative hash must validate the entire contents of the io.Reader in the correct order.
//
// The `rChecksum` is the cumulative checksum for the entire io.Reader as well. It will written into each shard as postscript at the end of writing all the shards.
func EachPrefixedChunk(
	ctx context.Context,
	r io.Reader,
	rChecksum hash.Hash32,
) iter.Seq2[PrefixedChunk, error] {
	return func(yield func(PrefixedChunk, error) bool) {
		var (
			buffer, data   []byte
			serial         uint64
			n              int // bytes read
			err            error
			cumulativeHash = blake3.New(HashLength, nil)
		)
		for {
			select {
			case <-ctx.Done():
				yield(PrefixedChunk{
					BatchSerialNumber: serial,
					Chunk:             buffer,
				}, ctx.Err())
				return
			default:
			}

			buffer = make([]byte, ShardDataLength*BatchQuorum)
			n, err = io.ReadAtLeast(
				r, buffer[BatchPrefixLength:],
				ShardDataLength*BatchQuorum-BatchPrefixLength,
			)

			switch err {
			case nil:
				// full batch: n == len(buffer) without padding
			case io.ErrUnexpectedEOF:
				padding := ShardDataLength*BatchQuorum - BatchPrefixLength - n // padding length
				binary.BigEndian.PutUint16(buffer[ChecksumLength+HashLength:], uint16(padding))
			case io.EOF: // no data remains
				return
			default: // read failed
				yield(PrefixedChunk{
					BatchSerialNumber: serial,
					Chunk:             buffer,
				}, err)
				return
			}

			data = buffer[BatchPrefixLength : BatchPrefixLength+n]
			_, _ = cumulativeHash.Write(data)
			_ = copy(buffer[ChecksumLength:ChecksumLength+HashLength], cumulativeHash.Sum(nil))
			_, _ = rChecksum.Write(data)

			if !yield(PrefixedChunk{
				BatchSerialNumber: serial,
				Chunk:             buffer,
			}, nil) {
				return
			}
			serial++
		}
	}
}

type Batch []Shard

func NewBatch(
	chunk PrefixedChunk,
	redundancy uint8,
) (Batch, error) {
	if want := ShardDataLength * BatchQuorum; len(chunk.Chunk) != want {
		return nil, fmt.Errorf("invalid prefixed chunk length: got %d bytes, want %d", len(chunk.Chunk), want)
	}
	total := BatchQuorum + int(redundancy)
	if total > 1<<(8*ShardSerialInBatchEncodedLength) {
		return nil, fmt.Errorf("batch has %d shards, exceeding the shard serial number capacity", total)
	}
	batch := make(Batch, total)
	shards := make([][]byte, total)
	checksum := NewCastagnoliHash()
	var data []byte

	for i := range BatchQuorum {
		data = chunk.Chunk[ShardDataLength*i : ShardDataLength*(i+1)]
		shards[i] = data
		checksum.Reset()
		checksum.Write(data)
		batch[i] = Shard{
			Data:        data,
			ShardSerial: uint8(i),
			BatchSerial: chunk.BatchSerialNumber,
			Checksum:    checksum.Sum32(),
		}
	}
	if redundancy == 0 {
		return batch, nil
	}
	encoder, err := reedsolomon.New(BatchQuorum, int(redundancy))
	if err != nil {
		return nil, err
	}
	for i := BatchQuorum; i < total; i++ {
		shards[i] = make([]byte, ShardDataLength)
	}
	if err := encoder.Encode(shards); err != nil {
		return nil, err
	}
	for i := BatchQuorum; i < total; i++ {
		checksum.Reset()
		checksum.Write(shards[i])
		batch[i] = Shard{
			Data:        shards[i],
			ShardSerial: uint8(i),
			BatchSerial: chunk.BatchSerialNumber,
			Checksum:    checksum.Sum32(),
		}
	}
	return batch, nil
}

// EncodeBatchSerial encodes i as a five-byte big-endian unsigned integer.
// It panics if i exceeds the batch serial field's capacity.
func EncodeBatchSerial(i uint64) []byte {
	if i >= 1<<(8*ShardBatchSerialEncodedLength) {
		panic("batch serial number exceeds its encoded capacity")
	}
	serial := make([]byte, ShardBatchSerialEncodedLength)
	for j := len(serial) - 1; j >= 0; j-- {
		serial[j] = byte(i)
		i >>= 8
	}
	return serial
}
