package glaciate

import (
	"context"
	"encoding/binary"
	"hash"
	"io"
	"iter"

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

type Batch []Shard

// EachPrefixedDataBatch chunks a reader into batches of data, prefixed by a checksum, hash, and padding. The checksum is not computed at this stage, because it should cover the redundancy of the batch data and cover the entire batch including the prefix.
//
// This operation must be completed sequentially, because the cumulative hash must validate the entire contents of the io.Reader in the correct order.
//
// The `rChecksum` is the cumulative checksum for the entire io.Reader as well. It will written into each shard as postscript at the end of writing all the shards.
func EachPrefixedDataBatch(
	ctx context.Context,
	r io.Reader,
	rChecksum hash.Hash32,
) iter.Seq2[[]byte, error] {
	return func(yield func([]byte, error) bool) {
		var (
			buffer         []byte
			n              int // bytes read
			err            error
			cumulativeHash = blake3.New(HashLength, nil)
		)
		for {
			select {
			case <-ctx.Done():
				yield(nil, ctx.Err())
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
				n = ShardDataLength*BatchQuorum - BatchPrefixLength - n // padding length
				binary.BigEndian.PutUint16(buffer[ChecksumLength+HashLength:], uint16(n))
			case io.EOF: // no data remains
				return
			default: // read failed
				yield(nil, err)
				return
			}

			_, _ = cumulativeHash.Write(buffer[BatchPrefixLength:n])
			_ = copy(buffer[ChecksumLength:ChecksumLength+HashLength], cumulativeHash.Sum(nil))
			_, _ = rChecksum.Write(buffer[BatchPrefixLength:n])

			if !yield(buffer, nil) {
				return
			}
		}
	}
}
