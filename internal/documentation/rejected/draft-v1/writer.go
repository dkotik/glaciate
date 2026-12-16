package glaciate

import (
	"hash"
	"hash/crc32"
	"io"
	"os"

	"github.com/dkotik/glaciate/internal/documentation/rejected/escapedtlms"
)

// ShardWriter streams data shards with appended check sum and tag.
type ShardWriter struct {
	Encoder *escapedtlms.Encoder
	Tagger  Tagger
	Hash    hash.Hash32
}

// NewShardWriter creates the destination file and prepares a writer.
func NewShardWriter(
	destination string,
	telomereCount int,
	tagger Tagger,
) (w *ShardWriter, closer func() error, err error) {
	f, err := os.Create(destination)
	if err != nil {
		return nil, nil, err
	}
	tlm, err := escapedtlms.NewEncoder(f, telomereCount)
	if err != nil {
		return nil, nil, err
	}
	if _, err = tlm.Cut(); err != nil {
		return nil, nil, err
	}
	return &ShardWriter{
		Encoder: tlm,
		Tagger:  tagger,
		Hash:    crc32.New(castagnoliTable),
	}, f.Close, nil
}

func (w *ShardWriter) Write(tag, shard []byte) (err error) {
	var n int
	{ // write checksum
		w.Hash.Reset()
		_, err = w.Hash.Write(tag)
		if err != nil {
			return err
		}
		_, err = w.Hash.Write(shard)
		if err != nil {
			return err
		}
		n, err = w.Encoder.Write(w.Hash.Sum(nil))
		if err != nil {
			return err
		}
		if n != TagBytesForCRC {
			return io.ErrShortWrite
		}
	}
	{ // write tag
		n, err = w.Encoder.Write(tag)
		if err != nil {
			return err
		}
		if n != TagSize {
			return io.ErrShortWrite
		}
	}

	n, err = w.Encoder.Write(shard)
	if err != nil {
		return err
	}
	if n != len(shard) {
		return io.ErrShortWrite
	}
	if _, err = w.Encoder.Cut(); err != nil {
		return err
	}
	return nil
}

// Stream writes shards until the channel is closed. Prepends check sum
// and tag to each shard, and appends a telomere sequence.
func (w *ShardWriter) Stream(shards <-chan []byte) (err error) {
	for shard := range shards {
		if err = w.Write(w.Tagger.Bytes(), shard); err != nil {
			break
		}
		if err = w.Tagger.Next(); err != nil {
			break
		}
	}
	return err
}
