package gopar3

import (
	"hash"
	"hash/crc32"
	"io"
	"os"

	"github.com/dkotik/gopar3/telomeres"
)

// ShardWriter streams data shards with appended check sum and tag.
type ShardWriter struct {
	Encoder *telomeres.Encoder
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
	tlm, err := telomeres.NewEncoder(f, telomereCount)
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

type writer struct {
	encoder *telomeres.Encoder
	tagger  Tagger
	crc     hash.Hash32
}

// TODO: deprecate
func NewWriter(w *telomeres.Encoder, t Tagger) (io.Writer, error) {
	if _, err := w.Cut(); err != nil {
		return nil, err
	}
	return &writer{
		encoder: w,
		tagger:  t,
		crc:     crc32.New(castagnoliTable),
	}, nil
}

func (w *writer) Write(b []byte) (n int, err error) {
	{ // write checksum
		w.crc.Reset()
		_, err = w.crc.Write(w.tagger.Bytes())
		if err != nil {
			return 0, err
		}
		_, err = w.crc.Write(b)
		if err != nil {
			return 0, err
		}
		n, err = w.encoder.Write(w.crc.Sum(nil))
		if err != nil {
			return 0, err
		}
		if n != TagBytesForCRC {
			return 0, io.ErrShortWrite
		}
	}

	{ // write tag
		n, err = w.encoder.Write(w.tagger.Bytes())
		if err != nil {
			return 0, err
		}
		if n != TagSize {
			return 0, io.ErrShortWrite
		}
	}

	n, err = w.encoder.Write(b)
	if err != nil {
		return n, err
	}
	if n != len(b) {
		return n, io.ErrShortWrite
	}
	if _, err = w.encoder.Cut(); err != nil {
		return n, err
	}
	return n, w.tagger.Next()
}
