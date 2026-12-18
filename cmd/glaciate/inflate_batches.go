package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/dkotik/glaciate"
	"github.com/dkotik/glaciate/internal/batchinput"
	"lukechampine.com/blake3"
)

const inflateBatchCapacity = glaciate.BatchQuorum*glaciate.ShardDataLength - glaciate.BatchPrefixLength

// An iterator reads candidates from the current source position. It can ask the
// producer to retry at the last checkpoint by supplying a replacement factory
// instead of a candidate. An error always aborts rather than switching.
type newInflateIterator func(io.Reader) inflateIterator

type inflateIterator struct {
	next func(context.Context, []byte) (inflateCandidate, error)
	stop func()
}

func (i *inflateIterator) release() {
	if i.stop != nil {
		i.stop()
		i.stop = nil
	}
}

type inflateCandidate struct {
	size     int
	final    bool
	switchTo newInflateIterator
}

func fixedInflateIterator(input io.Reader) inflateIterator {
	r := bufio.NewReader(input)
	return inflateIterator{next: func(ctx context.Context, dst []byte) (inflateCandidate, error) {
		n, final, err := batchinput.Read(ctx, r, dst)
		return inflateCandidate{size: n, final: final}, err
	}}
}

func produceInflateBatches(
	ctx context.Context,
	source io.ReadSeeker,
	redundancy uint8,
	newIterator newInflateIterator,
	emit func([][]byte) error,
) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	offset, err := source.Seek(0, io.SeekCurrent)
	if err != nil {
		return fmt.Errorf("get starting inflate input offset: %w", err)
	}
	if offset < 0 {
		return fmt.Errorf("invalid starting inflate input offset %d", offset)
	}

	replay, _ := source.(*inflateReplay)
	if replay != nil {
		original := replay.input
		input, cleanup, prepareErr := interruptInflateInput(ctx, original)
		if prepareErr != nil {
			return fmt.Errorf("prepare inflate input: %w", prepareErr)
		}
		if cleanup != nil {
			replay.input = input
			defer func() {
				err = errors.Join(err, cleanup())
				replay.input = original
			}()
		}
	}

	active := newIterator(source)
	defer active.release()

	const groupSize = 8
	batches := make([][]byte, 0, groupSize)
	chunk := make([]byte, glaciate.BatchPrefixLength+inflateBatchCapacity)
	data := chunk[glaciate.BatchPrefixLength:]
	checksum := glaciate.NewCastagnoliHash()
	hash := blake3.New(glaciate.HashLength, nil)
	var digest [glaciate.HashLength]byte
	var switched bool
	for serial := uint64(0); ; {
		if err := ctx.Err(); err != nil {
			return err
		}
		candidate, err := active.next(ctx, data)
		if err != nil {
			return fmt.Errorf("read batch %d at source byte %d: %w", serial, offset, err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if candidate.switchTo != nil {
			if switched {
				return fmt.Errorf("batch %d at source byte %d: iterator already switched at this checkpoint", serial, offset)
			}
			active.release()
			pos, err := source.Seek(offset, io.SeekStart)
			if err != nil {
				return fmt.Errorf("restart batch %d at source byte %d: %w", serial, offset, err)
			}
			if pos != offset {
				return fmt.Errorf("restart batch %d: seek returned offset %d, want %d", serial, pos, offset)
			}
			active = candidate.switchTo(source)
			switched = true
			continue
		}

		n := candidate.size
		if n < 0 || n > len(data) || (!candidate.final && n != len(data)) || (n == 0 && serial != 0) {
			return fmt.Errorf("batch %d: invalid candidate size %d (final=%t)", serial, n, candidate.final)
		}
		if int64(n) > math.MaxInt64-offset {
			return fmt.Errorf("batch %d: source offset exceeds int64", serial)
		}
		_, _ = checksum.Write(data[:n])
		_, _ = hash.Write(data[:n])
		binary.BigEndian.PutUint32(chunk[:glaciate.ChecksumLength], checksum.Sum32())
		copy(chunk[glaciate.ChecksumLength:glaciate.ChecksumLength+glaciate.HashLength], hash.Sum(digest[:0]))
		var padding uint16
		if candidate.final {
			clear(data[n:])
			padding = uint16(len(data) - n + 1)
		}
		binary.BigEndian.PutUint16(chunk[glaciate.ChecksumLength+glaciate.HashLength:], padding)

		batch, err := glaciate.NewBatch(glaciate.PrefixedChunk{BatchSerialNumber: serial, Chunk: chunk}, redundancy)
		if err != nil {
			return fmt.Errorf("encode batch %d: %w", serial, err)
		}
		batches = append(batches, batch)
		offset += int64(n)
		if replay != nil {
			if err := replay.commitThrough(offset); err != nil {
				return fmt.Errorf("accept batch %d: %w", serial, err)
			}
		}
		if candidate.final {
			return emit(batches)
		}
		if len(batches) == groupSize {
			if err := emit(batches); err != nil {
				return err
			}
			batches = make([][]byte, 0, groupSize)
		}
		serial++
		switched = false
	}
}
