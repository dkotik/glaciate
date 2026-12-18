package main

import (
	"errors"
	"fmt"
	"io"
	"math"
)

const inflateReplayCapacity = 4 * inflateBatchCapacity

var errInflateReplayWindow = errors.New("inflate replay window is full")

// inflateReplay lets a single owner seek within the uncommitted part of a
// forward-only stream. The ring retains offsets [checkpoint, end).
type inflateReplay struct {
	input io.Reader
	ring  [inflateReplayCapacity]byte

	checkpoint int64
	cursor     int64
	end        int64
	eof        bool
}

func newInflateReplay(input io.Reader) *inflateReplay {
	return &inflateReplay{input: input}
}

func (r *inflateReplay) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	capacity := int64(len(r.ring))
	index := r.cursor % capacity
	if r.cursor < r.end {
		// A replay read never touches upstream, even if p has room for more.
		p = p[:min(int64(len(p)), r.end-r.cursor)]
		first := copy(p, r.ring[index:])
		copy(p[first:], r.ring[:])
		r.cursor += int64(len(p))
		return len(p), nil
	}
	if r.eof {
		return 0, io.EOF
	}
	space := capacity - (r.end - r.checkpoint)
	if space == 0 {
		return 0, errInflateReplayWindow
	}
	size := min(int64(len(p)), space, math.MaxInt64-r.end)
	if size == 0 {
		return 0, errors.New("inflate replay offset exceeds int64")
	}
	n, err := r.input.Read(p[:size:size])
	if n < 0 || int64(n) > size {
		return 0, fmt.Errorf("inflate replay: invalid read count %d for %d-byte buffer", n, size)
	}
	first := copy(r.ring[index:], p[:n])
	copy(r.ring[:], p[first:n])
	r.end += int64(n)
	r.cursor = r.end
	if err == io.EOF {
		r.eof = true
		if n != 0 {
			err = nil
		}
	}
	return n, err
}

func (r *inflateReplay) Seek(offset int64, whence int) (int64, error) {
	var base int64
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		base = r.cursor
	default:
		return r.cursor, fmt.Errorf("inflate replay: unsupported seek origin %d", whence)
	}
	// Check the relative range before adding so extreme offsets cannot wrap.
	if offset < r.checkpoint-base || offset > r.end-base {
		return r.cursor, fmt.Errorf("inflate replay: seek offset %d from %d outside [%d, %d]", offset, base, r.checkpoint, r.end)
	}
	r.cursor = base + offset
	return r.cursor, nil
}

func (r *inflateReplay) commitThrough(offset int64) error {
	if offset < r.checkpoint || offset > r.cursor {
		return fmt.Errorf("inflate replay: commit offset %d outside [%d, %d]", offset, r.checkpoint, r.cursor)
	}
	r.checkpoint = offset
	return nil
}
