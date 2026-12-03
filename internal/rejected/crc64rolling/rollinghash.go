// Package crc64rolling provides an incremental CRC-64-ISO checksum over a
// fixed-size sliding window. While the window fills, Roll returns the checksum
// of the bytes seen so far; after it fills, each result matches
// crc64.Checksum for the current window. CRC-64 is for error detection, not
// cryptographic security.
package crc64rolling

import (
	"hash/crc64"
)

// isoTable caches the standard CRC-64-ISO lookup table.
var isoTable = crc64.MakeTable(crc64.ISO)

// RollingCRC64 computes a rolling CRC-64-ISO checksum over a fixed-size sliding window.
// Every full window produces the exact same uint64 as crc64.Checksum(window, crc64.MakeTable(crc64.ISO)).
type RollingCRC64 struct {
	outTable [256]uint64
	ring     []byte
	pos      int
	count    int
	crc      uint64
}

// New creates a rolling CRC-64-ISO scanner for a fixed window size.
func New(windowSize int) *RollingCRC64 {
	if windowSize <= 0 {
		panic("rollingcrc64: windowSize must be > 0")
	}

	r := &RollingCRC64{
		ring: make([]byte, windowSize),
		crc:  0,
	}

	// Precompute the correction for removing each outgoing byte. Advancing the
	// checksum of that byte by windowSize zero bytes includes the CRC's fixed
	// initial/final state offset as well as the byte's contribution.
	for b := range 256 {
		val := crc64.Update(0, isoTable, []byte{byte(b)})
		r.outTable[b] = advanceZeros(val, windowSize)
	}

	return r
}

// advanceZeros advances a reflected CRC-64-ISO value by n zero bytes in O(log n) steps
// using matrix/polynomial squaring in GF(2).
func advanceZeros(crc uint64, n int) uint64 {
	if n <= 0 {
		return crc
	}
	// Build operator for 1 zero byte: T(x) = (x >> 8) ^ isoTable[byte(x)]
	// Instead of full matrix exponentiation, for typical block sizes (e.g., 4KB-1MB),
	// a direct loop or squaring operator works; here we use GF(2) operator squaring for O(log n) setup.
	var op [64]uint64
	for bit := range 64 {
		v := uint64(1) << bit
		op[bit] = (v >> 8) ^ isoTable[byte(v)]
	}

	// Square `op` according to bits of `n`
	for n > 0 {
		if n&1 == 1 {
			crc = applyOp(&op, crc)
		}
		n >>= 1
		if n > 0 {
			var nextOp [64]uint64
			for bit := range 64 {
				nextOp[bit] = applyOp(&op, op[bit])
			}
			op = nextOp
		}
	}
	return crc
}

func applyOp(op *[64]uint64, v uint64) uint64 {
	var res uint64
	for v != 0 {
		// Isolate lowest set bit
		lsb := v & -v
		// Find bit index using De Bruijn / trailing zeros
		idx := trailingZeros64(lsb)
		res ^= op[idx]
		v ^= lsb
	}
	return res
}

func trailingZeros64(x uint64) int {
	// Using standard bit trick (or import "math/bits" and call bits.TrailingZeros64(x))
	const debruijn64 = 0x03f79d71b4cb0a89
	var index64 = [64]int{
		0, 1, 48, 2, 57, 49, 28, 3,
		61, 58, 50, 42, 38, 29, 17, 4,
		62, 55, 59, 36, 53, 51, 43, 22,
		45, 39, 33, 30, 24, 18, 12, 5,
		63, 47, 56, 27, 60, 41, 37, 16,
		54, 35, 52, 21, 44, 32, 23, 11,
		46, 26, 40, 15, 34, 20, 31, 10,
		25, 14, 19, 9, 13, 8, 7, 6,
	}
	return index64[((x)*debruijn64)>>58]
}

// Roll slides the window forward by 1 byte and returns the updated CRC-64-ISO checksum.
func (r *RollingCRC64) Roll(in byte) uint64 {
	if r.count < len(r.ring) {
		r.ring[r.pos] = in
		r.pos++
		if r.pos == len(r.ring) {
			r.pos = 0
		}
		r.count++

		// Standard CRC-64-ISO byte update
		r.crc = ^r.crc
		r.crc = (r.crc >> 8) ^ isoTable[byte(r.crc)^in]
		r.crc = ^r.crc
		return r.crc
	}

	// Window is full: evict oldest byte and append new byte
	out := r.ring[r.pos]
	r.ring[r.pos] = in
	r.pos++
	if r.pos == len(r.ring) {
		r.pos = 0
	}

	// Step 1: Advance CRC with `in`
	c := ^r.crc
	c = (c >> 8) ^ isoTable[byte(c)^in]
	c = ^c

	// The precomputed correction includes the fixed CRC state offset, so XOR it
	// directly to remove the outgoing byte and restore the window-length checksum.
	r.crc = c ^ r.outTable[out]
	return r.crc
}

// Sum64 returns the current CRC-64-ISO value.
func (r *RollingCRC64) Sum64() uint64 {
	return r.crc
}

// Reset clears the sliding window state while keeping the precomputed eviction table.
func (r *RollingCRC64) Reset() {
	clear(r.ring)
	r.pos = 0
	r.count = 0
	r.crc = 0
}
