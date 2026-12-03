// Package buzhash implements a deterministic 64-bit Buzhash for byte slices
// and fixed-size sliding windows. Buzhash64 returns the hash of the bytes seen
// so far while its window fills, then the hash of the current window; HashBlock
// computes the same hash for a complete slice in one pass. Use the same seed
// wherever hashes are compared. Buzhash is non-cryptographic.
package buzhash

import (
	"math/bits"
	"math/rand/v2"
)

/*

Here is a clean, zero-allocation 64-bit Buzhash implementation in Go using math/bits (which compiles down to native CPU ROLQ / RORQ instructions).

To make it practical for a parity/backup tool, it includes both a stateless Sum64 helper (for hashing initial manifest blocks) and a rolling Buzhash64 struct with a ring buffer (for sliding across damaged files byte-by-byte).

*/

// Buzhash64 computes a 64-bit rolling hash over a fixed-size sliding window.
type Buzhash64 struct {
	table    [256]uint64
	outTable [256]uint64 // Pre-rotated table for removing outgoing bytes
	ring     []byte
	pos      int
	count    int
	hash     uint64
}

// New64 creates a new 64-bit Buzhash with the given window size and deterministic seed.
// Both the manifest creator and recovery scanner must use the exact same seed.
func New64(windowSize int, seed uint64) *Buzhash64 {
	if windowSize <= 0 {
		panic("buzhash: windowSize must be > 0")
	}

	b := &Buzhash64{
		ring: make([]byte, windowSize),
	}

	// Generate a deterministic 256-entry lookup table using PCG.
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	rot := windowSize % 64

	for i := range 256 {
		val := rng.Uint64()
		b.table[i] = val
		// Precompute rotl(table[i], windowSize) so Roll() avoids extra rotations.
		b.outTable[i] = bits.RotateLeft64(val, rot)
	}

	return b
}

// Roll advances the sliding window by one byte and returns the updated hash.
func (b *Buzhash64) Roll(in byte) uint64 {
	if b.count < len(b.ring) {
		// Window is still filling up.
		b.ring[b.pos] = in
		b.pos = (b.pos + 1) % len(b.ring)
		b.count++
		b.hash = bits.RotateLeft64(b.hash, 1) ^ b.table[in]
		return b.hash
	}

	// Window is full: evict oldest byte and insert new byte in O(1).
	out := b.ring[b.pos]
	b.ring[b.pos] = in
	b.pos = (b.pos + 1) % len(b.ring)

	b.hash = bits.RotateLeft64(b.hash, 1) ^ b.outTable[out] ^ b.table[in]
	return b.hash
}

// Sum64 returns the current 64-bit hash value.
func (b *Buzhash64) Sum64() uint64 {
	return b.hash
}

// Reset clears the sliding window state while keeping the lookup tables.
func (b *Buzhash64) Reset() {
	clear(b.ring)
	b.pos = 0
	b.count = 0
	b.hash = 0
}

// HashBlock computes the 64-bit Buzhash of a complete slice in one pass.
// Useful when building the initial parity manifest without allocating a ring buffer.
func HashBlock(data []byte, seed uint64) uint64 {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	var table [256]uint64
	for i := range 256 {
		table[i] = rng.Uint64()
	}

	var h uint64
	for _, v := range data {
		h = bits.RotateLeft64(h, 1) ^ table[v]
	}
	return h
}
