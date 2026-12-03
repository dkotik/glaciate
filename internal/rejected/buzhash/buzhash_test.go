package buzhash

import (
	"fmt"
	"testing"
)

// ExampleNew64 scans a byte stream for a known block after bytes have been
// inserted before it. The output annotation makes the example an executable
// test as well as usage documentation.
func ExampleNew64() {
	const seed = 0x123456789ABCDEF0
	const windowSize = 4

	intactBlock := []byte("DATA")
	targetHash := HashBlock(intactBlock, seed)

	corruptedStream := []byte("xxxDATAyyy")
	bh := New64(windowSize, seed)

	for i, b := range corruptedStream {
		h := bh.Roll(b)
		if i >= windowSize-1 && h == targetHash {
			startOffset := i - windowSize + 1
			fmt.Printf("Match found at offset %d: %q\n", startOffset, corruptedStream[startOffset:i+1])
		}
	}
	// Output: Match found at offset 3: "DATA"
}

func TestBuzhash64RollingMatchesHashBlock(t *testing.T) {
	const seed = 0x123456789ABCDEF0

	tests := []struct {
		name       string
		windowSize int
	}{
		{name: "one-byte window", windowSize: 1},
		{name: "four-byte window", windowSize: 4},
		{name: "64-byte window", windowSize: 64},
		{name: "window larger than rotation width", windowSize: 65},
	}

	stream := make([]byte, 130)
	for i := range stream {
		stream[i] = byte(i * 37)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			bh := New64(tt.windowSize, seed)
			for end, b := range stream {
				got := bh.Roll(b)
				if end+1 < tt.windowSize {
					continue
				}

				start := end + 1 - tt.windowSize
				want := HashBlock(stream[start:end+1], seed)
				if got != want {
					t.Fatalf("hash for window [%d:%d] = %016x, want %016x", start, end+1, got, want)
				}
			}
		})
	}
}

func TestBuzhash64Reset(t *testing.T) {
	const seed = 0x123456789ABCDEF0
	const windowSize = 4

	tests := []struct {
		name   string
		before []byte
		after  []byte
	}{
		{name: "partial window", before: []byte("ab"), after: []byte("wxyz")},
		{name: "full window", before: []byte("abcd"), after: []byte("wxyz")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			bh := New64(windowSize, seed)
			for _, b := range tt.before {
				bh.Roll(b)
			}

			bh.Reset()
			if got := bh.Sum64(); got != 0 {
				t.Fatalf("Sum64() after Reset() = %016x, want 0", got)
			}

			fresh := New64(windowSize, seed)
			for i, b := range tt.after {
				got := bh.Roll(b)
				want := fresh.Roll(b)
				if got != want {
					t.Fatalf("hash after byte %d = %016x, want fresh hash %016x", i, got, want)
				}
			}
		})
	}
}

func TestNew64InvalidWindowSize(t *testing.T) {
	tests := []struct {
		name       string
		windowSize int
	}{
		{name: "zero", windowSize: 0},
		{name: "negative", windowSize: -1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			defer func() {
				if got := recover(); got != "buzhash: windowSize must be > 0" {
					t.Fatalf("New64(%d) panic = %v, want %q", tt.windowSize, got, "buzhash: windowSize must be > 0")
				}
			}()
			New64(tt.windowSize, 0)
		})
	}
}
