package crc64rolling

import (
	"fmt"
	"hash/crc64"
	"testing"
)

// ExampleNew scans a stream for a known block after bytes have been inserted
// before it. The output annotation makes the example an executable test as well
// as usage documentation.
func ExampleNew() {
	table := crc64.MakeTable(crc64.ISO)
	block := []byte("HELLO_PAR3_BLOCK")
	expected := crc64.Checksum(block, table)

	stream := []byte("corrupted_prefix_HELLO_PAR3_BLOCK_suffix")
	rc := New(len(block))

	for i, b := range stream {
		got := rc.Roll(b)
		if i >= len(block)-1 && got == expected {
			start := i - len(block) + 1
			fmt.Printf("Exact CRC-64-ISO match at offset %d: %q (0x%016x)\n", start, stream[start:i+1], got)
		}
	}
	// Output: Exact CRC-64-ISO match at offset 17: "HELLO_PAR3_BLOCK" (0xb4d113b63dc36911)
}

func TestRollingCRC64MatchesChecksum(t *testing.T) {
	table := crc64.MakeTable(crc64.ISO)

	tests := []struct {
		name       string
		windowSize int
	}{
		{name: "one-byte window", windowSize: 1},
		{name: "demo block size", windowSize: len("HELLO_PAR3_BLOCK")},
		{name: "64-byte window", windowSize: 64},
		{name: "window larger than 64 bytes", windowSize: 65},
		{name: "multi-byte advance powers", windowSize: 128},
	}

	stream := make([]byte, 260)
	for i := range stream {
		stream[i] = byte(i * 37)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rc := New(tt.windowSize)
			for end, b := range stream {
				got := rc.Roll(b)

				start := 0
				if end+1 > tt.windowSize {
					start = end + 1 - tt.windowSize
				}
				want := crc64.Checksum(stream[start:end+1], table)
				if got != want {
					t.Fatalf("checksum for window [%d:%d] = %016x, want %016x", start, end+1, got, want)
				}
			}
		})
	}
}

func TestRollingCRC64Reset(t *testing.T) {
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

			rc := New(windowSize)
			for _, b := range tt.before {
				rc.Roll(b)
			}

			rc.Reset()
			if got := rc.Sum64(); got != 0 {
				t.Fatalf("Sum64() after Reset() = %016x, want 0", got)
			}

			fresh := New(windowSize)
			for i, b := range tt.after {
				got := rc.Roll(b)
				want := fresh.Roll(b)
				if got != want {
					t.Fatalf("checksum after byte %d = %016x, want fresh checksum %016x", i, got, want)
				}
			}
		})
	}
}

func TestNewInvalidWindowSize(t *testing.T) {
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
				if got := recover(); got != "rollingcrc64: windowSize must be > 0" {
					t.Fatalf("New(%d) panic = %v, want %q", tt.windowSize, got, "rollingcrc64: windowSize must be > 0")
				}
			}()
			New(tt.windowSize)
		})
	}
}
