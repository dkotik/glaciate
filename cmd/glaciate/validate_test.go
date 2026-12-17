package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/dkotik/glaciate"
	"github.com/urfave/cli/v3"
	"lukechampine.com/blake3"
)

func runValidateCommand(ctx context.Context, output io.Writer, args ...string) error {
	verbose := *flagVerbose
	app := &cli.Command{
		Name: "glaciate", Writer: output, ErrWriter: io.Discard,
		Commands: []*cli.Command{{Name: "validate", ArgsUsage: "[...FILES]", Flags: []cli.Flag{&verbose}, Action: cmdValidate}},
	}
	return app.Run(ctx, append([]string{"glaciate", "validate"}, args...))
}

func validateTestInflate(t *testing.T, encoded string, original []byte, split int, redundancy string) []string {
	t.Helper()
	input := filepath.Join(filepath.Dir(encoded), "original")
	if err := os.WriteFile(input, original, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := runSplitInflateCommand(t, input, "--split", strconv.Itoa(split), "--redundancy", redundancy, "--output", encoded); err != nil {
		t.Fatal(err)
	}
	paths := make([]string, split)
	for i := range paths {
		paths[i] = splitOutputPath(encoded, i+1, split)
	}
	return paths
}

func TestCmdValidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		length    int
		split     int
		discover  bool
		extracted bool
	}{
		{name: "empty original"},
		{name: "interleaved source spanning multiple groups", length: 8*restoreTestCapacity + 23},
		{name: "split parts out of order", length: 2*restoreTestCapacity + 23, split: 3},
		{name: "discover split siblings from one path", length: 2*restoreTestCapacity + 23, split: 3, discover: true},
		{name: "split set with an unused part", length: 23, split: 9, discover: true},
		{name: "extracted shard bodies out of order", length: restoreTestCapacity + 23, extracted: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			encoded := filepath.Join(dir, "backup.tar.gla")
			original := restoreTestData(tt.length)
			paths := []string{encoded}
			if tt.split > 0 {
				paths = validateTestInflate(t, encoded, original, tt.split, "1%")
			} else {
				writeChecksumFixture(t, encoded, original)
			}
			if tt.extracted {
				shardsDir := encoded + ".shards"
				if err := extractSource(t.Context(), encoded, shardsDir); err != nil {
					t.Fatal(err)
				}
				var err error
				paths, err = filepath.Glob(filepath.Join(shardsDir, "*.glashard"))
				if err != nil || len(paths) != 2*(glaciate.BatchQuorum+1) {
					t.Fatalf("found %d extracted shards, error %v", len(paths), err)
				}
			}
			slices.Reverse(paths)
			if tt.discover {
				paths = paths[:1]
			}
			var stdout bytes.Buffer
			if err := runValidateCommand(t.Context(), &stdout, paths...); err != nil {
				t.Fatal(err)
			}
			if stdout.Len() != 0 {
				t.Errorf("validate unexpectedly wrote to stdout: %q", stdout.String())
			}
			if _, err := os.Stat(filepath.Join(dir, "backup.tar")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("validate created a restored file: %v", err)
			}
		})
	}
}

func TestCmdValidateVerbose(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		length  int
		batches int
		split   bool
	}{
		{name: "empty original", batches: 1},
		{name: "full final batch", length: restoreTestCapacity, batches: 1},
		{name: "interleaved batches from a discovered split set", length: 2*restoreTestCapacity + 23, batches: 3, split: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "backup.gla")
			original := restoreTestData(tt.length)
			if tt.split {
				path = validateTestInflate(t, path, original, 3, "1%")[1]
			} else {
				writeChecksumFixture(t, path, original)
			}
			var stdout bytes.Buffer
			if err := runValidateCommand(t.Context(), &stdout, "--verbose", path); err != nil {
				t.Fatal(err)
			}
			var want strings.Builder
			for serial := range tt.batches {
				fmt.Fprintf(&want, "batch %d: ok\n", serial)
			}
			crc := crc32.Checksum(original, crc32.MakeTable(crc32.Castagnoli))
			fmt.Fprintf(&want, "final BLAKE3: %x\nfinal CRC32C: %08x\n", blake3.Sum256(original), crc)
			if got := stdout.String(); got != want.String() {
				t.Errorf("validate --verbose stdout = %q, want %q", got, want.String())
			}
		})
	}
}

func TestCmdValidateRejectsDamagedStream(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		length     int
		okBatches  int
		batchFails bool
		change     func([]byte) []byte
		want       string
	}{
		{name: "corrupt data shard", length: 23, batchFails: true, want: "batch 0 shard 0 checksum", change: func(raw []byte) []byte {
			raw[glaciate.ShardTelomeresLength+glaciate.BatchPrefixLength] ^= 1
			return raw
		}},
		{name: "corrupt parity shard", length: 23, batchFails: true, want: "batch 0 shard 7 checksum", change: func(raw []byte) []byte {
			raw[glaciate.BatchQuorum*glaciate.ShardLength+glaciate.ShardTelomeresLength] ^= 1
			return raw
		}},
		{name: "truncated parity record", length: 23, want: "shard length", change: func(raw []byte) []byte {
			return raw[:len(raw)-1]
		}},
		{name: "missing final batch", length: 8*restoreTestCapacity + 23, okBatches: 8, want: "no final batch after validating 8 batches", change: func(raw []byte) []byte {
			// The final batch occupies a separate interweaving group.
			return raw[:len(raw)-(glaciate.BatchQuorum+1)*glaciate.ShardLength]
		}},
		{name: "final BLAKE3 mismatch with valid shard CRC", length: 23, batchFails: true, want: "final batch 0: cumulative BLAKE3 mismatch", change: func(raw []byte) []byte {
			// Drop trailing parity so the forged tag is caught by the cumulative digest check.
			raw = raw[:glaciate.BatchQuorum*glaciate.ShardLength]
			body := raw[glaciate.ShardTelomeresLength : glaciate.ShardLength-glaciate.ShardTelomeresLength]
			body[glaciate.ChecksumLength] ^= 1
			checksum := glaciate.NewCastagnoliHash()
			stored := len(body) - glaciate.ChecksumLength
			_, _ = checksum.Write(body[:stored])
			binary.BigEndian.PutUint32(body[stored:], checksum.Sum32())
			return raw
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "backup.gla")
			original := restoreTestData(tt.length)
			writeChecksumFixture(t, path, original)
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, tt.change(raw), 0o600); err != nil {
				t.Fatal(err)
			}
			for _, verbose := range []bool{false, true} {
				var stdout bytes.Buffer
				var want strings.Builder
				args := []string{path}
				if verbose {
					args = []string{"--verbose", path}
					for serial := range tt.okBatches {
						fmt.Fprintf(&want, "batch %d: ok\n", serial)
					}
					if tt.batchFails {
						fmt.Fprintf(&want, "batch %d: failed\n", tt.okBatches)
					}
				}
				if err := runValidateCommand(t.Context(), &stdout, args...); err == nil || !strings.Contains(err.Error(), tt.want) || !strings.Contains(err.Error(), path) {
					t.Errorf("validate (verbose=%t) = %v, want an error for %q containing %q", verbose, err, path, tt.want)
				}
				if got := stdout.String(); got != want.String() {
					t.Errorf("validate (verbose=%t) stdout = %q, want %q", verbose, got, want.String())
				}
			}
		})
	}
}

type validateTestWriter func([]byte) (int, error)

func (w validateTestWriter) Write(p []byte) (int, error) { return w(p) }

func TestCmdValidateVerboseOutputErrors(t *testing.T) {
	t.Parallel()

	failure := errors.New("output failed")
	tests := []struct {
		name    string
		prefix  string
		corrupt bool
	}{
		{name: "batch status", prefix: "batch "},
		{name: "final checksums", prefix: "final BLAKE3:"},
		{name: "retain original validation error", prefix: "batch ", corrupt: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "backup.gla")
			writeChecksumFixture(t, path, []byte("source"))
			if tt.corrupt {
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				raw[glaciate.ShardTelomeresLength+glaciate.BatchPrefixLength] ^= 1
				if err := os.WriteFile(path, raw, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			w := validateTestWriter(func(p []byte) (int, error) {
				if bytes.HasPrefix(p, []byte(tt.prefix)) {
					return 0, failure
				}
				return len(p), nil
			})
			err := runValidateCommand(t.Context(), w, "--verbose", path)
			if !errors.Is(err, failure) {
				t.Errorf("validate --verbose = %v, want %v", err, failure)
			}
			var checksumErr *glaciate.ShardChecksumError
			if tt.corrupt && !errors.As(err, &checksumErr) {
				t.Errorf("validate --verbose = %v, want a shard checksum error as well", err)
			}
		})
	}
}

func TestCmdValidateMissingSplitPart(t *testing.T) {
	t.Parallel()

	// Each file contains one shard. The logical batch could pass without its
	// final parity shard, but the filename declares the missing split part.
	encoded := filepath.Join(t.TempDir(), "backup.gla")
	paths := validateTestInflate(t, encoded, []byte("original"), glaciate.BatchQuorum+1, "1%")
	if err := os.Remove(paths[len(paths)-1]); err != nil {
		t.Fatal(err)
	}
	err := runValidateCommand(t.Context(), io.Discard, paths[0])
	if err == nil || !strings.Contains(err.Error(), "incomplete split set") {
		t.Fatalf("validate = %v, want an incomplete split set error", err)
	}
}

func TestCmdValidateHelpAndCancellation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		cancel bool
	}{
		{name: "no args shows help"},
		{name: "canceled before opening files", cancel: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var stdout bytes.Buffer
			if tt.cancel {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				path := filepath.Join(t.TempDir(), "missing.gla")
				if err := runValidateCommand(ctx, &stdout, path); !errors.Is(err, context.Canceled) {
					t.Fatalf("validate = %v, want context.Canceled", err)
				}
				return
			}
			if err := runValidateCommand(t.Context(), &stdout); err != nil || !strings.Contains(stdout.String(), "glaciate validate") || !strings.Contains(stdout.String(), "--verbose") {
				t.Fatalf("validate = %v, stdout = %q; want subcommand help with --verbose", err, stdout.String())
			}
		})
	}
}
