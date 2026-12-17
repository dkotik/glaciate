package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/dkotik/glaciate"
	"github.com/urfave/cli/v3"
)

func runValidateCommand(ctx context.Context, output io.Writer, paths ...string) error {
	app := &cli.Command{
		Name: "glaciate", Writer: output, ErrWriter: io.Discard,
		Commands: []*cli.Command{{Name: "validate", ArgsUsage: "[...FILES]", Action: cmdValidate}},
	}
	return app.Run(ctx, append([]string{"glaciate", "validate"}, paths...))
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

func TestCmdValidateRejectsDamagedStream(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		length   int
		noParity bool
		change   func([]byte) []byte
		want     string
	}{
		{name: "corrupt data shard", length: 23, want: "batch 0 shard 0 checksum", change: func(raw []byte) []byte {
			raw[glaciate.ShardTelomeresLength+glaciate.BatchPrefixLength] ^= 1
			return raw
		}},
		{name: "corrupt parity shard", length: 23, want: "batch 0 shard 7 checksum", change: func(raw []byte) []byte {
			raw[glaciate.BatchQuorum*glaciate.ShardLength+glaciate.ShardTelomeresLength] ^= 1
			return raw
		}},
		{name: "truncated parity record", length: 23, want: "shard length", change: func(raw []byte) []byte {
			return raw[:len(raw)-1]
		}},
		{name: "missing final batch", length: 8*restoreTestCapacity + 23, want: "no final batch after validating 8 batches", change: func(raw []byte) []byte {
			// The final batch occupies a separate interweaving group.
			return raw[:len(raw)-(glaciate.BatchQuorum+1)*glaciate.ShardLength]
		}},
		{name: "final BLAKE3 mismatch with valid shard CRC", length: 23, noParity: true, want: "final batch 0: cumulative BLAKE3 mismatch", change: func(raw []byte) []byte {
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
			if tt.noParity {
				validateTestInflate(t, path, original, 1, "0%")
			} else {
				writeChecksumFixture(t, path, original)
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, tt.change(raw), 0o600); err != nil {
				t.Fatal(err)
			}
			err = runValidateCommand(t.Context(), io.Discard, path)
			if err == nil || !strings.Contains(err.Error(), tt.want) || !strings.Contains(err.Error(), path) {
				t.Fatalf("validate = %v, want an error for %q containing %q", err, path, tt.want)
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
			if err := runValidateCommand(t.Context(), &stdout); err != nil || !strings.Contains(stdout.String(), "glaciate validate") {
				t.Fatalf("validate = %v, stdout = %q; want subcommand help", err, stdout.String())
			}
		})
	}
}
