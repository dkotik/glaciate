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

const restoreTestCapacity = glaciate.BatchQuorum*glaciate.ShardDataLength - glaciate.BatchPrefixLength

func runRestoreCommand(ctx context.Context, output io.Writer, args ...string) error {
	outputFlag := *flagOutput
	app := &cli.Command{
		Name: "glaciate", Writer: output, ErrWriter: io.Discard, Flags: []cli.Flag{&outputFlag},
		Commands: []*cli.Command{{Name: "restore", ArgsUsage: "[...FILES]", Action: cmdRestore}},
	}
	return app.Run(ctx, append([]string{"glaciate", "restore"}, args...))
}

func restoreTestData(length int) []byte {
	data := make([]byte, length)
	for i := range data {
		data[i] = byte(i ^ (i >> 8) ^ (i >> 16))
	}
	return data
}

func checkRestoredFile(t *testing.T, path string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("restored %d bytes that do not match the %d original bytes", len(got), len(want))
	}
}

func TestCmdRestore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		length int
		mutate func([]byte) []byte
	}{
		{name: "empty original"},
		{name: "full final batch", length: restoreTestCapacity},
		{name: "multiple interleaved batches", length: 2*restoreTestCapacity + 21},
		{name: "repair corrupt shard zero including its tag", length: 6000, mutate: func(raw []byte) []byte {
			raw[glaciate.ShardTelomeresLength+glaciate.BatchPrefixLength] ^= 1
			raw[glaciate.ShardTelomeresLength+glaciate.ShardDataLength+glaciate.ShardSerialInBatchEncodedLength] ^= 1
			return raw
		}},
		{name: "ignore truncated parity record", length: 1234, mutate: func(raw []byte) []byte { return raw[:len(raw)-1] }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			output := filepath.Join(dir, "archive.txt")
			input := output + ".gla"
			original := restoreTestData(tt.length)
			writeChecksumFixture(t, input, original)
			if tt.mutate != nil {
				raw, err := os.ReadFile(input)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(input, tt.mutate(raw), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			var stdout bytes.Buffer
			if err := runRestoreCommand(t.Context(), &stdout, input); err != nil {
				t.Fatal(err)
			}
			checkRestoredFile(t, output, original)
			if stdout.Len() != 0 {
				t.Errorf("unexpected stdout: %q", stdout.String())
			}
		})
	}
}

func TestCmdRestoreMultipleSources(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name      string
		split     int
		discover  bool
		omitFirst bool
	}{
		{name: "split parts out of order", split: 3},
		{name: "discover all siblings from one part", split: 3, discover: true},
		{name: "discover siblings and recover shard zero when its split part is missing", split: 9, discover: true, omitFirst: true},
		{name: "unframed shards from extract with explicit output"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			output := filepath.Join(dir, "backup.tar")
			encoded := output + ".gla"
			original := restoreTestData(2*restoreTestCapacity + 123)
			var args []string
			if tt.split == 0 {
				writeChecksumFixture(t, encoded, original)
				shardsDir := encoded + ".shards"
				if err := extractSource(t.Context(), encoded, shardsDir); err != nil {
					t.Fatal(err)
				}
				paths, err := filepath.Glob(filepath.Join(shardsDir, "*.glashard"))
				if err != nil || len(paths) != 3*(glaciate.BatchQuorum+1) {
					t.Fatalf("found %d extracted shards, error %v", len(paths), err)
				}
				slices.Reverse(paths)
				args = append([]string{"--output", output}, paths...)
			} else {
				input := filepath.Join(dir, "original")
				if err := os.WriteFile(input, original, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := runSplitInflateCommand(t, input, "--split", strconv.Itoa(tt.split), "--output", encoded); err != nil {
					t.Fatal(err)
				}
				if tt.omitFirst {
					if err := os.Remove(splitOutputPath(encoded, 1, tt.split)); err != nil {
						t.Fatal(err)
					}
				}
				for part := tt.split; part > 0; part-- {
					if part == 1 && tt.omitFirst {
						continue
					}
					args = append(args, splitOutputPath(encoded, part, tt.split))
					if tt.discover {
						break
					}
				}
			}
			if err := runRestoreCommand(t.Context(), io.Discard, args...); err != nil {
				t.Fatal(err)
			}
			checkRestoredFile(t, output, original)
		})
	}
}

func TestCmdRestoreIncomplete(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		keep func(glaciate.Shard) bool
		want string
	}{
		{name: "no shards", keep: func(glaciate.Shard) bool { return false }, want: "no checksum-valid shards"},
		{name: "missing first batch", keep: func(s glaciate.Shard) bool { return s.BatchSerial != 0 }, want: "missing batch 0"},
		{name: "missing middle batch", keep: func(s glaciate.Shard) bool { return s.BatchSerial != 1 }, want: "missing batch 1"},
		{name: "missing final batch", keep: func(s glaciate.Shard) bool { return s.BatchSerial != 2 }, want: "no final batch after validating 2 batches"},
		{name: "too few usable shards in later batch", keep: func(s glaciate.Shard) bool {
			return s.BatchSerial != 1 || s.ShardSerial < glaciate.BatchQuorum-1
		}, want: "batch 1 has fewer than"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			output := filepath.Join(dir, "original")
			input := output + ".gla"
			writeChecksumFixture(t, input, restoreTestData(2*restoreTestCapacity+53))
			raw, err := os.ReadFile(input)
			if err != nil {
				t.Fatal(err)
			}
			var kept []byte
			offset := 0
			for shard, err := range glaciate.EachShard(t.Context(), bytes.NewReader(raw)) {
				if err != nil {
					t.Fatal(err)
				}
				end := offset + glaciate.ShardLength
				if tt.keep(shard) {
					kept = append(kept, raw[offset:end]...)
				}
				offset = end
			}
			if err := os.WriteFile(input, kept, 0o600); err != nil {
				t.Fatal(err)
			}
			err = runRestoreCommand(t.Context(), io.Discard, input)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("restore = %v, want an error containing %q", err, tt.want)
			}
			if _, err := os.Stat(output); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("partial output was not removed: %v", err)
			}
		})
	}
}

func TestCmdRestoreRejectsBadDigests(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		batch  uint64
		offset int
		want   string
	}{
		{name: "intermediate CRC32C", batch: 1, want: "restore batch 1: cumulative CRC32C mismatch"},
		{name: "final BLAKE3", batch: 2, offset: glaciate.ChecksumLength, want: "final batch 2: cumulative BLAKE3 mismatch"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			output := filepath.Join(t.TempDir(), "original")
			input := output + ".gla"
			writeChecksumFixture(t, input, restoreTestData(2*restoreTestCapacity+23))
			raw, err := os.ReadFile(input)
			if err != nil {
				t.Fatal(err)
			}
			pos := 0
			found := false
			for shard, err := range glaciate.EachShard(t.Context(), bytes.NewReader(raw)) {
				if err != nil {
					t.Fatal(err)
				}
				if shard.BatchSerial == tt.batch && shard.ShardSerial == 0 {
					body := raw[pos+glaciate.ShardTelomeresLength : pos+glaciate.ShardLength-glaciate.ShardTelomeresLength]
					body[tt.offset] ^= 1
					stored := len(body) - glaciate.ChecksumLength
					checksum := glaciate.NewCastagnoliHash()
					_, _ = checksum.Write(body[:stored])
					binary.BigEndian.PutUint32(body[stored:], checksum.Sum32())
					found = true
					break
				}
				pos += glaciate.ShardLength
			}
			if !found {
				t.Fatalf("fixture has no shard zero for batch %d", tt.batch)
			}
			if err := os.WriteFile(input, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			err = runRestoreCommand(t.Context(), io.Discard, input)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("restore = %v, want an error containing %q", err, tt.want)
			}
			if _, err := os.Stat(output); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("partial output was not removed: %v", err)
			}
		})
	}
}

func TestCmdRestoreRefusesUnsafeOutput(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		existing bool
		mixed    bool
		discover bool
		cancel   bool
	}{
		{name: "existing original is not overwritten", existing: true},
		{name: "shards from different originals are rejected", mixed: true},
		{name: "a matching sibling from a different original is rejected", mixed: true, discover: true},
		{name: "canceled", cancel: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			output := filepath.Join(dir, "original")
			input := output + ".gla"
			if tt.discover {
				input = splitOutputPath(input, 1, 2)
			}
			writeChecksumFixture(t, input, []byte("first source"))
			paths := []string{input}
			if tt.mixed {
				second := filepath.Join(dir, "other.gla")
				if tt.discover {
					second = splitOutputPath(output+".gla", 2, 2)
				} else {
					paths = append(paths, second)
				}
				writeChecksumFixture(t, second, []byte("different source"))
			}
			original := []byte("existing bytes")
			if tt.existing {
				if err := os.WriteFile(output, original, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tt.cancel {
				cancel()
			}
			err := runRestoreCommand(ctx, io.Discard, paths...)
			switch {
			case tt.existing:
				if !errors.Is(err, os.ErrExist) {
					t.Fatalf("restore = %v, want a file-exists error", err)
				}
				checkRestoredFile(t, output, original)
				return
			case tt.mixed:
				if err == nil || !strings.Contains(err.Error(), "supply shards from one original") {
					t.Fatalf("restore = %v, want different-original error", err)
				}
			case tt.cancel:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("restore = %v, want context.Canceled", err)
				}
			}
			if _, err := os.Stat(output); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unexpected output: %v", err)
			}
		})
	}
}

func TestCmdRestoreHelp(t *testing.T) {
	t.Parallel()

	var stdout bytes.Buffer
	if err := runRestoreCommand(t.Context(), &stdout); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout.String(), "glaciate restore") {
		t.Fatalf("expected restore help, got %q", stdout.String())
	}
}
