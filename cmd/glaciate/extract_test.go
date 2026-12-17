package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/dkotik/glaciate"
	"github.com/urfave/cli/v3"
)

func TestCmdExtract(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name                string
		output              bool
		outputIsFile        bool
		existingDestination bool
	}{
		{name: "next to each source"},
		{name: "under a new output directory", output: true},
		{name: "output is a file", output: true, outputIsFile: true},
		{name: "existing destination is not overwritten", existingDestination: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			paths := []string{filepath.Join(dir, "first.gla"), filepath.Join(dir, "second.gla")}
			original := []byte("extract fixture")
			checksum := glaciate.NewCastagnoliHash()
			_, _ = checksum.Write(original)
			for _, path := range paths {
				writeChecksumFixture(t, path, original)
			}
			parent := dir
			args := []string{"glaciate", "extract"}
			if tt.output {
				parent = filepath.Join(dir, "out")
				args = append(args, "--output", parent)
			}
			if tt.outputIsFile {
				if err := os.WriteFile(parent, original, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if tt.existingDestination {
				if err := os.Mkdir(paths[0]+".shards", 0o700); err != nil {
					t.Fatal(err)
				}
			}
			outputFlag := *flagOutput
			app := &cli.Command{Name: "glaciate", Writer: io.Discard, ErrWriter: io.Discard, Flags: []cli.Flag{&outputFlag},
				Commands: []*cli.Command{{Name: "extract", Action: cmdExtract}}}
			err := app.Run(t.Context(), append(args, paths...))
			if tt.outputIsFile || tt.existingDestination {
				if err == nil {
					t.Fatal("extraction unexpectedly succeeded")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, path := range paths {
				name := fmt.Sprintf("%08x-0-0-ok.glashard", checksum.Sum32())
				info, err := os.Stat(filepath.Join(parent, filepath.Base(path)+".shards", name))
				if err != nil {
					t.Fatal(err)
				}
				if info.Size() != int64(glaciate.ShardBodyLength) {
					t.Errorf("shard size = %d, want %d", info.Size(), glaciate.ShardBodyLength)
				}
			}
		})
	}
}

func TestExtract(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		truncate bool
		cancel   bool
	}{
		{name: "damaged shard does not stop extraction"},
		{name: "truncated final shard", truncate: true},
		{name: "canceled", cancel: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			source := filepath.Join(t.TempDir(), "encoded.gla")
			writeChecksumFixture(t, source, nil)
			raw, err := os.ReadFile(source)
			if err != nil {
				t.Fatal(err)
			}
			raw = raw[:2*glaciate.ShardLength]
			raw[glaciate.ShardTelomeresLength] ^= 1
			if tt.truncate {
				raw = raw[:len(raw)-1]
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tt.cancel {
				cancel()
			}
			err = extract(ctx, bytes.NewReader(raw), dir)
			switch {
			case tt.cancel:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("extract() = %v, want cancellation", err)
				}
			case tt.truncate:
				var lengthErr *glaciate.ShardLengthError
				if !errors.As(err, &lengthErr) || lengthErr.Actual != glaciate.ShardLength-1 {
					t.Fatalf("extract() = %v, want length error", err)
				}
			default:
				if err != nil {
					t.Fatal(err)
				}
			}
			names := []string{"00000000-0-0-damaged.glashard", "00000000-0-1-ok.glashard"}
			if tt.truncate {
				names = names[:1]
			}
			if tt.cancel {
				names = nil
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != len(names) {
				t.Fatalf("created %d files, want %d", len(entries), len(names))
			}
			for i, name := range names {
				got, err := os.ReadFile(filepath.Join(dir, name))
				if err != nil {
					t.Fatal(err)
				}
				want := raw[i*glaciate.ShardLength+glaciate.ShardTelomeresLength : (i+1)*glaciate.ShardLength-glaciate.ShardTelomeresLength]
				if !bytes.Equal(got, want) {
					t.Errorf("%s does not match the original shard body", name)
				}
			}
		})
	}
}
