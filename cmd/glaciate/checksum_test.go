package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dkotik/glaciate"
	"github.com/urfave/cli/v3"
)

func runChecksumCommand(ctx context.Context, output io.Writer, paths ...string) error {
	command := &cli.Command{
		Name: "glaciate", Writer: output, ErrWriter: io.Discard,
		Commands: []*cli.Command{{
			Name: "checksum", Usage: "validate encoded files", ArgsUsage: "[...FILES]",
			Action: cmdChecksum,
		}},
	}
	return command.Run(ctx, append([]string{"glaciate", "checksum"}, paths...))
}

func writeChecksumFixture(t *testing.T, path string, original []byte) {
	t.Helper()
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	err = inflate(t.Context(), glaciate.NewWriter(file), bytes.NewReader(original), 1)
	if err := errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
}

func TestCmdChecksum(t *testing.T) {
	t.Parallel()

	const capacity = glaciate.ShardDataLength*glaciate.BatchQuorum - glaciate.BatchPrefixLength
	tests := []struct {
		name         string
		lengths      []int
		alterMarkers bool
	}{
		{name: "empty original", lengths: []int{0}},
		{name: "small original", lengths: []int{100}},
		{name: "boundary markers excluded from validation", lengths: []int{100}, alterMarkers: true},
		{name: "multiple interweaving groups", lengths: []int{9*capacity + 17}},
		{name: "multiple files", lengths: []int{100, 0, capacity + 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			directory := t.TempDir()
			var paths []string
			var want strings.Builder
			for index, length := range tt.lengths {
				path := filepath.Join(directory, fmt.Sprintf("file %d.gla", index))
				original := make([]byte, length)
				for i := range original {
					original[i] = byte(i + index)
				}
				writeChecksumFixture(t, path, original)
				if tt.alterMarkers {
					data, err := os.ReadFile(path)
					if err != nil {
						t.Fatal(err)
					}
					for start := 0; start < len(data); start += glaciate.ShardLength {
						for i := range glaciate.ShardTelomeresLength {
							data[start+i] ^= 0xff
							data[start+glaciate.ShardLength-glaciate.ShardTelomeresLength+i] ^= 0xff
						}
					}
					if err := os.WriteFile(path, data, 0o600); err != nil {
						t.Fatal(err)
					}
				}
				paths = append(paths, path)
				fmt.Fprintf(&want, "%08x  %s\n", crc32.Checksum(original, crc32.MakeTable(crc32.Castagnoli)), path)
			}
			var output bytes.Buffer
			if err := runChecksumCommand(t.Context(), &output, paths...); err != nil {
				t.Fatal(err)
			}
			if got := output.String(); got != want.String() {
				t.Errorf("output = %q, want %q", got, want.String())
			}
		})
	}
}

func TestCmdChecksumRaw(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		size int
	}{
		{name: "empty input"},
		{name: "shorter than one shard", size: 13},
		{name: "full records below the probe limit", size: 3 * glaciate.ShardLength},
		{name: "partial record below the probe limit", size: 3*glaciate.ShardLength + 17},
		{name: "exactly the probe limit", size: 8 * glaciate.ShardLength},
		{name: "bytes beyond the probe limit", size: 10*glaciate.ShardLength + 17},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			data := make([]byte, tt.size)
			for i := range data {
				data[i] = byte(i ^ i>>8)
			}
			path := filepath.Join(t.TempDir(), "raw.gla")
			if err := os.WriteFile(path, data, 0o600); err != nil {
				t.Fatal(err)
			}
			var output bytes.Buffer
			if err := runChecksumCommand(t.Context(), &output, path); err != nil {
				t.Fatal(err)
			}
			sum := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
			if want := fmt.Sprintf("%08x  %s\n", sum, path); output.String() != want {
				t.Errorf("output = %q, want %q", output.String(), want)
			}
		})
	}
}

func TestCmdChecksumSplit(t *testing.T) {
	t.Parallel()

	const capacity = glaciate.ShardDataLength*glaciate.BatchQuorum - glaciate.BatchPrefixLength
	tests := []struct {
		name   string
		length int
		split  int
	}{
		{name: "empty original", split: 2},
		{name: "small original", length: 100, split: 3},
		{name: "multiple interweaving groups", length: 9*capacity + 17, split: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			directory := t.TempDir()
			original := make([]byte, tt.length)
			for i := range original {
				original[i] = byte(i)
			}
			paths := make([]string, tt.split)
			outputs := make([]io.ReadWriteSeeker, tt.split)
			var want strings.Builder
			checksum := crc32.Checksum(original, crc32.MakeTable(crc32.Castagnoli))
			for i := range outputs {
				paths[i] = filepath.Join(directory, fmt.Sprintf("split.%dof%d.gla", i+1, tt.split))
				file, err := os.Create(paths[i])
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = file.Close() })
				outputs[i] = file
				fmt.Fprintf(&want, "%08x  %s\n", checksum, paths[i])
			}
			if err := inflate(t.Context(), glaciate.NewMultiWriter(outputs...), bytes.NewReader(original), 1); err != nil {
				t.Fatal(err)
			}
			var output bytes.Buffer
			if err := runChecksumCommand(t.Context(), &output, paths...); err != nil {
				t.Fatal(err)
			}
			if got := output.String(); got != want.String() {
				t.Errorf("output = %q, want %q", got, want.String())
			}
		})
	}
}

func TestCmdChecksumErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		mutate     func([]byte) []byte
		missing    bool
		cancel     bool
		validFirst bool
		wantErr    error
		wantLength int
	}{

		{name: "truncated last shard", mutate: func(data []byte) []byte { return data[:len(data)-1] }, wantLength: glaciate.ShardLength - 1},
		{name: "missing file", missing: true, wantErr: os.ErrNotExist, wantLength: -1},
		{name: "canceled", cancel: true, wantErr: context.Canceled, wantLength: -1},
		{name: "valid file before truncated file", validFirst: true, mutate: func(data []byte) []byte { return data[:len(data)-1] }, wantLength: glaciate.ShardLength - 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			directory := t.TempDir()
			path := filepath.Join(directory, "invalid.gla")
			if !tt.missing {
				writeChecksumFixture(t, path, []byte("original source"))
				if tt.mutate != nil {
					data, err := os.ReadFile(path)
					if err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, tt.mutate(data), 0o600); err != nil {
						t.Fatal(err)
					}
				}
			}
			paths := []string{path, filepath.Join(directory, "must not reach.gla")}
			wantOutput := ""
			if tt.validFirst {
				valid := filepath.Join(directory, "valid.gla")
				writeChecksumFixture(t, valid, nil)
				paths = append([]string{valid}, paths...)
				wantOutput = fmt.Sprintf("00000000  %s\n", valid)
			}
			ctx := t.Context()
			if tt.cancel {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			var output bytes.Buffer
			err := runChecksumCommand(ctx, &output, paths...)
			if err == nil {
				t.Fatal("Run() succeeded, want input error")
			}
			if !strings.Contains(err.Error(), path) {
				t.Errorf("error %q does not include path %q", err, path)
			}
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Errorf("Run() = %v, want %v", err, tt.wantErr)
			}
			if tt.wantLength >= 0 {
				var lengthErr *glaciate.ShardLengthError
				if !errors.As(err, &lengthErr) {
					t.Fatalf("Run() = %v, want ShardLengthError", err)
				}
				if lengthErr.Actual != tt.wantLength || lengthErr.Expected != glaciate.ShardLength {
					t.Errorf("length error = %+v, want Actual %d, Expected %d", lengthErr, tt.wantLength, glaciate.ShardLength)
				}
			}
			if got := output.String(); got != wantOutput {
				t.Errorf("output = %q, want %q", got, wantOutput)
			}
		})
	}
}

type checksumLogHandler struct {
	slog.Handler
	capture func(context.Context, slog.Record)
}

func (h checksumLogHandler) Handle(ctx context.Context, record slog.Record) error {
	h.capture(ctx, record)
	return nil
}

func TestCmdChecksumInvalidShards(t *testing.T) {
	// Run serially because slog's default logger is process-wide.
	const shardCount = glaciate.BatchQuorum + 1
	all := make([]int, shardCount)
	for i := range all {
		all[i] = i
	}
	for _, tt := range []struct {
		name        string
		invalid     []int
		appendShard bool
		wantRaw     bool
	}{
		{name: "invalid first shard", invalid: []int{0}},
		{name: "invalid middle and final shards", invalid: []int{2, shardCount - 1}},
		{name: "first valid shard at the probe limit", invalid: []int{0, 1, 2, 3, 4, 5, 6, 8}, appendShard: true},
		{name: "no valid shards in the probe", invalid: all, wantRaw: true},
		{name: "a valid ninth shard does not extend the probe", invalid: all, appendShard: true, wantRaw: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "damaged.gla")
			original := []byte("original source")
			writeChecksumFixture(t, path, original)
			later := filepath.Join(dir, "valid.gla")
			writeChecksumFixture(t, later, nil)
			encoded, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if tt.appendShard {
				encoded = append(encoded, encoded[:glaciate.ShardLength]...)
			}
			const fileCRCOffset = glaciate.ShardLength - glaciate.ShardTelomeresLength - 2*glaciate.ChecksumLength
			for _, i := range tt.invalid {
				encoded[i*glaciate.ShardLength+fileCRCOffset] ^= 1
			}
			if err := os.WriteFile(path, encoded, 0o600); err != nil {
				t.Fatal(err)
			}

			type requestKey struct{}
			ctx := context.WithValue(t.Context(), requestKey{}, path)
			var records []slog.Record
			previous, logWriter, logFlags := slog.Default(), log.Writer(), log.Flags()
			slog.SetDefault(slog.New(checksumLogHandler{
				Handler: slog.NewTextHandler(io.Discard, nil),
				capture: func(ctx context.Context, record slog.Record) {
					if ctx.Value(requestKey{}) != path {
						t.Error("log record did not receive the command context")
					}
					records = append(records, record.Clone())
				},
			}))
			t.Cleanup(func() {
				slog.SetDefault(previous)
				log.SetOutput(logWriter)
				log.SetFlags(logFlags)
			})

			var output bytes.Buffer
			if err := runChecksumCommand(ctx, &output, path, later); err != nil {
				t.Fatal(err)
			}
			data, wantLogged := original, tt.invalid
			if tt.wantRaw {
				data, wantLogged = encoded, nil
			}
			checksum := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
			if want := fmt.Sprintf("%08x  %s\n00000000  %s\n", checksum, path, later); output.String() != want {
				t.Errorf("output = %q, want %q", output.String(), want)
			}
			if len(records) != len(wantLogged) {
				t.Fatalf("logged %d records, want %d", len(records), len(wantLogged))
			}
			for i, record := range records {
				attrs := make(map[string]any)
				record.Attrs(func(a slog.Attr) bool {
					attrs[a.Key] = a.Value.Any()
					return true
				})
				index := wantLogged[i]
				serial := uint8(index % shardCount)
				validationErr, ok := attrs["error"].(*glaciate.ShardChecksumError)
				if record.Level != slog.LevelError || attrs["path"] != path || attrs["byte_offset"] != int64(index)*glaciate.ShardLength ||
					attrs["batch_serial"] != uint64(0) || attrs["shard_serial"] != uint64(serial) || !ok || validationErr.ShardSerial != serial {
					t.Errorf("log for shard %d: level = %s, attributes = %v", index, record.Level, attrs)
				}
			}
		})
	}
}

type checksumTestReader func([]byte) (int, error)

func (r checksumTestReader) Read(p []byte) (int, error) { return r(p) }

func TestChecksumSourceReadErrors(t *testing.T) {
	t.Parallel()

	failure := errors.New("read failed")
	for _, tt := range []struct {
		name   string
		size   int
		cancel bool
	}{
		{name: "read error during probe", size: 13},
		{name: "read error in raw remainder", size: 8*glaciate.ShardLength + 13},
		{name: "cancellation before reading raw remainder", size: 8 * glaciate.ShardLength, cancel: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			data := bytes.NewReader(make([]byte, tt.size))
			reader := checksumTestReader(func(p []byte) (int, error) {
				if ctx.Err() != nil {
					t.Error("read continued after cancellation")
				}
				n, err := data.Read(p)
				if tt.cancel && data.Len() == 0 {
					cancel()
				}
				if err == io.EOF {
					return n, failure
				}
				return n, err
			})
			want := failure
			if tt.cancel {
				want = context.Canceled
			}
			if _, err := checksumSource(ctx, "input", reader); !errors.Is(err, want) {
				t.Fatalf("checksumSource() error = %v, want %v", err, want)
			}
		})
	}
}

type checksumErrorWriter struct{ err error }

func (w checksumErrorWriter) Write([]byte) (int, error) { return 0, w.err }

func TestCmdChecksumOutput(t *testing.T) {
	t.Parallel()

	failure := errors.New("output failed")
	tests := []struct {
		name string
		help bool
	}{
		{name: "no arguments shows help", help: true},
		{name: "output error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if tt.help {
				var output bytes.Buffer
				if err := runChecksumCommand(t.Context(), &output); err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(output.String(), "glaciate checksum") || !strings.Contains(output.String(), "[...FILES]") {
					t.Errorf("output does not contain checksum help: %q", output.String())
				}
				return
			}
			path := filepath.Join(t.TempDir(), "valid.gla")
			writeChecksumFixture(t, path, []byte("original"))
			err := runChecksumCommand(t.Context(), checksumErrorWriter{err: failure}, path, path+".missing")
			if !errors.Is(err, failure) {
				t.Fatalf("Run() = %v, want %v", err, failure)
			}
			if !strings.Contains(err.Error(), path) {
				t.Errorf("error %q does not include path %q", err, path)
			}
		})
	}
}
