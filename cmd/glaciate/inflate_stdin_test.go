package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/iotest"

	"github.com/urfave/cli/v3"
)

func runInflateStdinCommand(t *testing.T, ctx context.Context, input io.Reader, args ...string) error {
	t.Helper()
	outputFlag, redundancyFlag, splitFlag := *flagOutput, *flagRedundancy, *flagSplit
	var stdout bytes.Buffer
	app := &cli.Command{
		Name: "glaciate", Reader: input, Writer: &stdout, ErrWriter: io.Discard,
		Flags: []cli.Flag{&outputFlag, &redundancyFlag, &splitFlag}, Action: cmdInflate,
	}
	argv := append([]string{"glaciate"}, args...)
	err := app.Run(ctx, append(argv, "--", "-"))
	if stdout.Len() != 0 {
		t.Errorf("inflate wrote %d bytes to stdout", stdout.Len())
	}
	return err
}

func checkInflateStdinRoundTrip(t *testing.T, encoded string, original []byte) {
	t.Helper()
	if err := runValidateCommand(t.Context(), io.Discard, encoded); err != nil {
		t.Fatalf("validate stdin encoding: %v", err)
	}
	restored := filepath.Join(filepath.Dir(encoded), "restored")
	if err := runRestoreCommand(t.Context(), io.Discard, "--output", restored, encoded); err != nil {
		t.Fatalf("restore stdin encoding: %v", err)
	}
	checkRestoredFile(t, restored, original)
}

type inflateStdinTestSeeker struct {
	io.ReadSeeker
	seekErr error
	reads   int
	seeks   int
}

func (s *inflateStdinTestSeeker) Read(p []byte) (int, error) {
	s.reads++
	return s.ReadSeeker.Read(p)
}

func (s *inflateStdinTestSeeker) Seek(offset int64, whence int) (int64, error) {
	s.seeks++
	if s.seekErr != nil {
		return 0, s.seekErr
	}
	return s.ReadSeeker.Seek(offset, whence)
}

func TestCmdInflateStdin(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		length  int
		split   bool
		regular bool
		seekErr error
	}{
		{name: "empty reader"},
		{name: "short reader", length: 51},
		{name: "plain reader ending at a batch boundary across replay windows", length: 3 * inflateReplayCapacity},
		{name: "split unsupported seeker one byte past a batch boundary", length: 3*inflateReplayCapacity + 1, split: true, seekErr: fmt.Errorf("stdin seek: %w", errors.ErrUnsupported)},
		{name: "ESPIPE seeker", length: 91, seekErr: fmt.Errorf("stdin seek: %w", syscall.ESPIPE)},
		{name: "regular stdin at a nonzero offset", length: inflateBatchCapacity + 19, regular: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			original := restoreTestData(tt.length)
			const prefix = "skip these bytes from stdin\n"
			var stdin io.Reader
			var seeker *inflateStdinTestSeeker
			var file *os.File
			switch {
			case tt.regular:
				path := filepath.Join(dir, "source")
				if err := os.WriteFile(path, append([]byte(prefix), original...), 0o600); err != nil {
					t.Fatal(err)
				}
				var err error
				file, err = os.Open(path)
				if err != nil {
					t.Fatal(err)
				}
				defer file.Close()
				if _, err := file.Seek(int64(len(prefix)), io.SeekStart); err != nil {
					t.Fatal(err)
				}
				stdin = file
			case tt.seekErr != nil:
				seeker = &inflateStdinTestSeeker{ReadSeeker: bytes.NewReader(original), seekErr: tt.seekErr}
				stdin = seeker
			default:
				stdin = iotest.HalfReader(bytes.NewReader(original))
			}

			encoded := filepath.Join(dir, "archive.gla")
			args := []string{"--output", encoded}
			if tt.split {
				args = append(args, "--split", "3")
				encoded = filepath.Join(dir, "archive.2of3.gla")
			}
			if err := runInflateStdinCommand(t, t.Context(), stdin, args...); err != nil {
				t.Fatal(err)
			}
			if seeker != nil && seeker.seeks == 0 {
				t.Error("inflate did not probe the seekable stdin before falling back")
			}
			if file != nil {
				if pos, err := file.Seek(0, io.SeekCurrent); err != nil || pos != int64(len(prefix)+len(original)) {
					t.Errorf("borrowed stdin position = (%d, %v), want (%d, nil)", pos, err, len(prefix)+len(original))
				}
			}
			checkInflateStdinRoundTrip(t, encoded, original)
		})
	}
}

func TestCmdInflateStdinPreflight(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		existing string
		seekErr  error
		wantErr  error
	}{
		{name: "missing output has no default"},
		{name: "empty output", args: []string{"--output="}},
		{name: "stdout output rejected", args: []string{"--output", "-"}},
		{
			name:     "later split part exists",
			args:     []string{"--output", "archive.gla", "--split", "3"},
			existing: "archive.2of3.gla",
			wantErr:  os.ErrExist,
		},
		{
			name:    "seek probe I/O error",
			args:    []string{"--output", "archive.gla"},
			seekErr: fmt.Errorf("stdin seek: %w", syscall.EIO),
			wantErr: syscall.EIO,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			// Contain unintended default outputs such as -.gla.
			t.Chdir(dir)
			const preserved = "existing split part"
			if tt.existing != "" {
				if err := os.WriteFile(tt.existing, []byte(preserved), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			stdin := &inflateStdinTestSeeker{ReadSeeker: strings.NewReader("unread stdin"), seekErr: tt.seekErr}
			err := runInflateStdinCommand(t, t.Context(), stdin, tt.args...)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Errorf("inflate = %v, want %v", err, tt.wantErr)
				}
			} else {
				const want = "stdin requires --output with a file path"
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("inflate = %v, want an error containing %q", err, want)
				}
				if stdin.seeks != 0 {
					t.Errorf("invalid output triggered %d stdin seeks", stdin.seeks)
				}
			}
			if stdin.reads != 0 {
				t.Errorf("inflate read stdin %d times before rejecting the command", stdin.reads)
			}

			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if tt.existing == "" {
				if len(entries) != 0 {
					t.Errorf("unexpected output files: %v", entries)
				}
				return
			}
			if len(entries) != 1 || entries[0].Name() != tt.existing {
				t.Errorf("directory entries = %v, want only %s", entries, tt.existing)
			}
			if data, err := os.ReadFile(tt.existing); err != nil || string(data) != preserved {
				t.Errorf("existing split part = (%q, %v), want (%q, nil)", data, err, preserved)
			}
		})
	}
}
