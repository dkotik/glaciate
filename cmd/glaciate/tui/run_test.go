package tui

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
)

func runTestPipe(t *testing.T) (*os.File, *os.File) {
	t.Helper()
	in, out, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = in.Close()
		_ = out.Close()
	})
	return in, out
}

func runTestFile(t *testing.T) *os.File {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "stream")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	return file
}

func TestRunWithIONonInteractive(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		streams func(*testing.T) (*os.File, *os.File)
	}{
		{
			name: "piped input",
			streams: func(t *testing.T) (*os.File, *os.File) {
				in, _ := runTestPipe(t)
				return in, runTestFile(t)
			},
		},
		{
			name: "piped output",
			streams: func(t *testing.T) (*os.File, *os.File) {
				_, out := runTestPipe(t)
				return runTestFile(t), out
			},
		},
		{name: "piped input and output", streams: runTestPipe},
		{
			name: "redirected input and output",
			streams: func(t *testing.T) (*os.File, *os.File) {
				return runTestFile(t), runTestFile(t)
			},
		},
		{
			name: "nil input",
			streams: func(t *testing.T) (*os.File, *os.File) {
				return nil, runTestFile(t)
			},
		},
		{
			name: "nil output",
			streams: func(t *testing.T) (*os.File, *os.File) {
				return runTestFile(t), nil
			},
		},
		{
			name: "nil streams",
			streams: func(*testing.T) (*os.File, *os.File) {
				return nil, nil
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			in, out := tt.streams(t)
			err := runWithIO(t.Context(), []string{"input.gla"}, in, out)
			if err == nil || !strings.Contains(err.Error(), "terminal") || !strings.Contains(err.Error(), "checksum") {
				t.Fatalf("runWithIO() = %v, want terminal error suggesting checksum", err)
			}
			for _, stream := range []*os.File{in, out} {
				if stream == nil {
					continue
				}
				info, err := stream.Stat()
				if err != nil {
					t.Fatalf("caller-owned stream is no longer usable: %v", err)
				}
				if info.Mode().IsRegular() && info.Size() != 0 {
					t.Errorf("noninteractive stream contains %d unexpected bytes", info.Size())
				}
			}
		})
	}
}

func TestRunCanceled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(context.Context, []string) error
	}{
		{name: "standard streams", run: Run},
		{
			name: "nil streams",
			run: func(ctx context.Context, paths []string) error {
				return runWithIO(ctx, paths, nil, nil)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if err := tt.run(ctx, []string{"input.gla"}); !errors.Is(err, context.Canceled) {
				t.Fatalf("Run() = %v, want context.Canceled", err)
			}
		})
	}
}
