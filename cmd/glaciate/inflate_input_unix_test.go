//go:build unix

package main

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestInterruptInflateInputPipe(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		data     string
		cancel   bool
		blocking bool
	}{
		{name: "cancel idle pipe", cancel: true},
		{name: "cancel idle blocking pipe", cancel: true, blocking: true},
		{name: "buffered data before EOF", data: "pipe data"},
		{name: "empty EOF"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source, writer, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer source.Close()
			defer writer.Close()
			if tt.blocking {
				// Simulate a blocking pipe inherited as stdin.
				_ = source.Fd()
			}
			flags := inflateInputFlags(t, source)
			if !tt.cancel {
				if _, err := writer.WriteString(tt.data); err != nil {
					t.Fatal(err)
				}
				if err := writer.Close(); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			reader, cleanup, err := interruptInflateInput(ctx, source)
			if err != nil {
				t.Fatal(err)
			}
			if cleanup == nil {
				t.Fatal("pipe did not get a cancellable reader")
			}

			var enteredControl <-chan struct{}
			var wantErr error
			if tt.cancel {
				pollReader, ok := reader.(*inflatePollReader)
				if !ok {
					if err := cleanup(); err != nil {
						t.Error(err)
					}
					t.Fatalf("want a poll reader, got %T", reader)
				}
				conn := &inflateInputControlNotifier{RawConn: pollReader.conn, entered: make(chan struct{})}
				pollReader.conn = conn
				enteredControl = conn.entered
				wantErr = context.Canceled
			}

			type outcome struct {
				data []byte
				err  error
			}
			done := make(chan outcome, 1)
			go func() {
				data, err := io.ReadAll(reader)
				done <- outcome{data, err}
			}()
			var got outcome
			timeout := time.After(5 * time.Second)
		waitRead:
			for {
				select {
				case <-enteredControl:
					// The read has passed its initial context check and reached Control.
					cancel()
					enteredControl = nil
				case got = <-done:
					if enteredControl != nil {
						t.Error("pipe read finished before cancellation")
					}
					break waitRead
				case <-timeout:
					// Wake either a poll or an ordinary pipe read before cleanup.
					cancel()
					_ = writer.Close()
					<-done
					if err := cleanup(); err != nil {
						t.Error(err)
					}
					t.Fatal("pipe read did not finish")
				}
			}
			if err := cleanup(); err != nil {
				t.Error(err)
			}
			if string(got.data) != tt.data || !errors.Is(got.err, wantErr) {
				t.Errorf("read = %q, %v; want %q, %v", got.data, got.err, tt.data, wantErr)
			}
			if got := inflateInputFlags(t, source); got != flags {
				t.Errorf("borrowed pipe flags changed: before %#x, after %#x", flags, got)
			}
			if tt.cancel {
				if _, err := writer.WriteString("still open"); err != nil {
					t.Fatal(err)
				}
				if err := writer.Close(); err != nil {
					t.Fatal(err)
				}
				if data, err := io.ReadAll(source); string(data) != "still open" || err != nil {
					t.Errorf("read from borrowed pipe after cleanup = %q, %v", data, err)
				}
			}
		})
	}
}

func TestInterruptInflateInputPassThrough(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input func(t *testing.T) io.Reader
	}{
		{name: "injected reader", input: func(t *testing.T) io.Reader {
			return strings.NewReader("test")
		}},
		{name: "regular file", input: func(t *testing.T) io.Reader {
			path := filepath.Join(t.TempDir(), "input")
			if err := os.WriteFile(path, []byte("test"), 0o600); err != nil {
				t.Fatal(err)
			}
			file, err := openInflateFile(path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = file.Close() })
			if flags := inflateInputFlags(t, file); flags&(unix.O_ACCMODE|unix.O_NONBLOCK) != unix.O_RDONLY|unix.O_NONBLOCK {
				t.Errorf("openInflateFile flags = %#x; want read-only and nonblocking", flags)
			}
			return file
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			input := tt.input(t)
			got, cleanup, err := interruptInflateInput(t.Context(), input)
			if cleanup != nil {
				defer cleanup()
			}
			if got != input || cleanup != nil || err != nil {
				t.Fatalf("pass-through = (%T, cleanup=%t, %v); want the original reader and no cleanup or error", got, cleanup != nil, err)
			}
		})
	}
}

type inflateInputControlNotifier struct {
	syscall.RawConn
	entered chan struct{}
	once    sync.Once
}

func (c *inflateInputControlNotifier) Control(f func(uintptr)) error {
	return c.RawConn.Control(func(fd uintptr) {
		c.once.Do(func() { close(c.entered) })
		f(fd)
	})
}

func inflateInputFlags(t *testing.T, file *os.File) int {
	t.Helper()
	conn, err := file.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var flags int
	var flagErr error
	if err := conn.Control(func(fd uintptr) {
		flags, flagErr = unix.FcntlInt(fd, unix.F_GETFL, 0)
	}); err != nil {
		t.Fatal(err)
	}
	if flagErr != nil {
		t.Fatal(flagErr)
	}
	return flags
}
