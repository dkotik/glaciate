//go:build unix

package main

import (
	"context"
	"errors"

	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

type inflateTestFailingOutput struct {
	ctx       context.Context
	inputWait <-chan struct{}
	failure   error
}

func (w inflateTestFailingOutput) WriteBatches([][]byte) error {
	select {
	case <-w.inputWait:
		return w.failure
	case <-w.ctx.Done():
		return w.ctx.Err()
	}
}

func (w inflateTestFailingOutput) Close(context.Context) error {
	return errors.New("unexpected finalization after output failure")
}

func TestInflateOutputErrorInterruptsPipe(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	input, upstream, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	defer upstream.Close()

	// Supply one interleaving group plus lookahead, but keep stdin open so
	// the producer will block trying to read the next batch.
	const groupSize = 8
	sent := make(chan error, 1)
	go func() {
		_, err := upstream.Write(restoreTestData(groupSize*inflateBatchCapacity + 1))
		sent <- err
	}()
	done := make(chan error, 1)
	waiting := make(chan struct{})
	failure := errors.New("cannot write output")
	w := inflateTestFailingOutput{ctx: ctx, inputWait: waiting, failure: failure}
	factory := func(r io.Reader) inflateIterator {
		fixed := fixedInflateIterator(r)
		read := fixed.next
		batches := 0
		fixed.next = func(ctx context.Context, p []byte) (inflateCandidate, error) {
			if batches == groupSize {
				poller, ok := r.(*inflateReplay).input.(*inflatePollReader)
				if !ok {
					return inflateCandidate{}, errors.New("stdin was not wrapped with an interruptible reader")
				}
				poller.conn = &inflateInputControlNotifier{RawConn: poller.conn, entered: waiting}
			}
			batches++
			return read(ctx, p)
		}
		return fixed
	}
	go func() {
		done <- inflateWithIterator(ctx, w, newInflateReplay(input), 1, factory)
	}()
	select {
	case err := <-done:
		if !errors.Is(err, failure) || ctx.Err() != nil {
			t.Errorf("inflate() = %v with command context %v; want output failure without canceling the command context", err, ctx.Err())
		}
	case <-ctx.Done():
		// Close the writer to release a read if the cancellation path regressed.
		_ = upstream.Close()
		select {
		case <-done:
		case <-time.After(time.Second):
		}
		t.Fatalf("output error left the pipe read blocked: %v", ctx.Err())
	}
	select {
	case err := <-sent:
		if err != nil {
			t.Errorf("write input: %v", err)
		}
	case <-ctx.Done():
		t.Fatalf("input write did not finish: %v", ctx.Err())
	}
}

func TestCmdInflateStdinNativePipe(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		writeEnd bool
	}{
		{name: "split encoding across replay windows"},
		{name: "write-only pipe reports an I/O error", writeEnd: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			output := filepath.Join(dir, "archive.gla")
			source, writer, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			var written chan struct{}
			t.Cleanup(func() {
				_ = source.Close()
				_ = writer.Close()
				if written != nil {
					<-written
				}
			})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			if tt.writeEnd {
				if inflateInputFlags(t, writer)&unix.O_ACCMODE != unix.O_WRONLY {
					t.Skip("pipe does not have a write-only end on this platform")
				}
				// Disconnect the peer so polling the write-only end does not wait for data.
				if err := source.Close(); err != nil {
					t.Fatal(err)
				}
				err := runInflateStdinCommand(t, ctx, writer, "--output", output)
				if !errors.Is(err, unix.EIO) && !errors.Is(err, unix.EBADF) {
					t.Errorf("inflate from write-only pipe = %v, want EIO or EBADF", err)
				}
				if _, err := writer.Stat(); err != nil {
					t.Errorf("borrowed pipe after inflate error: %v", err)
				}
				return
			}

			original := restoreTestData(3*inflateReplayCapacity + 1)
			written = make(chan struct{})
			var writeErr error
			go func() {
				defer close(written)
				_, err := writer.Write(original)
				writeErr = errors.Join(err, writer.Close())
			}()
			if err := runInflateStdinCommand(t, ctx, source, "--output", output, "--split", "3"); err != nil {
				t.Fatal(err)
			}
			select {
			case <-written:
				if writeErr != nil {
					t.Fatalf("write stdin: %v", writeErr)
				}
			case <-ctx.Done():
				t.Fatalf("stdin writer did not finish: %v", ctx.Err())
			}
			if _, err := source.Stat(); err != nil {
				t.Errorf("borrowed pipe after successful inflate: %v", err)
			}
			checkInflateStdinRoundTrip(t, filepath.Join(dir, "archive.2of3.gla"), original)
		})
	}
}
