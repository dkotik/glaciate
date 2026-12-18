//go:build !unix

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"
)

// interruptInflateInput gives a native stream a single, cancellable reader.
// Call the returned cleanup once, after all reads have finished.
func interruptInflateInput(ctx context.Context, input io.Reader) (io.Reader, func() error, error) {
	file, ok := input.(*os.File)
	if !ok {
		return input, nil, nil
	}
	info, err := file.Stat()
	if err != nil {
		return nil, nil, err
	}
	if info.Mode().IsRegular() {
		return input, nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	// Probe deadline support before any read can block. There is no API to
	// retrieve an existing read deadline; this wrapper owns it until cleanup.
	if err := file.SetReadDeadline(time.Time{}); err != nil {
		return nil, nil, fmt.Errorf("cannot make inflate input %q interruptible: %w", file.Name(), err)
	}
	done := make(chan struct{})
	var cancelErr error
	stop := context.AfterFunc(ctx, func() {
		cancelErr = file.SetReadDeadline(time.Now())
		close(done)
	})
	cleanup := func() error {
		if stop() {
			return nil
		}
		<-done
		return errors.Join(cancelErr, file.SetReadDeadline(time.Time{}))
	}
	return &inflateDeadlineReader{ctx: ctx, file: file}, cleanup, nil
}

type inflateDeadlineReader struct {
	ctx  context.Context
	file *os.File
}

func (r *inflateDeadlineReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.file.Read(p)
	if ctxErr := r.ctx.Err(); ctxErr != nil {
		return n, ctxErr
	}
	return n, err
}

func openInflateFile(path string) (*os.File, error) {
	return os.Open(path)
}
