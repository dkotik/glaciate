//go:build unix

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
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

	// Calling Fd on the borrowed file could clear O_NONBLOCK.
	conn, err := file.SyscallConn()
	if err != nil {
		return nil, nil, fmt.Errorf("access inflate input descriptor: %w", err)
	}
	wakeRead, wakeWrite, err := os.Pipe()
	if err != nil {
		return nil, nil, fmt.Errorf("create inflate input wakeup pipe: %w", err)
	}

	done := make(chan struct{})
	var writeErr error
	stop := context.AfterFunc(ctx, func() {
		// Closing the writer makes poll wake on the reader, even with no data.
		writeErr = wakeWrite.Close()
		close(done)
	})
	cleanup := func() error {
		if stop() {
			writeErr = wakeWrite.Close()
		} else {
			<-done
		}
		return errors.Join(writeErr, wakeRead.Close())
	}
	return &inflatePollReader{ctx: ctx, conn: conn, wakeFD: int32(wakeRead.Fd())}, cleanup, nil
}

type inflatePollReader struct {
	ctx    context.Context
	conn   syscall.RawConn
	wakeFD int32
}

func (r *inflatePollReader) Read(p []byte) (n int, err error) {
	if err := r.ctx.Err(); err != nil || len(p) == 0 {
		return 0, err
	}
	if controlErr := r.conn.Control(func(fd uintptr) {
		n, err = r.pollRead(int(fd), p)
	}); controlErr != nil {
		return 0, fmt.Errorf("access inflate input descriptor: %w", controlErr)
	}
	return n, err
}

func (r *inflatePollReader) pollRead(fd int, p []byte) (int, error) {
	fds := [...]unix.PollFd{
		{Fd: int32(fd), Events: unix.POLLIN},
		{Fd: r.wakeFD, Events: unix.POLLIN},
	}
	for {
		_, err := unix.Poll(fds[:], -1)
		if ctxErr := r.ctx.Err(); ctxErr != nil {
			return 0, ctxErr
		}
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("poll inflate input: %w", err)
		}
		if fds[1].Revents != 0 {
			return 0, fmt.Errorf("poll inflate input: unexpected wakeup pipe event %#x", fds[1].Revents)
		}
		events := fds[0].Revents
		switch {
		case events&unix.POLLNVAL != 0:
			return 0, fmt.Errorf("poll inflate input: %w", unix.EBADF)
		case events&(unix.POLLIN|unix.POLLHUP) != 0:
			// A hung-up pipe may still have buffered data. Read it normally.
		case events&unix.POLLERR != 0:
			return 0, fmt.Errorf("poll inflate input: %w", unix.EIO)
		default:
			continue
		}

		// Read directly so EAGAIN goes back through our wakeable poll, not
		// into os.File.Read's separate wait. This requires a single consumer.
		n, err := unix.Read(fd, p)
		if err == unix.EINTR || err == unix.EAGAIN || err == unix.EWOULDBLOCK {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("read inflate input: %w", err)
		}
		if n == 0 {
			return 0, io.EOF
		}
		return n, nil
	}
}

func openInflateFile(path string) (*os.File, error) {
	// A path validated as regular can be replaced by a FIFO before open.
	return os.OpenFile(path, os.O_RDONLY|unix.O_NONBLOCK, 0)
}
