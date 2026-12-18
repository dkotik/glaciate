// Package batchinput reads the original bytes of fixed-size batches.
package batchinput

import (
	"bufio"
	"context"
	"io"
)

// Read fills dst with one batch's source bytes. A full batch needs one byte of
// lookahead to determine whether it is final; the byte stays in r. Only a
// clean EOF can mark a batch final, even if a read error also delivered bytes.
func Read(ctx context.Context, r *bufio.Reader, dst []byte) (n int, final bool, err error) {
	for empty := 0; n < len(dst); {
		if err := ctx.Err(); err != nil {
			return n, false, err
		}
		read, err := r.Read(dst[n:])
		n += read
		switch err {
		case io.EOF:
			return n, true, nil
		case nil:
			if read == 0 {
				empty++
				if empty == 100 {
					return n, false, io.ErrNoProgress
				}
			} else {
				empty = 0
			}
		default:
			return n, false, err
		}
	}
	if err := ctx.Err(); err != nil {
		return n, false, err
	}
	if _, err := r.Peek(1); err != io.EOF {
		return n, false, err
	}
	return n, true, nil
}
