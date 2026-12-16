package glaciate

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"runtime"

	"golang.org/x/sync/errgroup"
)

// BatchWriter writes batches of shards. It should be used after interweaving.
// Write at least two batches in each operation to meet the 64 KiB alignment of
// optical media.
type BatchWriter interface {
	WriteBatches([][]byte) error
	Close(context.Context) error
}

func getLastBatchChecksum(shard []byte) []byte {
	// If conditions are not met, return nil.
	// if len(shard) < ShardBodyLength {
	// 	return nil
	// }

	// Check if shard serial is exactly 0 to access the batch tag.
	if shard[ShardDataLength] != 0 {
		return nil
	}

	// Check if batch padding is greater than 0.
	if binary.BigEndian.Uint16(shard[ChecksumLength+HashLength:BatchPrefixLength]) == 0 {
		return nil
	}

	// Return the cumulative checksum from batch tag.
	return shard[:ChecksumLength]
}

type writer struct {
	output            io.ReadWriteSeeker
	lastBatchChecksum []byte
}

type multiWriter struct {
	cursor            int
	output            []io.ReadWriteSeeker
	lastBatchChecksum []byte
}

// NewWriter creates a batch writer with a seekable output for finalization.
func NewWriter(output io.ReadWriteSeeker) BatchWriter {
	return &writer{output: output}
}

// WriteBatches writes batches in order, stopping at the first output error.
func (w *writer) WriteBatches(batches [][]byte) error {
	for _, batch := range batches {
		checksum, err := write(w.output, batch)
		if checksum != nil {
			w.lastBatchChecksum = checksum
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func NewMultiWriter(output ...io.ReadWriteSeeker) BatchWriter {
	switch len(output) {
	case 0:
		panic("empty output")
	case 1:
		return NewWriter(output[0])
	}
	return &multiWriter{output: output}
}

// WriteBatches distributes shard bodies round-robin across outputs, stopping at
// the first output error without advancing past the failed record.
func (w *multiWriter) WriteBatches(batches [][]byte) error {
	for _, batch := range batches {
		for len(batch) > 0 {
			if w.cursor < 0 || w.cursor >= len(w.output) {
				return io.ErrClosedPipe
			}
			end := min(ShardBodyLength, len(batch))
			checksum, err := write(w.output[w.cursor], batch[:end])
			if checksum != nil {
				w.lastBatchChecksum = checksum
			}
			if err != nil {
				return err
			}
			w.cursor = (w.cursor + 1) % len(w.output)
			batch = batch[end:]
		}
	}
	return nil
}

// write frames and fully writes shard bodies, returning the final-batch checksum if
// encountered in a fully written shard, including before a later error.
func write(output io.Writer, p []byte) ([]byte, error) {
	if len(p) == 0 {
		return nil, nil
	}
	if output == nil {
		return nil, io.ErrClosedPipe
	}

	var lastBatchChecksum []byte
	for len(p) > 0 {
		if err := writeTelomeres(output); err != nil {
			return lastBatchChecksum, err
		}
		end := min(ShardBodyLength, len(p))
		shard := p[:end]
		if err := writeAll(output, shard); err != nil {
			return lastBatchChecksum, err
		}
		if err := writeTelomeres(output); err != nil {
			return lastBatchChecksum, err
		}
		if len(shard) == ShardBodyLength {
			if checksum := getLastBatchChecksum(shard); checksum != nil {
				lastBatchChecksum = checksum
			}
		}
		p = p[end:]
	}
	return lastBatchChecksum, nil
}

// Close finalizes the output, or reports an incomplete write if no final-batch
// checksum was recorded. It does not close the underlying output.
func (w *writer) Close(ctx context.Context) error {
	if w.lastBatchChecksum == nil {
		return io.ErrShortWrite
	}
	return finalize(ctx, w.output, w.lastBatchChecksum)
}

// Close finalizes outputs concurrently, canceling remaining work on the first
// error. It reports an incomplete write if no final-batch checksum was recorded
// and does not close the underlying outputs.
func (w *multiWriter) Close(ctx context.Context) error {
	if w.lastBatchChecksum == nil {
		return io.ErrShortWrite
	}
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(min(BatchQuorum+1, runtime.NumCPU()))
	for _, output := range w.output {
		group.Go(func() error {
			return finalize(ctx, output, w.lastBatchChecksum)
		})
	}
	return group.Wait()
}

// writeAll retries short writes until data is exhausted or a write fails.
func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if n < 0 || n > len(data) {
			return io.ErrShortWrite
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

var telomeres = []byte(ShardTelomeres)

func writeTelomeres(w io.Writer) error {
	n, err := w.Write(telomeres)
	if err != nil {
		return err
	}
	if n != ShardTelomeresLength {
		return io.ErrShortWrite
	}
	return nil
}

// finalize patches each shard's final checksum and extends its stored shard CRC.
func finalize(ctx context.Context, w io.ReadWriteSeeker, lastBatchChecksum []byte) error {
	if len(lastBatchChecksum) != ChecksumLength {
		return fmt.Errorf("invalid final batch checksum length: got %d bytes, want %d", len(lastBatchChecksum), ChecksumLength)
	}
	size, err := w.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	if size%ShardLength != 0 {
		return io.ErrUnexpectedEOF
	}
	// 1. Seek to file start.
	if _, err := w.Seek(0, io.SeekStart); err != nil {
		return err
	}

	var encoded [ChecksumLength]byte
	// 2. Visit the two checksum fields before each shard's suffix telomere.
	const finalChecksumOffset = ShardLength - ShardTelomeresLength - 2*ChecksumLength
	for offset := int64(finalChecksumOffset); offset < size; offset += ShardLength {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := w.Seek(offset, io.SeekStart); err != nil {
			return err
		}
		// 3. Write the final batch checksum.
		if err := writeAll(w, lastBatchChecksum); err != nil {
			return err
		}
		// 4. Read the existing shard CRC as the state to extend.
		if _, err := io.ReadFull(w, encoded[:]); err != nil {
			return err
		}
		// 5. Extend that state with the final batch checksum bytes.
		checksum := crc32.Update(binary.BigEndian.Uint32(encoded[:]), castagnoliTable, lastBatchChecksum)
		binary.BigEndian.PutUint32(encoded[:], checksum)
		// 6. Replace the stored shard CRC at the location just read.
		if _, err := w.Seek(-ChecksumLength, io.SeekCurrent); err != nil {
			return err
		}
		if err := writeAll(w, encoded[:]); err != nil {
			return err
		}
	}
	return nil
}
