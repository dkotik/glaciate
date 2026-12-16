package glaciate

import (
	"encoding/binary"
	"io"
)

// BatchWriter writes batches of shards. It should be used after interweaving.
// Write at least two batches in each operation to meet the 64 KiB alignment of
// optical media.
type BatchWriter interface {
	WriteBatches([][]byte) error
	Close() error
}

func getLastBatchHash(shard []byte) []byte {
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

	// Return the cumulative hash from batch tag.
	return shard[ChecksumLength : ChecksumLength+HashLength]
}

type writer struct {
	output        io.Writer
	lastBatchHash []byte
}

type multiWriter struct {
	cursor        int
	output        []io.Writer
	lastBatchHash []byte
}

// NewWriter creates a batch writer that sends all shards to output.
func NewWriter(output io.Writer) BatchWriter {
	return &writer{output: output}
}

// WriteBatches writes batches in order, stopping at the first output error.
func (w *writer) WriteBatches(batches [][]byte) error {
	for _, batch := range batches {
		hash, err := write(w.output, batch)
		if hash != nil {
			w.lastBatchHash = hash
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func NewMultiWriter(output ...io.Writer) BatchWriter {
	switch len(output) {
	case 0:
		panic("empty output")
	case 1:
		return NewWriter(output[0])
	}
	return &multiWriter{output: output}
}

// WriteBatches writes batches in order, stopping at the first output error.
func (w *multiWriter) WriteBatches(batches [][]byte) error {
	for _, batch := range batches {
		if len(batch) == 0 {
			continue
		}
		if w.cursor < 0 || w.cursor >= len(w.output) {
			return io.ErrClosedPipe
		}
		hash, err := write(w.output[w.cursor], batch)
		if hash != nil {
			w.lastBatchHash = hash
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// write frames and fully writes shard bodies, returning the final-batch hash if
// encountered in a fully written shard, including before a later error.
func write(output io.Writer, p []byte) ([]byte, error) {
	if len(p) == 0 {
		return nil, nil
	}
	if output == nil {
		return nil, io.ErrClosedPipe
	}

	var lastBatchHash []byte
	for len(p) > 0 {
		if err := writeTelomeres(output); err != nil {
			return lastBatchHash, err
		}
		end := min(ShardBodyLength, len(p))
		shard := p[:end]
		if err := writeAll(output, shard); err != nil {
			return lastBatchHash, err
		}
		if err := writeTelomeres(output); err != nil {
			return lastBatchHash, err
		}
		if len(shard) == ShardBodyLength {
			if hash := getLastBatchHash(shard); hash != nil {
				lastBatchHash = hash
			}
		}
		p = p[end:]
	}
	return lastBatchHash, nil
}

// Close reports an incomplete write if no final-batch hash was recorded.
func (w *writer) Close() error {
	if w.lastBatchHash == nil {
		return io.ErrShortWrite
	}
	return nil
}

// Close reports an incomplete write if no final-batch hash was recorded.
func (w *multiWriter) Close() error {
	if w.lastBatchHash == nil {
		return io.ErrShortWrite
	}
	return nil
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
