package glaciate

import "io"

// BatchWriter writes batches of shards. It should be used after interweaving.
// Write at least two batches in each operation to meet the 64 KiB alignment of
// optical media.
type BatchWriter interface {
	WriteBatches([][]byte) error
}

type writer struct {
	output    io.Writer
	telomeres []byte
}

type multiWriter struct {
	cursor    int
	output    []io.Writer
	telomeres []byte
}

// NewWriter creates a batch writer that sends all shards to output.
func NewWriter(output io.Writer) BatchWriter {
	return &writer{
		output:    output,
		telomeres: []byte(ShardTelomeres),
	}
}

// WriteBatches writes batches in order, stopping at the first output error.
func (w *writer) WriteBatches(batches [][]byte) error {
	for _, batch := range batches {
		if _, err := w.Write(batch); err != nil {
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
	return &multiWriter{
		output:    output,
		telomeres: []byte(ShardTelomeres),
	}
}

// WriteBatches writes batches in order, stopping at the first output error.
func (w *multiWriter) WriteBatches(batches [][]byte) error {
	for _, batch := range batches {
		if _, err := w.Write(batch); err != nil {
			return err
		}
	}
	return nil
}

func (w *multiWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if w.cursor < 0 || w.cursor >= len(w.output) {
		return 0, io.ErrClosedPipe
	}
	selected := writer{output: w.output[w.cursor], telomeres: w.telomeres}
	return selected.Write(p)
}

func (w *writer) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if w.output == nil {
		return 0, io.ErrClosedPipe
	}
	output := w.output
	writeAll := func(data []byte) (int, error) {
		written := 0
		for written < len(data) {
			n, err := output.Write(data[written:])
			if n < 0 || n > len(data)-written {
				return written, io.ErrShortWrite
			}
			written += n
			if err != nil {
				return written, err
			}
			if n == 0 {
				return written, io.ErrShortWrite
			}
		}
		return written, nil
	}

	written := 0
	for written < len(p) {
		if _, err := writeAll(w.telomeres); err != nil {
			return written, err
		}
		end := min(written+ShardBodyLength, len(p))
		n, err := writeAll(p[written:end])
		written += n
		if err != nil {
			return written, err
		}
		if _, err := writeAll(w.telomeres); err != nil {
			return written, err
		}
	}
	return written, nil
}

func (w *multiWriter) Close() error {
	return nil
}
