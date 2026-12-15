package glaciate

import "io"

type multiWriter struct {
	cursor    int
	output    []io.Writer
	telomeres []byte
}

func NewMultiWriter(output ...io.Writer) io.WriteCloser {
	return &multiWriter{
		output:    output,
		telomeres: []byte(ShardTelomeres),
	}
}

func (w *multiWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if w.cursor < 0 || w.cursor >= len(w.output) {
		return 0, io.ErrClosedPipe
	}
	output := w.output[w.cursor]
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
