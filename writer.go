package glaciate

import "io"

type multiWriter struct {
	cursor int
	output []io.Writer
}

func NewMultiWriter(output ...io.Writer) io.WriteCloser {
	return &multiWriter{output: output}
}

func (w *multiWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if w.cursor < 0 || w.cursor >= len(w.output) {
		return 0, io.ErrClosedPipe
	}
	output := w.output[w.cursor]
	written := 0
	for written < len(p) {
		n, err := output.Write(p[written:])
		if n < 0 || n > len(p)-written {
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

func (w *multiWriter) Close() error {
	return nil
}
