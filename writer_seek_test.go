package glaciate

import (
	"errors"
	"io"
)

// testWriteSeeker keeps writer tests in memory while supporting output rewrites.
type testWriteSeeker struct {
	data   []byte
	offset int64
}

func (w *testWriteSeeker) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	end := int(w.offset) + len(p)
	if end > len(w.data) {
		w.data = append(w.data, make([]byte, end-len(w.data))...)
	}
	copy(w.data[int(w.offset):end], p)
	w.offset = int64(end)
	return len(p), nil
}

func (w *testWriteSeeker) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if w.offset >= int64(len(w.data)) {
		return 0, io.EOF
	}
	n := copy(p, w.data[int(w.offset):])
	w.offset += int64(n)
	return n, nil
}

func (w *testWriteSeeker) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		offset += w.offset
	case io.SeekEnd:
		offset += int64(len(w.data))
	default:
		return w.offset, errors.New("invalid seek origin")
	}
	if offset < 0 {
		return w.offset, errors.New("negative seek offset")
	}
	w.offset = offset
	return offset, nil
}

func (w *testWriteSeeker) Bytes() []byte  { return w.data }
func (w *testWriteSeeker) Len() int       { return len(w.data) }
func (w *testWriteSeeker) String() string { return string(w.data) }
