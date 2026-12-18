package main

import (
	"bytes"
	"errors"
	"io"
	"math"
	"slices"
	"testing"
)

func TestInflateReplayReadWindow(t *testing.T) {
	t.Parallel()

	const capacity = 113_920
	tests := []struct {
		name         string
		length       int
		request      int
		finalErr     error
		wantEndErr   error
		wantRequests []int
	}{
		{name: "under capacity", length: 11, request: 23, wantEndErr: io.EOF, wantRequests: []int{23, 1}},
		{name: "under capacity with known EOF", length: 11, request: 23, finalErr: io.EOF, wantEndErr: io.EOF, wantRequests: []int{23}},
		{name: "full with unread input", length: capacity + 1, request: capacity + 8, wantEndErr: errInflateReplayWindow, wantRequests: []int{capacity}},
		{name: "full without reported EOF", length: capacity, request: capacity, wantEndErr: errInflateReplayWindow, wantRequests: []int{capacity}},
		{name: "full with known EOF", length: capacity, request: capacity, finalErr: io.EOF, wantEndErr: io.EOF, wantRequests: []int{capacity}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			data := inflateReplayTestData(tt.length)
			input := &inflateReplayTestInput{remaining: data, finalErr: tt.finalErr}
			replay := newInflateReplay(input)
			buf := make([]byte, tt.request)
			want := data[:min(tt.length, tt.request, capacity)]

			checkInflateReplayRead(t, replay, buf, want, nil)
			checkInflateReplayRead(t, replay, buf[:0], nil, nil)
			checkInflateReplayRead(t, replay, buf[:1], nil, tt.wantEndErr)

			seekInflateReplayStart(t, replay, 0)
			checkInflateReplayRead(t, replay, buf, want, nil)
			checkInflateReplayRead(t, replay, buf[:1], nil, tt.wantEndErr)
			if !slices.Equal(input.requests, tt.wantRequests) {
				t.Fatalf("upstream read requests = %v, want %v", input.requests, tt.wantRequests)
			}
		})
	}
}

func TestInflateReplayWrap(t *testing.T) {
	t.Parallel()

	const (
		capacity = inflateReplayCapacity
		step     = inflateBatchCapacity + 17
		commits  = 9
	)
	data := inflateReplayTestData(capacity + commits*step)
	input := &inflateReplayTestInput{remaining: data}
	replay := newInflateReplay(input)
	buf := make([]byte, capacity+1)
	checkInflateReplayRead(t, replay, buf, data[:capacity], nil)
	wantRequests := []int{capacity}

	for checkpoint := step; checkpoint <= commits*step; checkpoint += step {
		previousEnd := checkpoint + capacity - step
		end := checkpoint + capacity
		if err := replay.commitThrough(int64(checkpoint)); err != nil {
			t.Fatal(err)
		}
		// The uncommitted tail is still available after the commit.
		seekInflateReplayStart(t, replay, int64(checkpoint))
		checkInflateReplayRead(t, replay, buf, data[checkpoint:previousEnd], nil)
		checkInflateReplayRead(t, replay, buf, data[previousEnd:end], nil)
		wantRequests = append(wantRequests, step)

		seekInflateReplayStart(t, replay, int64(checkpoint))
		checkInflateReplayRead(t, replay, buf, data[checkpoint:end], nil)
		checkInflateReplayRead(t, replay, buf[:1], nil, errInflateReplayWindow)
	}
	if err := replay.commitThrough(int64(len(data))); err != nil {
		t.Fatal(err)
	}
	checkInflateReplayRead(t, replay, buf[:1], nil, io.EOF)
	wantRequests = append(wantRequests, 1)
	if !slices.Equal(input.requests, wantRequests) {
		t.Fatalf("upstream read requests = %v, want %v", input.requests, wantRequests)
	}
}

func TestInflateReplaySeek(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		offset  int64
		whence  int
		want    int64
		wantErr bool
	}{
		{name: "checkpoint", offset: 3, whence: io.SeekStart, want: 3},
		{name: "buffered end", offset: 8, whence: io.SeekStart, want: 8},
		{name: "before checkpoint", offset: 2, whence: io.SeekStart, want: 5, wantErr: true},
		{name: "past buffered end", offset: 9, whence: io.SeekStart, want: 5, wantErr: true},
		{name: "relative rewind to checkpoint", offset: -2, whence: io.SeekCurrent, want: 3},
		{name: "relative advance to buffered end", offset: 3, whence: io.SeekCurrent, want: 8},
		{name: "relative rewind before checkpoint", offset: -3, whence: io.SeekCurrent, want: 5, wantErr: true},
		{name: "relative advance past buffered end", offset: 4, whence: io.SeekCurrent, want: 5, wantErr: true},
		{name: "relative offset would overflow", offset: math.MaxInt64, whence: io.SeekCurrent, want: 5, wantErr: true},
		{name: "minimum relative offset", offset: math.MinInt64, whence: io.SeekCurrent, want: 5, wantErr: true},
		{name: "seek end is unsupported", whence: io.SeekEnd, want: 5, wantErr: true},
		{name: "invalid seek origin", whence: -1, want: 5, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			replay, input, _ := setupInflateReplayEdges(t)
			got, err := replay.Seek(tt.offset, tt.whence)
			if (err != nil) != tt.wantErr || (err == nil && got != tt.want) {
				t.Fatalf("Seek(%d, %d) = (%d, %v), want position %d (error: %t)", tt.offset, tt.whence, got, err, tt.want, tt.wantErr)
			}
			if got, err := replay.Seek(0, io.SeekCurrent); got != tt.want || err != nil {
				t.Fatalf("cursor after seek = (%d, %v), want (%d, nil)", got, err, tt.want)
			}
			if !slices.Equal(input.requests, []int{8}) {
				t.Fatalf("seek reached upstream: read requests = %v", input.requests)
			}
		})
	}
}

func TestInflateReplayCommit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		offset  int64
		want    int64
		wantErr bool
	}{
		{name: "no-op at checkpoint", offset: 3, want: 3},
		{name: "advance within consumed bytes", offset: 4, want: 4},
		{name: "commit through cursor", offset: 5, want: 5},
		{name: "regress behind checkpoint", offset: 2, want: 3, wantErr: true},
		{name: "commit past cursor into lookahead", offset: 6, want: 3, wantErr: true},
		{name: "commit past buffered end", offset: 9, want: 3, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			replay, input, data := setupInflateReplayEdges(t)
			if err := replay.commitThrough(tt.offset); (err != nil) != tt.wantErr {
				t.Fatalf("commitThrough(%d) = %v, want error: %t", tt.offset, err, tt.wantErr)
			}
			if got, err := replay.Seek(0, io.SeekCurrent); got != 5 || err != nil {
				t.Fatalf("cursor after commit = (%d, %v), want (5, nil)", got, err)
			}
			if _, err := replay.Seek(tt.want-1, io.SeekStart); err == nil {
				t.Fatalf("seek before checkpoint %d succeeded", tt.want)
			}
			seekInflateReplayStart(t, replay, tt.want)
			checkInflateReplayRead(t, replay, make([]byte, 8), data[tt.want:8], nil)
			if !slices.Equal(input.requests, []int{8}) {
				t.Fatalf("commit or replay reached upstream: read requests = %v", input.requests)
			}
		})
	}
}

func TestInflateReplayReadError(t *testing.T) {
	t.Parallel()

	failure := errors.New("source read failed")
	tests := []struct {
		name string
		data string
	}{
		{name: "error without bytes"},
		{name: "error with bytes", data: "partial"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			data := []byte(tt.data)
			input := &inflateReplayTestInput{remaining: data, finalErr: failure}
			replay := newInflateReplay(input)
			buf := make([]byte, len(data)+1)
			checkInflateReplayRead(t, replay, buf, data, failure)
			if len(data) != 0 {
				seekInflateReplayStart(t, replay, 0)
				checkInflateReplayRead(t, replay, buf, data, nil)
			}
			if !slices.Equal(input.requests, []int{len(buf)}) {
				t.Fatalf("upstream read requests = %v, want [%d]", input.requests, len(buf))
			}
		})
	}
}

func TestInflateReplayReadOffsetLimit(t *testing.T) {
	t.Parallel()

	input := &inflateReplayTestInput{remaining: []byte("xy")}
	replay := newInflateReplay(input)
	// Model the empty window near the offset limit without a huge fixture.
	replay.checkpoint = math.MaxInt64 - 1
	replay.cursor = replay.checkpoint
	replay.end = replay.checkpoint

	buf := make([]byte, 2)
	checkInflateReplayRead(t, replay, buf, []byte("x"), nil)
	if n, err := replay.Read(buf); n != 0 || err == nil || errors.Is(err, io.EOF) || errors.Is(err, errInflateReplayWindow) {
		t.Fatalf("Read at offset limit = (%d, %v), want an offset error", n, err)
	}
	if offset, err := replay.Seek(0, io.SeekCurrent); offset != math.MaxInt64 || err != nil {
		t.Fatalf("cursor after offset error = (%d, %v), want (%d, nil)", offset, err, int64(math.MaxInt64))
	}
	if !slices.Equal(input.requests, []int{1}) {
		t.Fatalf("upstream read requests = %v, want [1]", input.requests)
	}
}

type inflateReplayTestInput struct {
	remaining []byte
	finalErr  error
	requests  []int
}

func (r *inflateReplayTestInput) Read(p []byte) (int, error) {
	r.requests = append(r.requests, len(p))
	if len(r.remaining) == 0 && r.finalErr == nil {
		return 0, io.EOF
	}
	n := copy(p, r.remaining)
	r.remaining = r.remaining[n:]
	if len(r.remaining) == 0 {
		return n, r.finalErr
	}
	return n, nil
}

func inflateReplayTestData(size int) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i % 251)
	}
	return data
}

func setupInflateReplayEdges(t *testing.T) (*inflateReplay, *inflateReplayTestInput, []byte) {
	t.Helper()
	data := []byte("0123456789")
	input := &inflateReplayTestInput{remaining: data}
	replay := newInflateReplay(input)
	checkInflateReplayRead(t, replay, make([]byte, 8), data[:8], nil)
	if err := replay.commitThrough(3); err != nil {
		t.Fatal(err)
	}
	seekInflateReplayStart(t, replay, 5)
	return replay, input, data
}

func seekInflateReplayStart(t *testing.T, replay *inflateReplay, offset int64) {
	t.Helper()
	if got, err := replay.Seek(offset, io.SeekStart); got != offset || err != nil {
		t.Fatalf("Seek(%d, SeekStart) = (%d, %v), want (%d, nil)", offset, got, err, offset)
	}
}

func checkInflateReplayRead(t *testing.T, replay *inflateReplay, p, want []byte, wantErr error) {
	t.Helper()
	clear(p)
	n, err := replay.Read(p)
	if n != len(want) || err != wantErr {
		t.Fatalf("Read(%d bytes) = (%d, %v), want (%d, %v)", len(p), n, err, len(want), wantErr)
	}
	if !bytes.Equal(p[:n], want) {
		t.Fatal("read bytes differ from input")
	}
}
