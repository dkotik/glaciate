package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/dkotik/glaciate"
)

func inflateTestArchive(t *testing.T, split int, encode func(glaciate.BatchWriter) error) [][]byte {
	t.Helper()
	dir := t.TempDir()
	outputs := make([]io.ReadWriteSeeker, split)
	paths := make([]string, split)
	for i := range outputs {
		paths[i] = filepath.Join(dir, strconv.Itoa(i)+".gla")
		file, err := os.Create(paths[i])
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := file.Close(); err != nil {
				t.Error(err)
			}
		}()
		outputs[i] = file
	}
	if err := encode(glaciate.NewMultiWriter(outputs...)); err != nil {
		t.Fatal(err)
	}
	archives := make([][]byte, split)
	for i, path := range paths {
		archive, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		archives[i] = archive
	}
	return archives
}

// Use the public iterator and the previous batching order as the reference,
// independent of the seekable producer's offsets and digest state.
func inflateTestReference(ctx context.Context, w glaciate.BatchWriter, source io.Reader, redundancy uint8) error {
	const groupSize = 8
	var batches [][]byte
	checksum := glaciate.NewCastagnoliHash()
	for chunk, err := range glaciate.EachPrefixedChunk(ctx, source, checksum) {
		if err != nil {
			return err
		}
		binary.BigEndian.PutUint32(chunk.Chunk[:glaciate.ChecksumLength], checksum.Sum32())
		batch, err := glaciate.NewBatch(chunk, redundancy)
		if err != nil {
			return err
		}
		batches = append(batches, batch)
		if len(batches) == groupSize {
			glaciate.Interweave(batches, glaciate.BatchQuorum+redundancy)
			if err := w.WriteBatches(batches); err != nil {
				return err
			}
			batches = nil
		}
	}
	if len(batches) > 0 {
		glaciate.Interweave(batches, glaciate.BatchQuorum+redundancy)
		if err := w.WriteBatches(batches); err != nil {
			return err
		}
	}
	return w.Close(ctx)
}

func TestInflateSwitchesAtCheckpoint(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		length   int
		start    int64
		split    int
		replay   bool
		switchAt []int
	}{
		{name: "ordinary split output without switching", length: 3*inflateBatchCapacity + 1, split: 2},
		{name: "first batch from a nonzero source offset", length: 2*inflateBatchCapacity + 17, start: 31, split: 1, switchAt: []int{0}},
		{name: "mid-group and across replay windows with a full final batch", length: 9 * inflateBatchCapacity, split: 3, replay: true, switchAt: []int{2, 7, 8}},
		{name: "empty final batch", split: 1, switchAt: []int{0}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			original := restoreTestData(tt.length)
			var source io.ReadSeeker
			if tt.replay {
				source = newInflateReplay(bytes.NewReader(original))
			} else {
				r := bytes.NewReader(append(bytes.Repeat([]byte{0x55}, int(tt.start)), original...))
				if _, err := r.Seek(tt.start, io.SeekStart); err != nil {
					t.Fatal(err)
				}
				source = r
			}

			var starts []int64
			accepted, stops, switched := 0, 0, 0
			var factory newInflateIterator
			factory = func(input io.Reader) inflateIterator {
				if stops != len(starts) {
					t.Error("new iterator started before the previous one stopped")
				}
				start, err := source.Seek(0, io.SeekCurrent)
				if err != nil {
					t.Errorf("get iterator position: %v", err)
				}
				starts = append(starts, start)
				fixed := fixedInflateIterator(input)
				return inflateIterator{
					next: func(ctx context.Context, dst []byte) (inflateCandidate, error) {
						candidate, err := fixed.next(ctx, dst)
						if err != nil {
							return candidate, err
						}
						if switched < len(tt.switchAt) && accepted == tt.switchAt[switched] {
							if !candidate.final {
								pos, err := source.Seek(0, io.SeekCurrent)
								if err != nil || pos <= tt.start+int64((accepted+1)*inflateBatchCapacity) {
									return inflateCandidate{}, fmt.Errorf("test expected unread lookahead after batch %d, got offset %d: %v", accepted, pos, err)
								}
							}
							// The rejected candidate must not be written or hashed, or
							// overwrite the bytes retained by the replay adapter.
							if candidate.size > 0 {
								dst[0] ^= 0xff
							}
							switched++
							return inflateCandidate{switchTo: factory}, nil
						}
						accepted++
						return candidate, nil
					},
					stop: func() { stops++ },
				}
			}

			const redundancy = 1
			want := inflateTestArchive(t, tt.split, func(w glaciate.BatchWriter) error {
				return inflateTestReference(t.Context(), w, bytes.NewReader(original), redundancy)
			})
			got := inflateTestArchive(t, tt.split, func(w glaciate.BatchWriter) error {
				return inflateWithIterator(t.Context(), w, source, redundancy, factory)
			})
			for i := range want {
				if !bytes.Equal(got[i], want[i]) {
					t.Errorf("archive part %d differs after switching (got %d bytes, want %d)", i+1, len(got[i]), len(want[i]))
				}
			}
			wantStarts := []int64{tt.start}
			for _, serial := range tt.switchAt {
				wantStarts = append(wantStarts, tt.start+int64(serial*inflateBatchCapacity))
			}
			if !slices.Equal(starts, wantStarts) || stops != len(wantStarts) {
				t.Errorf("iterator starts = %v, stops = %d; want starts = %v, stops = %d", starts, stops, wantStarts, len(wantStarts))
			}
		})
	}
}

type inflateSeekFunc func(int64, int) (int64, error)

func (f inflateSeekFunc) Seek(offset int64, whence int) (int64, error) { return f(offset, whence) }

func TestInflateSwitchFailure(t *testing.T) {
	t.Parallel()

	failure := errors.New("source failed")
	tests := []struct {
		name       string
		initialErr error
		rewindErr  error
		wrongPos   bool
		readErr    error
		repeat     bool
		want       string
	}{
		{name: "initial seek fails", initialErr: failure, want: "starting inflate input offset"},
		{name: "rewind fails", rewindErr: failure, want: "restart batch 0 at source byte 0"},
		{name: "rewind returns a different offset", wrongPos: true, want: "seek returned offset 1, want 0"},
		{name: "real read error forbids a switch", readErr: failure, want: "read batch 0 at source byte 0"},
		{name: "no repeated switch in the same batch", repeat: true, want: "already switched at this checkpoint"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := bytes.NewReader([]byte("original"))
			source := inflateTestReadSeeker{Reader: r, Seeker: inflateSeekFunc(func(offset int64, whence int) (int64, error) {
				if whence == io.SeekStart {
					if tt.wrongPos {
						return 1, nil
					}
					if tt.rewindErr != nil {
						return 0, tt.rewindErr
					}
				} else if tt.initialErr != nil {
					return 0, tt.initialErr
				}
				return r.Seek(offset, whence)
			})}
			var stopped, started int
			replacement := func(io.Reader) inflateIterator {
				started++
				return inflateIterator{
					next: func(context.Context, []byte) (inflateCandidate, error) {
						return inflateCandidate{switchTo: fixedInflateIterator}, nil
					},
					stop: func() { stopped++ },
				}
			}
			factory := func(io.Reader) inflateIterator {
				started++
				return inflateIterator{
					next: func(context.Context, []byte) (inflateCandidate, error) {
						return inflateCandidate{switchTo: replacement}, tt.readErr
					},
					stop: func() { stopped++ },
				}
			}
			w := &recordingBatchWriter{}
			err := inflateWithIterator(t.Context(), w, source, 1, factory)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("inflate() = %v, want an error containing %q", err, tt.want)
			}
			if (tt.readErr != nil || tt.rewindErr != nil || tt.initialErr != nil) && !errors.Is(err, failure) {
				t.Errorf("inflate() = %v, want wrapped %v", err, failure)
			}
			wantStarted := 1
			if tt.initialErr != nil {
				wantStarted = 0
			} else if tt.repeat {
				wantStarted = 2
			}
			if started != wantStarted || stopped != wantStarted || len(w.groups) != 0 || w.closed {
				t.Errorf("started/stopped %d/%d (want %d each), wrote %d groups, finalized=%t", started, stopped, wantStarted, len(w.groups), w.closed)
			}
		})
	}
}
