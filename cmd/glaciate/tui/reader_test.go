package tui

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/dkotik/glaciate"
)

const maxReaderTestSize = 1_000_000

func readerTestShard(serial uint8, batch uint64) []byte {
	raw := make([]byte, glaciate.ShardLength)
	copy(raw, glaciate.ShardTelomeres)
	copy(raw[len(raw)-glaciate.ShardTelomeresLength:], glaciate.ShardTelomeres)
	body := raw[glaciate.ShardTelomeresLength : len(raw)-glaciate.ShardTelomeresLength]
	for i := range body[:glaciate.ShardDataLength] {
		body[i] = byte(i) + serial
	}
	body[glaciate.ShardDataLength] = serial
	batchStart := glaciate.ShardDataLength + glaciate.ShardSerialInBatchEncodedLength
	for i := range glaciate.ShardBatchSerialEncodedLength {
		body[batchStart+glaciate.ShardBatchSerialEncodedLength-1-i] = byte(batch >> (8 * i))
	}
	binary.BigEndian.PutUint32(body[len(body)-2*glaciate.ChecksumLength:], 0x12345678)
	binary.BigEndian.PutUint32(body[len(body)-glaciate.ChecksumLength:],
		crc32.Checksum(body[:len(body)-glaciate.ChecksumLength], crc32.MakeTable(crc32.Castagnoli)))
	return raw
}

func readerTestData(t *testing.T, length int) []byte {
	t.Helper()
	if length < 0 || length > maxReaderTestSize {
		t.Fatalf("fixture length %d exceeds test bounds", length)
	}
	data := make([]byte, length)
	for offset := 0; offset < length; offset += glaciate.ShardLength {
		index := offset / glaciate.ShardLength
		copy(data[offset:], readerTestShard(uint8(index+3), uint64(40+index%2)))
	}
	return data
}

func writeReaderTestFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if len(data) > maxReaderTestSize {
		t.Fatalf("fixture length %d exceeds test bounds", len(data))
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func readerTestSource(t *testing.T, data []byte) Source {
	t.Helper()
	path := filepath.Join(t.TempDir(), "source.glaciate")
	writeReaderTestFile(t, path, data)
	source, err := OpenSource(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	return source
}

type readerTestRead struct {
	Offset int64
	Length int
}

type readerTestReaderAt struct {
	t      *testing.T
	data   []byte
	readAt func([]byte, int64) (int, error)
	calls  []readerTestRead
}

func (r *readerTestReaderAt) ReadAt(p []byte, offset int64) (int, error) {
	r.t.Helper()
	if len(p) > glaciate.ShardLength || offset < 0 || offset > maxReaderTestSize-int64(len(p)) {
		r.t.Fatalf("read outside small single-slot bounds: offset=%d length=%d", offset, len(p))
	}
	r.calls = append(r.calls, readerTestRead{Offset: offset, Length: len(p)})
	if r.readAt != nil {
		return r.readAt(p, offset)
	}
	return bytes.NewReader(r.data).ReadAt(p, offset)
}

func TestRecordCount(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		size int64
		want int64
	}{
		{name: "negative", size: -1},
		{name: "empty"},
		{name: "one byte", size: 1, want: 1},
		{name: "partial", size: glaciate.ShardLength - 1, want: 1},
		{name: "complete", size: glaciate.ShardLength, want: 1},
		{name: "trailing byte", size: glaciate.ShardLength + 1, want: 2},
		{name: "two complete", size: 2 * glaciate.ShardLength, want: 2},
		{name: "small fixture limit", size: maxReaderTestSize, want: 245},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := RecordCount(tt.size); got != tt.want {
				t.Errorf("RecordCount(%d) = %d, want %d", tt.size, got, tt.want)
			}
		})
	}
}

func TestPageRange(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		size     int64
		selected int64
		capacity int64
		want     Span
	}{
		{name: "empty", capacity: 3},
		{name: "negative size", size: -1, capacity: 3},
		{name: "zero capacity", size: glaciate.ShardLength},
		{name: "negative capacity", size: glaciate.ShardLength, capacity: -1},
		{name: "first page", size: 10 * glaciate.ShardLength, capacity: 3, want: Span{Count: 3}},
		{name: "middle page", size: 10 * glaciate.ShardLength, selected: 4, capacity: 3, want: Span{Start: 3, Count: 3}},
		{name: "last page", size: 10 * glaciate.ShardLength, selected: 9, capacity: 3, want: Span{Start: 9, Count: 1}},
		{name: "exact last page", size: 10 * glaciate.ShardLength, selected: 9, capacity: 5, want: Span{Start: 5, Count: 5}},
		{name: "partial tail", size: 10*glaciate.ShardLength + 1, selected: 10, capacity: 3, want: Span{Start: 9, Count: 2}},
		{name: "negative selection", size: 10 * glaciate.ShardLength, selected: -1, capacity: 3, want: Span{Count: 3}},
		{name: "selection past end", size: 10 * glaciate.ShardLength, selected: math.MaxInt64, capacity: 3, want: Span{Start: 9, Count: 1}},
		{name: "large capacity small source", size: 10 * glaciate.ShardLength, selected: 9, capacity: math.MaxInt64, want: Span{Count: 10}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := PageRange(tt.size, tt.selected, tt.capacity); got != tt.want {
				t.Errorf("PageRange(%d, %d, %d) = %+v, want %+v", tt.size, tt.selected, tt.capacity, got, tt.want)
			}
		})
	}
}

func ExamplePageRange() {
	page := PageRange(5*glaciate.ShardLength+17, 4, 3)
	fmt.Println(page.Start, page.Count)
	// Output: 3 3
}

func TestReadRecordsRanges(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		length  int
		spans   []Span
		indexes []int64
	}{
		{name: "empty source", spans: []Span{{Count: 2}}},
		{name: "no spans", length: 5 * glaciate.ShardLength},
		{name: "zero and negative counts", length: 5 * glaciate.ShardLength, spans: []Span{{Count: 0}, {Count: -1}}},
		{name: "outside source", length: 5 * glaciate.ShardLength, spans: []Span{{Start: 5, Count: 1}, {Start: math.MaxInt64, Count: math.MaxInt64}}},
		{name: "single slot", length: 5 * glaciate.ShardLength, spans: []Span{{Count: 1}}, indexes: []int64{0}},
		{name: "nonzero offset", length: 5 * glaciate.ShardLength, spans: []Span{{Start: 2, Count: 2}}, indexes: []int64{2, 3}},
		{name: "disjoint out of order", length: 5 * glaciate.ShardLength, spans: []Span{{Start: 4, Count: 1}, {Start: 1, Count: 2}}, indexes: []int64{4, 1, 2}},
		{name: "duplicates retained", length: 5 * glaciate.ShardLength, spans: []Span{{Start: 1, Count: 2}, {Start: 2, Count: 1}}, indexes: []int64{1, 2, 2}},
		{name: "clamp end without addition", length: 5 * glaciate.ShardLength, spans: []Span{{Start: 3, Count: math.MaxInt64}}, indexes: []int64{3, 4}},
		{name: "intersect negative start", length: 5 * glaciate.ShardLength, spans: []Span{{Start: -2, Count: 3}}, indexes: []int64{0}},
		{name: "entirely negative", length: 5 * glaciate.ShardLength, spans: []Span{{Start: -3, Count: 2}}},
		{name: "minimum start", length: 5 * glaciate.ShardLength, spans: []Span{{Start: math.MinInt64, Count: math.MaxInt64}}},
		{name: "partial tail only", length: 4*glaciate.ShardLength + 37, spans: []Span{{Start: 4, Count: 2}}, indexes: []int64{4}},
		{name: "page ending in tail", length: 4*glaciate.ShardLength + 1, spans: []Span{{Start: 3, Count: 3}}, indexes: []int64{3, 4}},
		{name: "one byte source", length: 1, spans: []Span{{Count: 1}}, indexes: []int64{0}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			data := readerTestData(t, tt.length)
			reader := &readerTestReaderAt{t: t, data: data}
			records, err := ReadRecords(t.Context(), reader, int64(len(data)), tt.spans)
			if err != nil {
				t.Fatal(err)
			}
			if len(records) != len(tt.indexes) {
				t.Fatalf("got %d records, want %d", len(records), len(tt.indexes))
			}
			var wantCalls []readerTestRead
			for i, index := range tt.indexes {
				record := records[i]
				offset := index * glaciate.ShardLength
				raw := data[int(offset):min(int(offset)+glaciate.ShardLength, len(data))]
				wantCalls = append(wantCalls, readerTestRead{Offset: offset, Length: len(raw)})
				if record.Index != index || record.Offset != offset || !bytes.Equal(record.Raw, raw) {
					t.Errorf("record %d: index=%d offset=%d raw length=%d; want index=%d offset=%d raw length=%d", i, record.Index, record.Offset, len(record.Raw), index, offset, len(raw))
				}
				if len(raw) < glaciate.ShardLength {
					var lengthErr *glaciate.ShardLengthError
					if !errors.As(record.Err, &lengthErr) || lengthErr.Actual != len(raw) || lengthErr.Expected != glaciate.ShardLength {
						t.Errorf("record %d length error = %v", i, record.Err)
					}
					if record.Shard.Data != nil || record.Shard.BatchSerial != 0 || record.Shard.ShardSerial != 0 {
						t.Errorf("partial record %d has decoded metadata", i)
					}
				} else {
					if record.Err != nil {
						t.Errorf("record %d error = %v", i, record.Err)
					}
					if record.Shard.ShardSerial != uint8(index+3) || record.Shard.BatchSerial != uint64(40+index%2) || record.Shard.FileChecksum != 0x12345678 {
						t.Errorf("record %d lost physical/logical identity", i)
					}
					if !bytes.Equal(record.Shard.Data, raw[glaciate.ShardTelomeresLength:glaciate.ShardTelomeresLength+glaciate.ShardDataLength]) {
						t.Errorf("record %d decoded payload differs", i)
					}
				}
				if record.FramingWarning {
					t.Errorf("record %d has an unexpected framing warning", i)
				}
			}
			if !slices.Equal(reader.calls, wantCalls) {
				t.Errorf("ReadAt calls = %+v, want exactly %+v (no prefetch or EOF probe)", reader.calls, wantCalls)
			}
		})
	}
}

func TestReadRecordsValidation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		corrupt bool
		prefix  bool
		suffix  bool
		tail    bool
	}{
		{name: "valid interleaved records"},
		{name: "corrupt then valid", corrupt: true},
		{name: "bad prefix only", prefix: true},
		{name: "bad suffix only", suffix: true},
		{name: "both framing markers", prefix: true, suffix: true},
		{name: "corrupt with framing warning", corrupt: true, prefix: true},
		{name: "corrupt then valid then incomplete", corrupt: true, tail: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			data := append(readerTestShard(9, 42), readerTestShard(1, 7)...)
			if tt.corrupt {
				data[glaciate.ShardTelomeresLength] ^= 1
			}
			if tt.prefix {
				data[0] = '!'
			}
			if tt.suffix {
				data[glaciate.ShardLength-1] = '!'
			}
			if tt.tail {
				data = append(data, readerTestShard(3, 42)[:17]...)
			}
			reader := &readerTestReaderAt{t: t, data: data}
			records, err := ReadRecords(t.Context(), reader, int64(len(data)), []Span{{Count: 3}})
			if err != nil {
				t.Fatal(err)
			}
			wantCount := 2
			if tt.tail {
				wantCount++
			}
			if len(records) != wantCount || len(reader.calls) != wantCount {
				t.Fatalf("records=%d calls=%d, want %d each", len(records), len(reader.calls), wantCount)
			}
			var checksumErr *glaciate.ShardChecksumError
			if got := errors.As(records[0].Err, &checksumErr); got != tt.corrupt {
				t.Errorf("first checksum error = %v, want corrupt=%v", records[0].Err, tt.corrupt)
			}
			if !tt.corrupt && records[0].Err != nil {
				t.Errorf("first validation error = %v", records[0].Err)
			}
			if tt.corrupt && (checksumErr == nil || checksumErr.BatchSerial != 42 || checksumErr.ShardSerial != 9 || checksumErr.Expected == checksumErr.Actual) {
				t.Errorf("checksum details = %+v", checksumErr)
			}
			if records[0].Shard.BatchSerial != 42 || records[0].Shard.ShardSerial != 9 || len(records[0].Shard.Data) != glaciate.ShardDataLength {
				t.Error("corruption discarded decodable metadata")
			}
			if records[0].FramingWarning != (tt.prefix || tt.suffix) {
				t.Errorf("framing warning = %v", records[0].FramingWarning)
			}
			if records[1].Err != nil || records[1].Index != 1 || records[1].Shard.BatchSerial != 7 || records[1].Shard.ShardSerial != 1 {
				t.Errorf("following valid record was not decoded: index=%d error=%v", records[1].Index, records[1].Err)
			}
			if tt.tail {
				var lengthErr *glaciate.ShardLengthError
				if !errors.As(records[2].Err, &lengthErr) || lengthErr.Actual != 17 {
					t.Errorf("tail error = %v", records[2].Err)
				}
			}
		})
	}
}

func TestReadRecordsReadErrors(t *testing.T) {
	t.Parallel()
	failure := errors.New("reader failure")
	tests := []struct {
		name      string
		size      int64
		available int
		override  bool
		readErr   error
		wantErr   error
	}{
		{name: "expected partial tail", size: 17, available: 17},
		{name: "expected partial tail with full EOF", size: 17, available: 17, override: true, readErr: io.EOF},
		{name: "short EOF", size: glaciate.ShardLength, available: 17, wantErr: io.EOF},
		{name: "empty EOF", size: glaciate.ShardLength, wantErr: io.EOF},
		{name: "short custom error", size: glaciate.ShardLength, available: 17, override: true, readErr: failure, wantErr: failure},
		{name: "empty custom error", size: glaciate.ShardLength, override: true, readErr: failure, wantErr: failure},
		{name: "short nil error", size: glaciate.ShardLength, available: 17, override: true, wantErr: io.ErrUnexpectedEOF},
		{name: "empty nil error", size: glaciate.ShardLength, override: true, wantErr: io.ErrUnexpectedEOF},
		{name: "full EOF is permitted", size: glaciate.ShardLength, available: glaciate.ShardLength, override: true, readErr: io.EOF},
		{name: "full custom error", size: glaciate.ShardLength, available: glaciate.ShardLength, override: true, readErr: failure, wantErr: failure},
		{name: "read error stops later slots", size: 2 * glaciate.ShardLength, available: 17, wantErr: io.EOF},
		{name: "empty expected tail", size: 17, wantErr: io.EOF},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			data := readerTestShard(3, 42)[:tt.available]
			reader := &readerTestReaderAt{t: t, data: data}
			if tt.override {
				reader.readAt = func(p []byte, _ int64) (int, error) {
					return copy(p, data), tt.readErr
				}
			}
			records, err := ReadRecords(t.Context(), reader, tt.size, []Span{{Count: 2}})
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
			if len(records) != 1 || len(reader.calls) != 1 {
				t.Fatalf("records=%d calls=%d, want one each", len(records), len(reader.calls))
			}
			record := records[0]
			if !bytes.Equal(record.Raw, data) {
				t.Errorf("raw length = %d, want %d actual bytes without padding", len(record.Raw), len(data))
			}
			var lengthErr *glaciate.ShardLengthError
			if tt.available < glaciate.ShardLength {
				if !errors.As(record.Err, &lengthErr) || lengthErr.Actual != tt.available || lengthErr.Expected != glaciate.ShardLength {
					t.Errorf("record error = %v, want actual length %d", record.Err, tt.available)
				}
				if record.Shard.Data != nil {
					t.Error("short record contains decoded payload")
				}
			} else if errors.As(record.Err, &lengthErr) || record.Shard.ShardSerial != 3 {
				t.Errorf("complete record was not decoded: %v", record.Err)
			}
			if tt.wantErr != nil && !errors.Is(record.Err, tt.wantErr) {
				t.Errorf("record error %v lost underlying %v", record.Err, tt.wantErr)
			}
			if tt.wantErr == nil && tt.available == glaciate.ShardLength && record.Err != nil {
				t.Errorf("complete record error = %v", record.Err)
			}
			wantRead := readerTestRead{Length: int(min(tt.size, int64(glaciate.ShardLength)))}
			if reader.calls[0] != wantRead {
				t.Errorf("read = %+v, want %+v", reader.calls[0], wantRead)
			}
		})
	}
}

func TestReadRecordsRejectsInvalidRequests(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		size      int64
		nilReader bool
		many      bool
	}{
		{name: "negative size", size: -1},
		{name: "nil reader", size: glaciate.ShardLength, nilReader: true},
		{name: "record allocation limit", size: maxReaderTestSize, many: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			spans := []Span{{Count: 1}}
			if tt.many {
				spans = make([]Span, 268)
				for i := range spans {
					spans[i] = Span{Count: RecordCount(tt.size)}
				}
			}
			reader := &readerTestReaderAt{t: t}
			var input io.ReaderAt = reader
			if tt.nilReader {
				input = nil
			}
			records, err := ReadRecords(t.Context(), input, tt.size, spans)
			if err == nil || len(records) != 0 || len(reader.calls) != 0 {
				t.Errorf("records=%d error=%v calls=%d, want error before allocation or reads", len(records), err, len(reader.calls))
			}
		})
	}
}

func TestReadRecordsCancellation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		duringRead bool
		deadline   bool
		empty      bool
	}{
		{name: "before first read"},
		{name: "during read", duringRead: true},
		{name: "expired deadline", deadline: true},
		{name: "empty request", empty: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			wantErr := context.Canceled
			if tt.deadline {
				var stop context.CancelFunc
				ctx, stop = context.WithDeadline(t.Context(), time.Time{})
				defer stop()
				wantErr = context.DeadlineExceeded
			} else if !tt.duringRead {
				cancel()
			}
			data := readerTestData(t, 3*glaciate.ShardLength)
			reader := &readerTestReaderAt{t: t, data: data}
			if tt.duringRead {
				reader.readAt = func(p []byte, offset int64) (int, error) {
					n, err := bytes.NewReader(data).ReadAt(p, offset)
					cancel()
					return n, err
				}
			}
			spans := []Span{{Count: 3}}
			if tt.empty {
				spans = nil
			}
			records, err := ReadRecords(ctx, reader, int64(len(data)), spans)
			if !errors.Is(err, wantErr) {
				t.Fatalf("error = %v, want %v", err, wantErr)
			}
			wantCalls := 0
			if tt.duringRead {
				wantCalls = 1
				if len(records) != 1 || len(records[0].Raw) != glaciate.ShardLength || !errors.Is(records[0].Err, context.Canceled) {
					t.Fatalf("cancelled slot was not preserved: %d records", len(records))
				}
			} else if len(records) != 0 {
				t.Errorf("got %d records before any read", len(records))
			}
			if len(reader.calls) != wantCalls {
				t.Errorf("read calls = %d, want %d", len(reader.calls), wantCalls)
			}
		})
	}
}

func TestOpenSource(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		wantErr bool
	}{
		{name: "regular"},
		{name: "empty"},
		{name: "relative cleaned path"},
		{name: "explicit file symlink"},
		{name: "directory", wantErr: true},
		{name: "missing", wantErr: true},
		{name: "cancelled", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			path := filepath.Join(dir, "source.glaciate")
			length := glaciate.ShardLength
			if tt.name == "empty" {
				length = 0
			}
			writeReaderTestFile(t, path, readerTestData(t, length))
			wantPath := path
			switch tt.name {
			case "relative cleaned path":
				cwd, err := os.Getwd()
				if err != nil {
					t.Fatal(err)
				}
				path, err = filepath.Rel(cwd, path)
				if err != nil {
					t.Fatal(err)
				}
				path = filepath.Dir(path) + string(os.PathSeparator) + "." + string(os.PathSeparator) + filepath.Base(path)
			case "explicit file symlink":
				link := path + ".link"
				if err := os.Symlink(path, link); err != nil {
					t.Fatal(err)
				}
				path, wantPath = link, link
			case "directory":
				path = dir
			case "missing":
				path += ".missing"
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tt.name == "cancelled" {
				cancel()
			}
			source, err := OpenSource(ctx, path)
			if (err != nil) != tt.wantErr {
				t.Fatalf("OpenSource() error = %v, want error=%v", err, tt.wantErr)
			}
			if tt.wantErr {
				if tt.name == "cancelled" && !errors.Is(err, context.Canceled) {
					t.Errorf("error = %v, want cancellation", err)
				}
				if tt.name == "missing" && !errors.Is(err, os.ErrNotExist) {
					t.Errorf("error = %v, want missing path", err)
				}
				return
			}
			info, err := os.Stat(wantPath)
			if err != nil {
				t.Fatal(err)
			}
			if source.Path != wantPath || !filepath.IsAbs(source.Path) || source.Size != int64(length) || !source.ModTime.Equal(info.ModTime()) || source.info == nil || !os.SameFile(source.info, info) {
				t.Errorf("source metadata = %+v", source)
			}
		})
	}
}

func changeReaderTestSource(t *testing.T, source Source, change string) {
	t.Helper()
	if source.Size < 0 || source.Size >= maxReaderTestSize {
		t.Fatalf("change fixture size %d exceeds test bounds", source.Size)
	}
	switch change {
	case "", "none":
	case "grow":
		writeReaderTestFile(t, source.Path, readerTestData(t, int(source.Size)+1))
	case "shrink":
		writeReaderTestFile(t, source.Path, readerTestData(t, int(source.Size)-1))
	case "mtime":
		modified := source.ModTime.Add(time.Second)
		if err := os.Chtimes(source.Path, modified, modified); err != nil {
			t.Fatal(err)
		}
	case "replace", "directory":
		if err := os.Rename(source.Path, source.Path+".original"); err != nil {
			t.Fatal(err)
		}
		if change == "directory" {
			if err := os.Mkdir(source.Path, 0o700); err != nil {
				t.Fatal(err)
			}
			return
		}
		writeReaderTestFile(t, source.Path, readerTestData(t, int(source.Size)))
		if err := os.Chtimes(source.Path, source.ModTime, source.ModTime); err != nil {
			t.Fatal(err)
		}
	case "remove":
		if err := os.Remove(source.Path); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("unknown source change %q", change)
	}
}

func TestLoadRecords(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		change       string
		dropIdentity bool
		empty        bool
		cancel       bool
		wantErr      error
	}{
		{name: "unchanged"},
		{name: "optional identity", dropIdentity: true},
		{name: "empty file", empty: true},
		{name: "grown", change: "grow", wantErr: ErrSourceChanged},
		{name: "shrunk", change: "shrink", wantErr: ErrSourceChanged},
		{name: "modified time", change: "mtime", wantErr: ErrSourceChanged},
		{name: "same metadata new identity", change: "replace", wantErr: ErrSourceChanged},
		{name: "identity unavailable before open", change: "replace", dropIdentity: true},
		{name: "removed", change: "remove", wantErr: ErrSourceChanged},
		{name: "replaced by directory", change: "directory", wantErr: ErrSourceChanged},
		{name: "cancelled", cancel: true, wantErr: context.Canceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			length := 2 * glaciate.ShardLength
			if tt.empty {
				length = 0
			}
			source := readerTestSource(t, readerTestData(t, length))
			changeReaderTestSource(t, source, tt.change)
			if tt.dropIdentity {
				source.info = nil
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tt.cancel {
				cancel()
			}
			records, err := LoadRecords(ctx, source, []Span{{Start: 1, Count: 1}})
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("LoadRecords() error = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil || tt.empty {
				if len(records) != 0 {
					t.Errorf("got %d records without a readable requested slot", len(records))
				}
				if tt.change == "remove" && !errors.Is(err, os.ErrNotExist) {
					t.Errorf("missing source error lost underlying cause: %v", err)
				}
				return
			}
			if len(records) != 1 || records[0].Index != 1 || records[0].Offset != glaciate.ShardLength || records[0].Err != nil {
				t.Errorf("loaded records = %d, want one valid record at index 1", len(records))
			}
		})
	}
}

func TestSourceChangesDuringRead(t *testing.T) {
	t.Parallel()
	failure := errors.New("operation failed")
	tests := []struct {
		name         string
		change       string
		dropIdentity bool
		readError    bool
		cancel       bool
	}{
		{name: "unchanged"},
		{name: "grown", change: "grow"},
		{name: "shrunk", change: "shrink"},
		{name: "modified time", change: "mtime"},
		{name: "pathname replaced with same metadata", change: "replace"},
		{name: "replacement without initial identity", change: "replace", dropIdentity: true},
		{name: "pathname removed", change: "remove"},
		{name: "pathname is now a directory", change: "directory"},
		{name: "operation failure", readError: true},
		{name: "change after operation failure", change: "replace", readError: true},
		{name: "cancellation", cancel: true},
		{name: "change despite cancellation", change: "replace", cancel: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := readerTestSource(t, readerTestData(t, 2*glaciate.ShardLength))
			if tt.dropIdentity {
				source.info = nil
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var borrowed *os.File
			err := withSource(ctx, source, func(file *os.File) error {
				borrowed = file
				records, err := ReadRecords(ctx, file, source.Size, []Span{{Count: 1}})
				if err != nil || len(records) != 1 || records[0].Err != nil {
					t.Fatalf("initial read: records=%d error=%v", len(records), err)
				}
				changeReaderTestSource(t, source, tt.change)
				if tt.cancel {
					cancel()
				}
				if tt.readError {
					return failure
				}
				return nil
			})
			if got := errors.Is(err, ErrSourceChanged); got != (tt.change != "") {
				t.Errorf("source change detection = %v, error=%v", got, err)
			}
			if errors.Is(err, failure) != tt.readError || errors.Is(err, context.Canceled) != tt.cancel {
				t.Errorf("operation error was not preserved: %v", err)
			}
			if tt.change == "" && !tt.readError && !tt.cancel && err != nil {
				t.Errorf("unchanged read error = %v", err)
			}
			if borrowed == nil {
				t.Fatal("read operation did not run")
			}
			if _, err := borrowed.Stat(); !errors.Is(err, os.ErrClosed) {
				t.Errorf("owned descriptor was not closed: %v", err)
			}
		})
	}
}

func TestScanRange(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		length  int
		span    Span
		corrupt []int
		framing bool
		changed bool
		cancel  bool
		want    ScanCounts
		wantErr error
	}{
		{name: "empty source", span: Span{Count: 3}},
		{name: "zero count", length: 3 * glaciate.ShardLength},
		{name: "negative count", length: 3 * glaciate.ShardLength, span: Span{Count: -1}},
		{name: "outside source", length: 3 * glaciate.ShardLength, span: Span{Start: 3, Count: 1}},
		{name: "all valid", length: 3 * glaciate.ShardLength, span: Span{Count: 3}, want: ScanCounts{Valid: 3, Bytes: 3 * glaciate.ShardLength}},
		{name: "nonzero offset", length: 3 * glaciate.ShardLength, span: Span{Start: 1, Count: 1}, want: ScanCounts{Valid: 1, Bytes: glaciate.ShardLength}},
		{name: "corrupt then valid", length: 3 * glaciate.ShardLength, span: Span{Count: 3}, corrupt: []int{0}, want: ScanCounts{Valid: 2, Corrupt: 1, Bytes: 3 * glaciate.ShardLength}},
		{name: "multiple corrupt slots", length: 3 * glaciate.ShardLength, span: Span{Count: 3}, corrupt: []int{0, 2}, want: ScanCounts{Valid: 1, Corrupt: 2, Bytes: 3 * glaciate.ShardLength}},
		{name: "partial tail", length: 2*glaciate.ShardLength + 77, span: Span{Count: 3}, want: ScanCounts{Valid: 2, Incomplete: 1, Bytes: 2*glaciate.ShardLength + 77}},
		{name: "corrupt valid and incomplete", length: 2*glaciate.ShardLength + 1, span: Span{Count: 3}, corrupt: []int{0}, want: ScanCounts{Valid: 1, Corrupt: 1, Incomplete: 1, Bytes: 2*glaciate.ShardLength + 1}},
		{name: "partial only", length: 17, span: Span{Count: 1}, want: ScanCounts{Incomplete: 1, Bytes: 17}},
		{name: "framing is not checksum corruption", length: 3 * glaciate.ShardLength, span: Span{Count: 3}, framing: true, want: ScanCounts{Valid: 3, Bytes: 3 * glaciate.ShardLength}},
		{name: "clamp end", length: 3 * glaciate.ShardLength, span: Span{Start: 2, Count: math.MaxInt64}, want: ScanCounts{Valid: 1, Bytes: glaciate.ShardLength}},
		{name: "intersect negative start", length: 3 * glaciate.ShardLength, span: Span{Start: -1, Count: 2}, want: ScanCounts{Valid: 1, Bytes: glaciate.ShardLength}},
		{name: "small fixture limit tail", length: maxReaderTestSize, span: Span{Start: 244, Count: 1}, want: ScanCounts{Incomplete: 1, Bytes: 576}},
		{name: "source changed", length: 3 * glaciate.ShardLength, span: Span{Count: 3}, changed: true, wantErr: ErrSourceChanged},
		{name: "cancelled", length: 3 * glaciate.ShardLength, span: Span{Count: 3}, cancel: true, wantErr: context.Canceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			data := readerTestData(t, tt.length)
			for _, index := range tt.corrupt {
				data[index*glaciate.ShardLength+glaciate.ShardTelomeresLength] ^= 1
			}
			if tt.framing {
				data[0] = '!'
			}
			source := readerTestSource(t, data)
			if tt.changed {
				changeReaderTestSource(t, source, "mtime")
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tt.cancel {
				cancel()
			}
			got, err := ScanRange(ctx, source, tt.span)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("ScanRange() error = %v, want %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("ScanRange() = %+v, want %+v", got, tt.want)
			}
		})
	}
}
