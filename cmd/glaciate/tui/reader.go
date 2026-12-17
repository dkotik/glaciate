package tui

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/dkotik/glaciate"
)

const maxReadRecords = 65536

// ErrSourceChanged means the source must be refreshed before its records are used.
var ErrSourceChanged = errors.New("source changed")

// Source describes a regular file at the time it was discovered or opened.
// Identity checking is optional for sources constructed without info.
type Source struct {
	Path    string
	Size    int64
	ModTime time.Time
	info    os.FileInfo
}

// Span is a half-open range of physical record indexes, not logical shard serials.
type Span struct {
	Start int64
	Count int64
}

// Record wraps a decoded shard and retains the available raw bytes even on failure.
// Err stores the load-time checksum result or a read/decode error so cached
// records can be displayed without validating again. FramingWarning is separate.
type Record struct {
	Index          int64
	Offset         int64
	Raw            []byte
	Shard          glaciate.Shard
	Err            error
	FramingWarning bool
}

// RecordCount includes a final partial record. Nonpositive sizes are empty.
func RecordCount(size int64) int64 {
	if size <= 0 {
		return 0
	}
	count := size / glaciate.ShardLength
	if size%glaciate.ShardLength != 0 {
		count++
	}
	return count
}

// PageRange returns the page containing selected, clamped to the source.
// A nonpositive capacity or empty source has no page.
func PageRange(size, selected, capacity int64) Span {
	count := RecordCount(size)
	if capacity <= 0 || count == 0 {
		return Span{}
	}
	selected = max(0, min(selected, count-1))
	start := (selected / capacity) * capacity
	return Span{Start: start, Count: min(capacity, count-start)}
}

// OpenSource records metadata without reading payloads. Explicit file symlinks
// may name regular files; Discover skips symlinks entirely.
func OpenSource(ctx context.Context, path string) (Source, error) {
	if err := ctx.Err(); err != nil {
		return Source{}, err
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return Source{}, fmt.Errorf("resolve source path: %w", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		return Source{}, fmt.Errorf("stat source %q: %w", path, err)
	}
	if err := ctx.Err(); err != nil {
		return Source{}, err
	}
	if !info.Mode().IsRegular() {
		return Source{}, fmt.Errorf("source %q is not a regular file", path)
	}
	return Source{Path: path, Size: info.Size(), ModTime: info.ModTime(), info: info}, nil
}

// ReadRecords reads only requested slots, in span order, retaining duplicates.
// Spans are intersected with the source; nonpositive counts are ignored. At most
// 65536 records may be requested per call, checked before allocating or reading.
// Validation failures stay on records. I/O failures return the records read so
// far, including the failing slot, and preserve the underlying error both there
// and in the returned error. A metadata-described partial tail is not an I/O failure.
func ReadRecords(ctx context.Context, r io.ReaderAt, size int64, spans []Span) ([]Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if size < 0 {
		return nil, fmt.Errorf("negative source size: %d", size)
	}
	total := RecordCount(size)
	var requested int64
	for _, span := range spans {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		span = clampSpan(span, total)
		if span.Count > maxReadRecords-requested {
			return nil, fmt.Errorf("requested records exceed limit of %d", maxReadRecords)
		}
		requested += span.Count
	}
	if requested == 0 {
		return nil, ctx.Err()
	}
	if r == nil {
		return nil, errors.New("nil record reader")
	}

	records := make([]Record, 0, int(requested))
	for _, span := range spans {
		span = clampSpan(span, total)
		for i := int64(0); i < span.Count; i++ {
			if err := ctx.Err(); err != nil {
				return records, err
			}
			record, err := readRecord(ctx, r, size, span.Start+i, nil)
			records = append(records, record)
			if err != nil {
				return records, fmt.Errorf("read record %d at byte %d: %w", record.Index, record.Offset, err)
			}
		}
	}
	return records, ctx.Err()
}

// LoadRecords owns its file descriptor and checks metadata and identity both
// before and after reading. These checks detect changes, not atomic snapshots.
func LoadRecords(ctx context.Context, source Source, spans []Span) ([]Record, error) {
	var records []Record
	err := withSource(ctx, source, func(file *os.File) error {
		var err error
		records, err = ReadRecords(ctx, file, source.Size, spans)
		return err
	})
	return records, err
}

// ScanCounts summarizes examined physical slots. Bytes counts actual bytes read.
type ScanCounts struct {
	Valid      int64
	Corrupt    int64
	Incomplete int64
	Bytes      int64
}

// ScanRange validates an intersected range without retaining raw or decoded
// payloads. Its read buffer is reused, independent of the source or range size.
// Checksum and length errors contribute counts rather than failing the scan.
func ScanRange(ctx context.Context, source Source, span Span) (ScanCounts, error) {
	var counts ScanCounts
	err := withSource(ctx, source, func(file *os.File) error {
		span = clampSpan(span, RecordCount(source.Size))
		var raw [glaciate.ShardLength]byte
		for i := int64(0); i < span.Count; i++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			record, readErr := readRecord(ctx, file, source.Size, span.Start+i, raw[:])
			counts.Bytes += int64(len(record.Raw))
			var lengthErr *glaciate.ShardLengthError
			var checksumErr *glaciate.ShardChecksumError
			switch {
			case errors.As(record.Err, &lengthErr):
				counts.Incomplete++
			case errors.As(record.Err, &checksumErr):
				counts.Corrupt++
			case record.Err == nil:
				counts.Valid++
			default:
				return record.Err
			}
			if readErr != nil {
				return fmt.Errorf("scan record %d at byte %d: %w", record.Index, record.Offset, readErr)
			}
		}
		return ctx.Err()
	})
	return counts, err
}

func clampSpan(span Span, total int64) Span {
	if span.Count <= 0 || total <= 0 || span.Start >= total {
		return Span{}
	}
	if span.Start < 0 {
		// Comparing with -Count avoids negating a possibly minimum-int64 Start.
		if span.Start <= -span.Count {
			return Span{}
		}
		span.Count += span.Start
		span.Start = 0
	}
	span.Count = min(span.Count, total-span.Start)
	return span
}

// index has already been bounded by RecordCount, so multiplication cannot
// overflow and only the single-slot buffer length is converted to int.
func readRecord(ctx context.Context, r io.ReaderAt, size, index int64, raw []byte) (Record, error) {
	offset := index * glaciate.ShardLength
	length := int(min(int64(glaciate.ShardLength), size-offset))
	if raw == nil {
		raw = make([]byte, length)
	} else {
		raw = raw[:length]
	}
	n, readErr := r.ReadAt(raw, offset)
	if n < 0 || n > len(raw) {
		err := fmt.Errorf("reader returned invalid byte count %d for %d-byte slot", n, len(raw))
		return Record{Index: index, Offset: offset, Err: err}, err
	}
	if n < len(raw) && readErr == nil {
		readErr = io.ErrUnexpectedEOF
	} else if n == len(raw) && readErr == io.EOF {
		// ReaderAt permits EOF alongside a complete read at the end of input.
		readErr = nil
	}
	record := Record{Index: index, Offset: offset, Raw: raw[:n:n]}
	for shard, err := range glaciate.EachShard(ctx, bytes.NewReader(record.Raw)) {
		record.Shard, record.Err = shard, err
		if err == nil {
			record.Err = shard.Validate()
		}
		break
	}
	if n < glaciate.ShardLength && record.Err == nil {
		// EachShard deliberately yields nothing for an entirely empty reader.
		record.Err = &glaciate.ShardLengthError{Actual: n, Expected: glaciate.ShardLength}
	}
	marker := []byte(glaciate.ShardTelomeres)
	record.FramingWarning = (n >= len(marker) && !bytes.HasPrefix(record.Raw, marker)) ||
		(n == glaciate.ShardLength && !bytes.HasSuffix(record.Raw, marker))
	if readErr != nil {
		record.Err = errors.Join(record.Err, readErr)
	}
	return record, errors.Join(readErr, ctx.Err())
}

func withSource(ctx context.Context, source Source, read func(*os.File) error) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	before, err := os.Stat(source.Path)
	if err != nil {
		return sourcePathError(source.Path, err)
	}
	if err := checkSource(source, before, nil); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	file, err := os.Open(source.Path)
	if err != nil {
		return sourcePathError(source.Path, err)
	}
	defer func() {
		if closeErr := file.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close source %q: %w", source.Path, closeErr))
		}
	}()
	opened, err := file.Stat()
	if err != nil {
		return fmt.Errorf("stat opened source %q: %w", source.Path, err)
	}
	if err := checkSource(source, opened, before); err != nil {
		return err
	}

	readErr := read(file)
	after, statErr := file.Stat()
	if statErr == nil {
		statErr = checkSource(source, after, before)
	} else {
		statErr = fmt.Errorf("stat opened source %q: %w", source.Path, statErr)
	}
	pathInfo, pathErr := os.Stat(source.Path)
	if pathErr == nil {
		pathErr = checkSource(source, pathInfo, before)
	} else {
		pathErr = sourcePathError(source.Path, pathErr)
	}
	return errors.Join(readErr, statErr, pathErr, ctx.Err())
}

func checkSource(source Source, info, before os.FileInfo) error {
	if !info.Mode().IsRegular() || info.Size() != source.Size || !info.ModTime().Equal(source.ModTime) ||
		(source.info != nil && !os.SameFile(source.info, info)) ||
		(before != nil && !os.SameFile(before, info)) {
		return fmt.Errorf("%w: %q (size, modification time, type, or identity differs)", ErrSourceChanged, source.Path)
	}
	return nil
}

func sourcePathError(path string, err error) error {
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: %q: %w", ErrSourceChanged, path, err)
	}
	return fmt.Errorf("source %q: %w", path, err)
}
