package tui

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"image/color"
	"math"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/dkotik/glaciate"
	"github.com/nicksnyder/go-i18n/v2/i18n"
	"golang.org/x/text/language"
)

// All byte fixtures are single 4 KiB records. Large-number tests below supply
// integer metadata only: they neither create files nor implement readers.
func viewTestRecord(index int64, batch uint64, serial uint8) Record {
	raw := make([]byte, glaciate.ShardLength)
	copy(raw, glaciate.ShardTelomeres)
	copy(raw[rawSuffixStart:], glaciate.ShardTelomeres)
	data := raw[rawDataStart:rawShardSerialStart]
	for i := range data {
		data[i] = byte(i)
	}
	binary.BigEndian.PutUint32(data, 0xaabbccdd)
	binary.BigEndian.PutUint16(data[glaciate.ChecksumLength+glaciate.HashLength:], 1)
	raw[rawShardSerialStart] = serial
	for i := range glaciate.ShardBatchSerialEncodedLength {
		raw[rawBatchSerialStart+i] = byte(batch >> (8 * (glaciate.ShardBatchSerialEncodedLength - 1 - i)))
	}
	binary.BigEndian.PutUint32(raw[rawFileCRCStart:], 0x12345678)
	checksum := crc32.Checksum(raw[rawDataStart:rawShardCRCStart], crc32.MakeTable(crc32.Castagnoli))
	binary.BigEndian.PutUint32(raw[rawShardCRCStart:], checksum)
	return Record{
		Index: index, Offset: index * glaciate.ShardLength, Raw: raw,
		Shard: glaciate.Shard{
			Data: data, BatchSerial: batch, ShardSerial: serial,
			FileChecksum: 0x12345678, Checksum: checksum,
		},
	}
}

func viewTestState() viewState {
	return viewState{
		Width: 80, Height: 24, Focus: "grid", Dark: true,
		Sources: []Source{{Path: "/not-opened/by-the-view.glaciate", Size: 8 * glaciate.ShardLength}},
		Page:    Span{Count: 8},
		Records: map[int64]Record{0: viewTestRecord(0, 42, 0)},
	}
}

func TestLayoutFor(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		width, height int
		details, help bool
		want          layout
		capacity      int64
	}{
		{name: "unknown"},
		{name: "negative", width: math.MinInt, height: math.MinInt},
		{name: "normal", width: 80, height: 24, want: layout{GridColumns: 26, GridRows: 8, BodyHeight: 16}, capacity: 208},
		{name: "no fixed minimum", width: 80, height: 17, want: layout{GridColumns: 26, GridRows: 1, BodyHeight: 9}, capacity: 26},
		{name: "reserved rows only", width: 80, height: 16, want: layout{GridColumns: 26, BodyHeight: 8}},
		{name: "too narrow for cell", width: 2, height: 24, want: layout{GridRows: 8, BodyHeight: 16}},
		{name: "narrow detail overlay", width: 99, height: 24, details: true, want: layout{DetailWidth: 99, BodyHeight: 16}},
		{name: "wide detail threshold", width: 100, height: 24, details: true, want: layout{GridColumns: 13, GridRows: 8, DetailWidth: 60, BodyHeight: 16}, capacity: 104},
		{name: "wide details", width: 120, height: 24, details: true, want: layout{GridColumns: 19, GridRows: 8, DetailWidth: 60, BodyHeight: 16}, capacity: 152},
		{name: "help overlays grid", width: 120, height: 24, help: true, want: layout{BodyHeight: 16}},
		{name: "help overlays details too", width: 120, height: 24, details: true, help: true, want: layout{BodyHeight: 16}},
		{name: "giant dimensions", width: math.MaxInt, height: math.MaxInt, want: layout{GridColumns: 80, GridRows: 64, BodyHeight: 72}, capacity: 5120},
		{name: "giant with details", width: math.MaxInt, height: math.MaxInt, details: true, want: layout{GridColumns: 49, GridRows: 64, DetailWidth: 90, BodyHeight: 72}, capacity: 3136},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := layoutFor(tt.width, tt.height, tt.details, tt.help)
			if got != tt.want {
				t.Fatalf("layoutFor() = %+v, want %+v", got, tt.want)
			}
			if got.Capacity() != tt.capacity {
				t.Errorf("Capacity() = %d, want %d", got.Capacity(), tt.capacity)
			}
		})
	}
}

func TestRenderedGridCapacity(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		width, height int
		details, help bool
	}{
		{name: "grid", width: 80, height: 24},
		{name: "small page", width: 80, height: 17},
		{name: "side by side", width: 120, height: 24, details: true},
		{name: "wide side by side", width: 240, height: 20, details: true},
		{name: "detail overlay", width: 99, height: 24, details: true},
		{name: "help overlay", width: 120, height: 24, help: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := viewTestState()
			s.Width, s.Height, s.Details, s.Help = tt.width, tt.height, tt.details, tt.help
			l := layoutFor(s.Width, s.Height, s.Details, s.Help)
			if l.Capacity()*glaciate.ShardLength > 1_000_000 {
				t.Fatal("test source would exceed the small-fixture limit")
			}
			s.Sources[0].Size = l.Capacity() * glaciate.ShardLength
			s.Page = Span{Count: l.Capacity()}
			lines := strings.Split(render(s).Content, "\n")
			var cells int64
			for row := 0; row < l.GridRows; row++ {
				line := ansi.Strip(lines[headerRows+gridHeadingRows+row])
				gridWidth := s.Width
				if l.DetailWidth > 0 {
					gridWidth -= l.DetailWidth + 1
				}
				line = ansi.Cut(line, 0, gridWidth)
				count := strings.Count(line, "■") + strings.Count(line, "◾")
				if count != l.GridColumns {
					t.Errorf("grid row %d has %d icons, want %d: %q", row, count, l.GridColumns, line)
				}
				cells += int64(count)
			}
			if cells != l.Capacity() {
				t.Errorf("visible icons = %d, capacity = %d", cells, l.Capacity())
			}
		})
	}
}

func TestShardGlyphAndStatusColor(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		selected bool
		dark     bool
		kind     string
		status   string
	}{
		{name: "valid other", dark: true, kind: "valid", status: "Shard CRC32C OK"},
		{name: "valid selected", dark: true, selected: true, kind: "valid", status: "Shard CRC32C OK"},
		{name: "valid light", selected: true, kind: "valid", status: "Shard CRC32C OK"},
		{name: "invalid other", dark: true, kind: "checksum", status: "Checksum invalid"},
		{name: "invalid selected", dark: true, selected: true, kind: "checksum", status: "Checksum invalid"},
		{name: "invalid selected light", selected: true, kind: "checksum", status: "Checksum invalid"},
		{name: "framing alone stays green", selected: true, dark: true, kind: "framing", status: "Shard CRC32C OK"},
		{name: "incomplete neutral", dark: true, selected: true, kind: "incomplete", status: "Incomplete record"},
		{name: "wrapped incomplete is not I/O", dark: true, selected: true, kind: "wrapped incomplete", status: "Incomplete record"},
		{name: "short I/O failure is distinct", dark: true, selected: true, kind: "short read error", status: "I/O error · incomplete record"},
		{name: "read error neutral", dark: true, selected: true, kind: "read error", status: "I/O error"},
		{name: "unvalidated neutral", selected: true, kind: "unvalidated", status: "Unvalidated"},
		{name: "unread neutral", dark: true, selected: true, kind: "unread", status: "Unread"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			record := viewTestRecord(0, 91, 7)
			loaded := true
			styles := stylesFor(tt.dark)
			wantStyle := styles.muted
			switch tt.kind {
			case "valid", "framing":
				wantStyle = lipgloss.NewStyle().Foreground(batchColor(91, 7, tt.dark))
				record.FramingWarning = tt.kind == "framing"
			case "checksum":
				record.Err = fmt.Errorf("decode: %w", &glaciate.ShardChecksumError{BatchSerial: 91, ShardSerial: 7, Actual: 1, Expected: 2})
				wantStyle = lipgloss.NewStyle().Foreground(lipgloss.Color(checksumInvalidColor))
			case "incomplete", "wrapped incomplete", "short read error":
				record.Raw = record.Raw[:17]
				record.Err = &glaciate.ShardLengthError{Actual: 17, Expected: glaciate.ShardLength}
				if tt.kind == "wrapped incomplete" {
					record.Err = fmt.Errorf("decode: %w", record.Err)
				} else if tt.kind == "short read error" {
					record.Err = errors.Join(record.Err, errors.New("device disconnected"))
				}
			case "read error":
				record.Err = errors.New("disk offline")
			case "unvalidated":
				record = Record{}
			case "unread":
				loaded = false
			}
			glyph := "◾"
			if tt.selected {
				glyph = "■"
			}
			got := shardViewCell(record, loaded, tt.selected, styles)
			if !strings.Contains(got, wantStyle.Render(glyph)) {
				t.Errorf("cell = %q, want styled %q", got, wantStyle.Render(glyph))
			}
			if width := ansi.StringWidth(got); width != 3 {
				t.Errorf("cell width = %d, want 3 measured cells", width)
			}
			if status := recordViewStatus(record, loaded).String(); !strings.Contains(status, tt.status) {
				t.Errorf("status = %q, want %q", status, tt.status)
			}
		})
	}
}

func TestBatchColors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		dark bool
	}{
		{name: "dark", dark: true},
		{name: "light"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			families := make(map[color.RGBA]bool)
			for batch := range uint64(5) {
				families[viewTestRGB(batchColor(batch, 0, tt.dark))] = true
			}
			if len(families) != 5 {
				t.Errorf("got %d distinguishable base families, want 5", len(families))
			}
			for _, batch := range []uint64{0, 1, 42, 1<<40 - 1, math.MaxUint64} {
				previous := viewTestRGB(batchColor(batch, 0, tt.dark))
				for serial := 0; serial <= math.MaxUint8; serial++ {
					got := viewTestRGB(batchColor(batch, uint8(serial), tt.dark))
					if got != viewTestRGB(batchColor(batch, uint8(serial), tt.dark)) {
						t.Fatal("batch color is not deterministic")
					}
					if got.G <= got.R || got.G <= got.B || got.A != 255 {
						t.Errorf("batch %d serial %d is not opaque green: %+v", batch, serial, got)
					}
					if got.G < previous.G || int(got.G)-int(previous.G) > 5 {
						t.Errorf("batch %d serial %d has an abrupt/nonmonotone gradient: %+v -> %+v", batch, serial, previous, got)
					}
					previous = got
				}
				if viewTestRGB(batchColor(batch, 0, tt.dark)) == viewTestRGB(batchColor(batch, 7, tt.dark)) {
					t.Error("data shard serials have no gradient")
				}
				if viewTestRGB(batchColor(batch, 7, true)).G <= viewTestRGB(batchColor(batch, 7, false)).G {
					t.Error("dark-background green should be brighter than light-background green")
				}
			}
		})
	}
}

func viewTestRGB(c color.Color) color.RGBA {
	return color.RGBAModel.Convert(c).(color.RGBA)
}

func TestRenderedIdentityColorsStayStable(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		index         int64
		width, height int
		focus         string
		details, dark bool
		checksum      bool
	}{
		{name: "first page", width: 80, height: 24, dark: true, focus: "grid"},
		{name: "distant physical order", index: 200, width: 80, height: 24, dark: true, focus: "grid"},
		{name: "resized", index: 200, width: 100, height: 20, dark: true, focus: "sources"},
		{name: "detail focus retains selection", index: 200, width: 120, height: 24, details: true, dark: true, focus: "detail"},
		{name: "light background", index: 200, width: 80, height: 24, focus: "grid"},
		{name: "invalid first", width: 80, height: 24, dark: true, focus: "grid", checksum: true},
		{name: "invalid resized light", index: 200, width: 120, height: 24, details: true, focus: "detail", checksum: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := viewTestState()
			s.Width, s.Height, s.Focus, s.Details, s.Dark = tt.width, tt.height, tt.focus, tt.details, tt.dark
			s.Sources[0].Size = 1_000_000
			s.Selected = tt.index
			record := viewTestRecord(tt.index, 812, 6)
			want := batchColor(812, 6, tt.dark)
			if tt.checksum {
				record.Err = &glaciate.ShardChecksumError{Actual: 10, Expected: 20}
				want = lipgloss.Color(checksumInvalidColor)
			}
			s.Records = map[int64]Record{tt.index: record}
			s.Page = PageRange(s.Sources[0].Size, s.Selected, layoutFor(s.Width, s.Height, s.Details, false).Capacity())
			got := render(s).Content
			if !strings.Contains(got, lipgloss.NewStyle().Foreground(want).Render("■")) {
				t.Errorf("selected icon lost its identity/status color: %q", got)
			}
		})
	}
}

func TestSafeViewText(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, input, want string
	}{
		{name: "plain unicode", input: "資料-🌲.glaciate", want: "資料-🌲.glaciate"},
		{name: "line controls", input: "a\n\r\tb\x00\x7f", want: `a\n\r\tb\x00\x7f`},
		{name: "ANSI CSI", input: "bad\x1b[2J\x1b[31mred", want: `bad\x1b[2J\x1b[31mred`},
		{name: "OSC clipboard", input: "\x1b]52;c;ZXZpbA==\a", want: `\x1b]52;c;ZXZpbA==\a`},
		{name: "C1 controls", input: "x\u009by\u0085", want: `x\u009by\u0085`},
		{name: "bidi controls", input: "safe\u202egnp", want: `safe\u202egnp`},
		{name: "invalid UTF8", input: string([]byte{'a', 0xff, 0x80}), want: `a\xff\x80`},
		{name: "bounded text", input: strings.Repeat("x", 4096), want: strings.Repeat("x", maxViewTextBytes) + "…"},
		{name: "bounded escapes", input: strings.Repeat("\x1b", 4096), want: strings.Repeat(`\x1b`, maxViewTextBytes/4) + "…"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := safeViewText(tt.input); got != tt.want {
				t.Errorf("safeViewText() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRenderEscapesAllUntrustedText(t *testing.T) {
	t.Parallel()
	const unsafe = "bad\x1b[2J\x1b]52;c;ZXZpbA==\a\n\r\t\u009b\u202e"
	tests := []struct {
		name  string
		apply func(*viewState)
	}{
		{name: "filename", apply: func(s *viewState) { s.Sources[0].Path = unsafe }},
		{name: "load error", apply: func(s *viewState) { s.Err = errors.New(unsafe) }},
		{name: "discovery error", apply: func(s *viewState) { s.DiscoveryErrors = []error{errors.New(unsafe)} }},
		{name: "record error", apply: func(s *viewState) { r := s.Records[0]; r.Err = errors.New(unsafe); s.Records[0] = r }},
		{name: "notice", apply: func(s *viewState) { s.Notice = unsafe }},
		{name: "scan", apply: func(s *viewState) { s.Scan = unsafe }},
		{name: "prompt", apply: func(s *viewState) { s.PromptOpen = true; s.Prompt = unsafe }},
		{name: "prompt error", apply: func(s *viewState) { s.PromptOpen = true; s.PromptErr = errors.New(unsafe) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := viewTestState()
			s.Width, s.Height = 240, 80
			tt.apply(&s)
			content := render(s).Content
			if !strings.Contains(content, `bad\x1b[2J\x1b]52;`) {
				t.Errorf("unsafe input was not visibly escaped: %q", ansi.Strip(content))
			}
			viewTestSafeTerminalText(t, content)
		})
	}
}

func viewTestSafeTerminalText(t *testing.T, content string) {
	t.Helper()
	// The view may emit its own SGR styles, but no OSC, CSI cursor operations,
	// C1 controls, or arbitrary payload controls may reach the terminal.
	sgr := regexp.MustCompile("\x1b\\[[0-9;:]*m")
	plain := sgr.ReplaceAllString(content, "")
	if !utf8.ValidString(plain) {
		t.Fatal("rendered content is not valid UTF-8")
	}
	for _, r := range plain {
		if r != '\n' && (!unicode.IsPrint(r) || unicode.IsControl(r)) {
			t.Fatalf("unsafe terminal rune %U in rendered text", r)
		}
	}
}

func TestDetailMetadataAndValidationMeaning(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		serial uint8
		change func(*Record)
		want   []string
		absent []string
	}{
		{name: "valid serial zero", want: []string{"Shard CRC32C OK", "Batch 42 · shard 0 (data)", "File CRC32C 12345678", "Batch prefix (serial 0): source CRC32C aabbccdd", "Cumulative BLAKE3 snapshot (not verified)", "Padding+1 1 · final batch, padding 0 bytes"}},
		{name: "non-final", change: func(r *Record) {
			binary.BigEndian.PutUint16(r.Shard.Data[glaciate.ChecksumLength+glaciate.HashLength:], 0)
		}, want: []string{"Padding+1 0 · non-final batch"}},
		{name: "padded final", change: func(r *Record) {
			binary.BigEndian.PutUint16(r.Shard.Data[glaciate.ChecksumLength+glaciate.HashLength:], 18)
		}, want: []string{"Padding+1 18 · final batch, padding 17 bytes"}},
		{name: "nonzero data has no batch prefix", serial: 2, want: []string{"Batch 42 · shard 2 (data)"}, absent: []string{"Batch prefix (serial 0):", "Padding+1"}},
		{name: "parity is not recovered data", serial: 7, want: []string{"Batch 42 · shard 7 (parity)"}, absent: []string{"recovered", "Batch prefix (serial 0):"}},
		{name: "checksum metadata is untrusted", change: func(r *Record) {
			r.Err = fmt.Errorf("decode: %w", &glaciate.ShardChecksumError{BatchSerial: 42, Actual: 0x11223344, Expected: 0x55667788})
		}, want: []string{"Checksum invalid · UNTRUSTED", "CRC32C computed 11223344 · expected 55667788", "checksum = 11223344, want 55667788", "Batch prefix (serial 0):"}},
		{name: "framing is independent", change: func(r *Record) { r.FramingWarning = true }, want: []string{"Shard CRC32C OK", "Framing warning", "markers are outside shard CRC32C"}, absent: []string{"UNTRUSTED"}},
		{name: "checksum and framing coexist", change: func(r *Record) { r.FramingWarning = true; r.Err = &glaciate.ShardChecksumError{Actual: 1, Expected: 2} }, want: []string{"UNTRUSTED", "Framing warning", "computed 00000001 · expected 00000002"}},
		{name: "incomplete", change: func(r *Record) {
			r.Raw = r.Raw[:13]
			r.Shard = glaciate.Shard{}
			r.Err = &glaciate.ShardLengthError{Actual: 13, Expected: glaciate.ShardLength}
		}, want: []string{"Incomplete record", "13/4096 raw bytes"}, absent: []string{"Shard CRC32C OK", "Batch prefix (serial 0):"}},
		{name: "incomplete with stale decoded fields", change: func(r *Record) {
			r.Raw = r.Raw[:13]
		}, want: []string{"Incomplete record"}, absent: []string{"Batch prefix (serial 0):"}},
		{name: "short I/O error", change: func(r *Record) {
			r.Raw = r.Raw[:13]
			r.Err = errors.Join(&glaciate.ShardLengthError{Actual: 13, Expected: glaciate.ShardLength}, errors.New("device disconnected"))
		}, want: []string{"I/O error · incomplete record", "device disconnected"}, absent: []string{"Shard CRC32C OK", "Batch prefix (serial 0):"}},
		{name: "I/O error", change: func(r *Record) { r.Err = errors.New("device disconnected") }, want: []string{"I/O error", "device disconnected"}, absent: []string{"Shard CRC32C OK", "Batch prefix (serial 0):"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := viewTestState()
			s.Width, s.Height, s.Details, s.Focus = 240, 80, true, "detail"
			r := viewTestRecord(0, 42, tt.serial)
			if tt.change != nil {
				tt.change(&r)
			}
			s.Records[0] = r
			plain := ansi.Strip(render(s).Content)
			for _, want := range append(tt.want, "not BLAKE3 verification", "recovery are not verified") {
				if !strings.Contains(plain, want) {
					t.Errorf("missing %q in detail:\n%s", want, plain)
				}
			}
			for _, absent := range tt.absent {
				if strings.Contains(plain, absent) {
					t.Errorf("unexpected %q in detail", absent)
				}
			}
		})
	}
}

func TestAnnotatedRawRegionOffsets(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		start int
		end   int
		label string
	}{
		{name: "prefix", start: 0, end: 4, label: "Prefix telomere"},
		{name: "data", start: 4, end: 4078, label: "Data"},
		{name: "serial", start: 4078, end: 4079, label: "Shard serial"},
		{name: "batch", start: 4079, end: 4084, label: "Batch serial (big endian)"},
		{name: "file CRC", start: 4084, end: 4088, label: "Final file CRC32C"},
		{name: "shard CRC", start: 4088, end: 4092, label: "Stored shard CRC32C"},
		{name: "suffix", start: 4092, end: 4096, label: "Suffix telomere"},
		{name: "source CRC", start: 4, end: 8, label: "Cumulative source CRC32C"},
		{name: "BLAKE3", start: 8, end: 40, label: "Cumulative BLAKE3 snapshot"},
		{name: "padding", start: 40, end: 42, label: "Padding-plus-one"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := viewTestState()
			s.Width, s.Height, s.Details = 240, 80, true
			plain := ansi.Strip(render(s).Content)
			want := fmt.Sprintf("%d..%d %s (%d bytes)", tt.start, tt.end-1, tt.label, tt.end-tt.start)
			if !strings.Contains(plain, want) {
				t.Errorf("missing raw region %q", want)
			}
		})
	}
}

func TestHexASCIIAndScroll(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		offset int
		want   string
	}{
		{name: "start", want: "+0000"},
		{name: "negative clamps", offset: -1, want: "+0000"},
		{name: "exact byte offset", offset: 17, want: "+0011"},
		{name: "serial and checksums", offset: 4078, want: "+0fee"},
		{name: "last byte", offset: 4095, want: "+0fff"},
		{name: "giant offset clamps", offset: math.MaxInt, want: "+0fff"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := viewTestState()
			s.Width, s.Height, s.Details, s.HexOffset = 80, 40, true, tt.offset
			content := render(s).Content
			if !strings.Contains(ansi.Strip(content), tt.want) {
				t.Errorf("missing hex offset %q", tt.want)
			}
			viewTestSafeTerminalText(t, content)
		})
	}
}

func TestHexLineSafetyAndAnnotations(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		raw     []byte
		offset  int
		columns int
		want    []string
	}{
		{name: "terminal sequences are bytes", raw: []byte{0x1b, '[', '3', '1', 'm', 0, 0x7f, 0xff}, columns: 8, want: []string{"1b 5b 33 31 6d 00 7f ff", "|.[31m...|", "prefix/data"}},
		{name: "printable ASCII", raw: []byte(" A~|"), columns: 4, want: []string{"20 41 7e 7c", "| A~||"}},
		{name: "short final row", raw: []byte{'A'}, columns: 4, want: []string{"41", "|A   |"}},
		{name: "out of range", raw: []byte{'A'}, offset: 1, columns: 8},
		{name: "negative", raw: []byte{'A'}, offset: -1, columns: 8},
		{name: "no columns", raw: []byte{'A'}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := renderViewHexLine(tt.raw, tt.offset, tt.columns, false)
			if len(tt.want) == 0 && got != "" {
				t.Errorf("invalid hex request returned %q", got)
			}
			for _, want := range tt.want {
				if !strings.Contains(got, want) {
					t.Errorf("hex line %q lacks %q", got, want)
				}
			}
			viewTestSafeTerminalText(t, got)
		})
	}
}

type viewTestLocalizableError struct {
	text string
	err  error
}

func (e *viewTestLocalizableError) Error() string { return "fallback diagnostic" }
func (e *viewTestLocalizableError) LocalizeWith(*i18n.Localizer) (string, error) {
	return e.text, e.err
}

func TestLocalizedViewErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, want string
		err        error
		nilLocale  bool
	}{
		{name: "structured checksum", err: fmt.Errorf("decode: %w", &glaciate.ShardChecksumError{Actual: 1, Expected: 2}), want: "suma inválida 00000001 / 00000002"},
		{name: "structured length", err: &glaciate.ShardLengthError{Actual: 3, Expected: 4096}, want: "longitud 3 / 4096"},
		{name: "custom localized text is escaped", err: &viewTestLocalizableError{text: "localized\x1b[2J"}, want: `localized\x1b[2J`},
		{name: "localization failure falls back", err: &viewTestLocalizableError{err: errors.New("missing translation")}, want: "fallback diagnostic"},
		{name: "nil localizer falls back", err: &viewTestLocalizableError{text: "localized"}, nilLocale: true, want: "fallback diagnostic"},
		{name: "plain error", err: errors.New("plain\nerror"), want: `plain\nerror`},
		{name: "nil error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			bundle := i18n.NewBundle(language.English)
			bundle.MustAddMessages(language.Spanish,
				&i18n.Message{ID: "ShardChecksumError", Other: `suma inválida {{printf "%08x" .Actual}} / {{printf "%08x" .Expected}}`},
				&i18n.Message{ID: "ShardLengthError", Other: "longitud {{.Actual}} / {{.Expected}}"})
			localizer := i18n.NewLocalizer(bundle, "es")
			if tt.nilLocale {
				localizer = nil
			}
			if got := viewErrorText(tt.err, localizer); got != tt.want {
				t.Errorf("viewErrorText() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestViewPageRangesUseInt64(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		size int64
	}{
		{name: "small partial source", size: 1_000_000},
		{name: "64-bit decimal metadata only", size: 100_000_000_000_000},
		{name: "64-bit binary metadata only", size: 100 * (1 << 40)},
		{name: "maximum integer metadata only", size: math.MaxInt64},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := viewTestState()
			s.Width, s.Height = 240, 24
			s.Records = nil
			s.Sources[0].Size = tt.size
			total := tt.size / glaciate.ShardLength
			if tt.size%glaciate.ShardLength != 0 {
				total++
			}
			capacity := layoutFor(s.Width, s.Height, false, false).Capacity()
			s.Selected = total - 1
			s.Page = Span{Start: s.Selected / capacity * capacity}
			s.Page.Count = total - s.Page.Start
			pages := total / capacity
			if total%capacity != 0 {
				pages++
			}
			plain := ansi.Strip(render(s).Content)
			for _, want := range []string{
				fmt.Sprintf("physical records %d", total),
				fmt.Sprintf("Page %d/%d", pages, pages),
				fmt.Sprintf("indices %d-%d (inclusive)", s.Page.Start, total-1),
				fmt.Sprintf("Bytes %d-%d (inclusive)", s.Page.Start*glaciate.ShardLength, tt.size-1),
				fmt.Sprintf("Physical index %d · byte %d", s.Selected, s.Selected*glaciate.ShardLength),
			} {
				if !strings.Contains(plain, want) {
					t.Errorf("missing 64-bit range %q", want)
				}
			}
		})
	}
}

func TestSourceListWindow(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		index int
		want  int
	}{
		{name: "first"},
		{name: "middle", index: 50, want: 50},
		{name: "last", index: 100, want: 100},
		{name: "negative clamps", index: math.MinInt},
		{name: "overflow clamps", index: math.MaxInt, want: 100},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := viewTestState()
			s.Sources = make([]Source, 101)
			for i := range s.Sources {
				s.Sources[i].Path = fmt.Sprintf("source-%03d.glaciate", i)
			}
			s.SourceIndex, s.Focus = tt.index, "sources"
			lines := strings.Split(ansi.Strip(render(s).Content), "\n")
			window := strings.Join(lines[2:5], "\n")
			if strings.Count(window, "/101") != 3 {
				t.Errorf("source window is not bounded to 3 entries: %q", window)
			}
			if !strings.Contains(window, fmt.Sprintf("> %d/101 source-%03d.glaciate", tt.want+1, tt.want)) {
				t.Errorf("selection not in source window: %q", window)
			}
			if !strings.Contains(window, "Sources*") {
				t.Error("source focus is not visible without color")
			}
		})
	}
}

func TestRenderStatesAndMonochrome(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		apply  func(*viewState)
		want   []string
		absent []string
	}{
		{name: "empty", apply: func(s *viewState) { s.Sources = nil; s.Records = nil }, want: []string{"No sources", "No page · empty source"}},
		{name: "discovering", apply: func(s *viewState) { s.Discovering = true; s.DiscoveryErrors = []error{errors.New("permission denied")} }, want: []string{"Discovering", "Discovery errors 1: permission denied"}},
		{name: "loading and scan", apply: func(s *viewState) { s.Loading = true; s.Scan = "valid 3, corrupt 1, incomplete 1" }, want: []string{"Loading visible records", "Scan: valid 3, corrupt 1, incomplete 1"}},
		{name: "notice", apply: func(s *viewState) { s.Notice = "source changed; refresh required" }, want: []string{"source changed; refresh required"}},
		{name: "80-column footer", apply: func(s *viewState) { s.Width = 80 }, want: []string{"q quit"}},
		{name: "jump prompt", apply: func(s *viewState) {
			s.Width = 80
			s.PromptOpen = true
			s.Prompt = "byte 123"
			s.PromptErr = errors.New("outside source")
		}, want: []string{"Jump: byte 123", "Jump error: outside source", "Esc cancel", "Ctrl-C quit"}, absent: []string{"j/k select", "q quit"}},
		{name: "monochrome legend and selected summary", want: []string{"■", "◾", "Shard CRC32C OK", "Batch 42", "shard 0", "checksum invalid", "neutral = unread"}},
		{name: "help overlay", apply: func(s *viewState) { s.Help = true }, want: []string{"Help", "Ctrl-C", "UNTRUSTED", "framing warnings are independent"}},
		{name: "narrow detail overlay", apply: func(s *viewState) { s.Width = 80; s.Details = true }, want: []string{"Details", "Hex +0x0000"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := viewTestState()
			s.Width, s.Height = 240, 80
			if tt.apply != nil {
				tt.apply(&s)
			}
			v := render(s)
			if !v.AltScreen {
				t.Error("inspector should request the alternate screen")
			}
			plain := ansi.Strip(v.Content)
			for _, want := range tt.want {
				if !strings.Contains(plain, want) {
					t.Errorf("missing %q after removing all color", want)
				}
			}
			for _, absent := range tt.absent {
				if strings.Contains(plain, absent) {
					t.Errorf("unexpected inactive help %q", absent)
				}
			}
		})
	}
}

func TestRenderBounds(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		width, height int
		details, help bool
	}{
		{name: "zero"},
		{name: "negative", width: math.MinInt, height: math.MinInt},
		{name: "single cell", width: 1, height: 1},
		{name: "two cells", width: 2, height: 24},
		{name: "short", width: 80, height: 8},
		{name: "narrow", width: 19, height: 24},
		{name: "narrow detail", width: 19, height: 24, details: true},
		{name: "narrow help", width: 19, height: 24, help: true},
		{name: "normal", width: 80, height: 24},
		{name: "wide detail", width: 100, height: 24, details: true},
		{name: "maximum dimensions", width: math.MaxInt, height: math.MaxInt},
		{name: "maximum detail", width: math.MaxInt, height: math.MaxInt, details: true},
		{name: "maximum help", width: math.MaxInt, height: math.MaxInt, help: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := viewTestState()
			s.Width, s.Height, s.Details, s.Help = tt.width, tt.height, tt.details, tt.help
			s.Sources[0].Path = "資料/🌲-" + strings.Repeat("界", 1024) + ".glaciate"
			s.Sources[0].Size = 1_000_000
			s.Page = Span{Count: math.MaxInt64}
			s.HexOffset = math.MaxInt
			content := render(s).Content
			if len(content) > 1_000_000 {
				t.Fatalf("rendered %d bytes, exceeding output bound", len(content))
			}
			width := min(240, max(0, tt.width))
			height := min(80, max(0, tt.height))
			if width == 0 || height == 0 {
				if content != "" {
					t.Errorf("zero-size viewport rendered %q", content)
				}
				return
			}
			lines := strings.Split(content, "\n")
			if len(lines) != height {
				t.Errorf("rendered height %d, want %d", len(lines), height)
			}
			for i, line := range lines {
				if got := ansi.StringWidth(line); got != width {
					t.Errorf("line %d has terminal width %d, want %d", i, got, width)
				}
			}
			viewTestSafeTerminalText(t, content)
		})
	}
}

func TestRenderIsPureAndDoesNotRevalidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		details, help bool
	}{
		{name: "grid"},
		{name: "details", details: true},
		{name: "help", help: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := viewTestState()
			s.Width, s.Height, s.Details, s.Help = 240, 80, tt.details, tt.help
			r := s.Records[0]
			// Only the reader owns validation. Even a stale verdict must not cause
			// View to recompute CRCs or mutate cached bytes/diagnostics.
			r.Raw[rawDataStart] ^= 0xff
			s.Records[0] = r
			stateBefore := s
			stateBefore.Sources = append([]Source(nil), s.Sources...)
			r.Raw = bytes.Clone(r.Raw)
			r.Shard.Data = bytes.Clone(r.Shard.Data)
			stateBefore.Records = map[int64]Record{0: r}
			first := render(s).Content
			second := render(s).Content
			if first != second {
				t.Error("identical view state did not render deterministically")
			}
			if !reflect.DeepEqual(s, stateBefore) {
				t.Error("render mutated parent state")
			}
			if !tt.help && !strings.Contains(ansi.Strip(first), "Shard CRC32C OK") {
				t.Error("render did not preserve the reader's validation verdict")
			}
		})
	}
}
