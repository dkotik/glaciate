package tui

import (
	"encoding/binary"
	"errors"
	"fmt"
	"image/color"
	"math"
	"path/filepath"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/dkotik/glaciate"
	"github.com/nicksnyder/go-i18n/v2/i18n"
)

const (
	maxDisplayWidth  = 240
	maxDisplayHeight = 80
	headerRows       = 5
	footerRows       = 3
	gridHeadingRows  = 6
	gridLegendRows   = 2
	wideDetailsWidth = 100
	maxViewTextBytes = 4 * maxDisplayWidth

	checksumInvalidColor = "#d65d3a"

	rawDataStart        = glaciate.ShardTelomeresLength
	rawShardSerialStart = rawDataStart + glaciate.ShardDataLength
	rawBatchSerialStart = rawShardSerialStart + glaciate.ShardSerialInBatchEncodedLength
	rawFileCRCStart     = rawBatchSerialStart + glaciate.ShardBatchSerialEncodedLength
	rawShardCRCStart    = rawFileCRCStart + glaciate.ChecksumLength
	rawSuffixStart      = rawShardCRCStart + glaciate.ChecksumLength
)

// viewState is an immutable rendering snapshot. The parent owns selection,
// loading, validation, and byte-based hex scrolling; rendering performs no I/O.
type viewState struct {
	Width, Height   int
	Sources         []Source
	SourceIndex     int
	Discovering     bool
	DiscoveryErrors []error
	Selected        int64
	Page            Span
	Records         map[int64]Record
	Loading         bool
	Err             error
	Focus           string
	Details, Help   bool
	HexOffset       int
	Prompt          string
	PromptOpen      bool
	PromptErr       error
	Notice          string
	Scan            string
	Dark            bool
	Localizer       *i18n.Localizer
}

type layout struct {
	GridColumns, GridRows int
	DetailWidth           int
	BodyHeight            int
}

func (l layout) Capacity() int64 {
	return int64(max(0, l.GridColumns)) * int64(max(0, l.GridRows))
}

// Dimensions are capped before any allocation, including multiplication. Both
// the parent and render must use this layout so no offscreen slots are loaded.
func layoutFor(width, height int, details, help bool) layout {
	width, height = displaySize(width, height)
	l := layout{BodyHeight: max(0, height-headerRows-footerRows)}
	if help {
		return l
	}
	gridWidth := width
	if details {
		if width < wideDetailsWidth {
			l.DetailWidth = width
			return l
		}
		l.DetailWidth = min(90, max(60, width/2))
		gridWidth -= l.DetailWidth + 1 // The separator occupies a real terminal cell.
	}
	l.GridColumns = gridWidth / gridCellWidth()
	l.GridRows = max(0, l.BodyHeight-gridHeadingRows-gridLegendRows)
	return l
}

func displaySize(width, height int) (int, int) {
	return min(maxDisplayWidth, max(0, width)), min(maxDisplayHeight, max(0, height))
}

func gridCellWidth() int {
	return max(ansi.StringWidth("◾"), ansi.StringWidth("■")) + 1
}

// batchColor depends only on encoded identity and the background, never on the
// visible page or physical order. The square-root ramp gives early serials
// distinguishable, gradual tones without wrapping for larger parity serials.
func batchColor(batch uint64, serial uint8, dark bool) color.Color {
	family := (batch ^ batch>>7 ^ batch>>17 ^ batch>>32) % 5
	darkBases := [...]color.RGBA{
		{R: 40, G: 153, B: 77, A: 255},
		{R: 25, G: 153, B: 110, A: 255},
		{R: 80, G: 150, B: 46, A: 255},
		{R: 31, G: 151, B: 130, A: 255},
		{R: 60, G: 156, B: 96, A: 255},
	}
	lightBases := [...]color.RGBA{
		{R: 23, G: 95, B: 44, A: 255},
		{R: 10, G: 96, B: 62, A: 255},
		{R: 49, G: 91, B: 24, A: 255},
		{R: 13, G: 94, B: 79, A: 255},
		{R: 35, G: 96, B: 57, A: 255},
	}
	base := lightBases[family]
	ramp := math.Sqrt(float64(serial) / 255)
	if dark {
		base = darkBases[family]
		base.R += uint8(90 * ramp)
		base.G += uint8(65 * ramp)
		base.B += uint8(80 * ramp)
	} else {
		base.R += uint8(16 * ramp)
		base.G += uint8(30 * ramp)
		base.B += uint8(16 * ramp)
	}
	return base
}

type viewStyles struct {
	heading, muted, failure lipgloss.Style
	dark                    bool
}

func stylesFor(dark bool) viewStyles {
	accent, neutral := "#216851", "#536159"
	if dark {
		accent, neutral = "#9bdab9", "#a1ada5"
	}
	return viewStyles{
		heading: lipgloss.NewStyle().Foreground(lipgloss.Color(accent)).Bold(true),
		muted:   lipgloss.NewStyle().Foreground(lipgloss.Color(neutral)),
		failure: lipgloss.NewStyle().Foreground(lipgloss.Color(checksumInvalidColor)),
		dark:    dark,
	}
}

func render(s viewState) tea.View {
	width, height := displaySize(s.Width, s.Height)
	v := tea.NewView("")
	v.AltScreen = true
	if width == 0 || height == 0 {
		return v
	}
	styles := stylesFor(s.Dark)
	lines := make([]string, height)
	if height <= headerRows+footerRows {
		lines[0] = "Terminal too small; resize to inspect shards."
	} else {
		copy(lines, renderHeader(s, styles))
		l := layoutFor(width, height, s.Details, s.Help)
		var body []string
		switch {
		case s.Help:
			body = renderHelp(width, l.BodyHeight, styles)
		case s.Details && width < wideDetailsWidth:
			body = renderDetail(s, width, l.BodyHeight, styles)
		default:
			gridWidth := width
			if l.DetailWidth > 0 {
				gridWidth -= l.DetailWidth + 1
			}
			body = renderGrid(s, l, gridWidth, styles)
			if l.DetailWidth > 0 {
				detail := renderDetail(s, l.DetailWidth, l.BodyHeight, styles)
				for i := range body {
					body[i] = fitViewLine(body[i], gridWidth) + styles.muted.Render("│") + fitViewLine(detail[i], l.DetailWidth)
				}
			}
		}
		copy(lines[headerRows:], body)
		copy(lines[height-footerRows:], renderFooter(s, styles))
	}
	for i := range lines {
		lines[i] = fitViewLine(lines[i], width)
	}
	v.SetContent(strings.Join(lines, "\n"))
	return v
}

func currentSource(s viewState) (Source, int, bool) {
	if len(s.Sources) == 0 {
		return Source{}, 0, false
	}
	index := max(0, min(s.SourceIndex, len(s.Sources)-1))
	return s.Sources[index], index, true
}

func renderHeader(s viewState, styles viewStyles) []string {
	lines := make([]string, headerRows)
	source, index, ok := currentSource(s)
	lines[0] = styles.heading.Render("Glaciate · read-only shard inspector")
	if !ok {
		lines[1] = "No sources. Supply regular shard files to inspect."
		if s.Discovering {
			lines[2] = "Discovering sources…"
		}
		return lines
	}
	lines[0] = styles.heading.Render("Glaciate") + " · " + safeViewText(source.Path)
	size := max(int64(0), source.Size)
	lines[1] = fmt.Sprintf("Size %d bytes · physical records %d (%d full) · trailing %d bytes",
		size, RecordCount(size), size/glaciate.ShardLength, size%glaciate.ShardLength)
	start := max(0, min(index-1, len(s.Sources)-3))
	for row := 0; row < min(3, len(s.Sources)); row++ {
		i := start + row
		label, marker := "        ", " "
		if row == 0 {
			label = "Sources "
			if s.Focus == "sources" {
				label = "Sources*"
			}
		}
		if i == index {
			marker = ">"
		}
		lines[row+2] = fmt.Sprintf("%s %s %d/%d %s", label, marker, i+1, len(s.Sources), safeViewText(filepath.Base(s.Sources[i].Path)))
	}
	return lines
}

type shardViewStatus uint8

const (
	shardUnread shardViewStatus = iota
	shardUnvalidated
	shardValid
	shardChecksumInvalid
	shardIncomplete
	shardIncompleteReadError
	shardReadError
)

func recordViewStatus(record Record, loaded bool) shardViewStatus {
	if !loaded {
		return shardUnread
	}
	var checksumErr *glaciate.ShardChecksumError
	var lengthErr *glaciate.ShardLengthError
	switch {
	case errors.As(record.Err, &checksumErr):
		return shardChecksumInvalid
	case errors.As(record.Err, &lengthErr):
		if hasViewReadError(record.Err) {
			return shardIncompleteReadError
		}
		return shardIncomplete
	case record.Err != nil:
		return shardReadError
	case len(record.Raw) == glaciate.ShardLength:
		return shardValid
	case len(record.Raw) > 0 && len(record.Raw) < glaciate.ShardLength:
		return shardIncomplete
	default:
		return shardUnvalidated
	}
}

// A metadata-described partial tail has only a length error. A failed read
// retains that validation error and joins a separate I/O cause.
func hasViewReadError(err error) bool {
	switch cause := err.(type) {
	case nil, *glaciate.ShardLengthError, *glaciate.ShardChecksumError:
		return false
	case interface{ Unwrap() []error }:
		for _, child := range cause.Unwrap() {
			if hasViewReadError(child) {
				return true
			}
		}
		return false
	case interface{ Unwrap() error }:
		if child := cause.Unwrap(); child != nil {
			return hasViewReadError(child)
		}
	}
	return true
}

func (status shardViewStatus) String() string {
	switch status {
	case shardValid:
		return "Shard CRC32C OK"
	case shardChecksumInvalid:
		return "Checksum invalid · UNTRUSTED"
	case shardIncomplete:
		return "Incomplete record"
	case shardIncompleteReadError:
		return "I/O error · incomplete record"
	case shardReadError:
		return "I/O error"
	case shardUnvalidated:
		return "Unvalidated"
	default:
		return "Unread / not loaded"
	}
}

func shardViewCell(record Record, loaded, selected bool, styles viewStyles) string {
	style := styles.muted
	switch recordViewStatus(record, loaded) {
	case shardValid:
		style = lipgloss.NewStyle().Foreground(batchColor(record.Shard.BatchSerial, record.Shard.ShardSerial, styles.dark))
	case shardChecksumInvalid:
		style = styles.failure
	}
	glyph := "◾"
	if selected {
		glyph = "■"
	}
	return style.Render(glyph) + strings.Repeat(" ", gridCellWidth()-ansi.StringWidth(glyph))
}

func visibleViewPage(s viewState, capacity int64) Span {
	source, _, ok := currentSource(s)
	if !ok || capacity <= 0 {
		return Span{}
	}
	page := clampSpan(s.Page, RecordCount(source.Size))
	page.Count = min(page.Count, capacity)
	return page
}

func viewPageLabels(s viewState, capacity int64) (string, string) {
	source, _, ok := currentSource(s)
	if !ok || RecordCount(source.Size) == 0 {
		return "No page · empty source", "No physical index or byte range"
	}
	page := visibleViewPage(s, capacity)
	if page.Count == 0 {
		return "No visible page", "No physical index or byte range"
	}
	total := RecordCount(source.Size)
	pages := total / capacity
	if total%capacity != 0 {
		pages++
	}
	last := page.Start + page.Count - 1
	lastByteStart := last * glaciate.ShardLength
	// Unlike (last+1)*ShardLength, this remains safe for a partial tail at MaxInt64.
	lastByte := lastByteStart + min(int64(glaciate.ShardLength), source.Size-lastByteStart) - 1
	return fmt.Sprintf("Page %d/%d · indices %d-%d (inclusive)", page.Start/capacity+1, pages, page.Start, last),
		fmt.Sprintf("Bytes %d-%d (inclusive)", page.Start*glaciate.ShardLength, lastByte)
}

func viewPhysicalPosition(s viewState) string {
	source, _, ok := currentSource(s)
	if !ok || s.Selected < 0 || s.Selected >= RecordCount(source.Size) {
		return fmt.Sprintf("Physical index %d · outside source", s.Selected)
	}
	return fmt.Sprintf("Physical index %d · byte %d", s.Selected, s.Selected*glaciate.ShardLength)
}

func shardViewRole(serial uint8) string {
	if serial >= glaciate.BatchQuorum {
		return "parity"
	}
	return "data"
}

func renderGrid(s viewState, l layout, width int, styles viewStyles) []string {
	lines := make([]string, l.BodyHeight)
	if l.Capacity() == 0 {
		if len(lines) > 0 {
			lines[0] = "Terminal too small for shard grid; resize or open details."
		}
		return lines
	}
	title := "Grid · physical file order"
	if s.Focus == "grid" {
		title = "Grid* · physical file order"
	}
	lines[0] = styles.heading.Render(title)
	record, loaded := s.Records[s.Selected]
	status := recordViewStatus(record, loaded)
	lines[1] = status.String() + " · " + viewPhysicalPosition(s)
	lines[2] = "Batch/shard metadata unavailable until a complete record is loaded."
	if status == shardValid || status == shardChecksumInvalid {
		prefix := ""
		if status == shardChecksumInvalid {
			prefix = "UNTRUSTED · "
		}
		lines[2] = fmt.Sprintf("%sBatch %d · shard %d (%s) · file CRC32C %08x", prefix,
			record.Shard.BatchSerial, record.Shard.ShardSerial, shardViewRole(record.Shard.ShardSerial), record.Shard.FileChecksum)
	}
	lines[3] = "Shard-body CRC only; no whole-file verification."
	if record.Err != nil {
		lines[3] = viewErrorText(record.Err, s.Localizer)
	}
	if record.FramingWarning {
		lines[3] = "Framing warning (markers outside CRC) · " + lines[3]
	}
	lines[4], lines[5] = viewPageLabels(s, l.Capacity())
	page := visibleViewPage(s, l.Capacity())
	for row := 0; row < l.GridRows; row++ {
		var line strings.Builder
		for column := 0; column < l.GridColumns; column++ {
			slot := int64(row)*int64(l.GridColumns) + int64(column)
			if slot >= page.Count {
				break
			}
			index := page.Start + slot
			record, loaded := s.Records[index]
			line.WriteString(shardViewCell(record, loaded, index == s.Selected, styles))
		}
		lines[gridHeadingRows+row] = line.String()
	}
	lines[len(lines)-2] = "■ selection · ◾ other · " + lipgloss.NewStyle().Foreground(batchColor(0, 0, s.Dark)).Render("green = batch/serial gradient")
	lines[len(lines)-1] = styles.failure.Render("checksum invalid") + " · neutral = unread / incomplete / I/O"
	return lines
}

type viewRawRegion struct {
	start, end  int // Half-open, relative to the raw record, including telomeres.
	name, short string
}

func shardViewRegions() [7]viewRawRegion {
	return [...]viewRawRegion{
		{0, rawDataStart, "Prefix telomere", "prefix"},
		{rawDataStart, rawShardSerialStart, "Data", "data"},
		{rawShardSerialStart, rawBatchSerialStart, "Shard serial", "serial"},
		{rawBatchSerialStart, rawFileCRCStart, "Batch serial (big endian)", "batch BE"},
		{rawFileCRCStart, rawShardCRCStart, "Final file CRC32C", "file CRC"},
		{rawShardCRCStart, rawSuffixStart, "Stored shard CRC32C", "shard CRC"},
		{rawSuffixStart, glaciate.ShardLength, "Suffix telomere", "suffix"},
	}
}

func batchViewRegions() [3]viewRawRegion {
	return [...]viewRawRegion{
		{rawDataStart, rawDataStart + glaciate.ChecksumLength, "Cumulative source CRC32C", "source CRC"},
		{rawDataStart + glaciate.ChecksumLength, rawDataStart + glaciate.ChecksumLength + glaciate.HashLength, "Cumulative BLAKE3 snapshot", "BLAKE3"},
		{rawDataStart + glaciate.ChecksumLength + glaciate.HashLength, rawDataStart + glaciate.BatchPrefixLength, "Padding-plus-one", "pad+1"},
	}
}

func hasViewBatchPrefix(record Record) bool {
	if len(record.Raw) != glaciate.ShardLength || record.Shard.ShardSerial != 0 || len(record.Shard.Data) < glaciate.BatchPrefixLength {
		return false
	}
	status := recordViewStatus(record, true)
	return status == shardValid || status == shardChecksumInvalid
}

func detailViewMetadata(s viewState, styles viewStyles) []string {
	title := "Details · raw hex / ASCII"
	if s.Focus == "detail" {
		title = "Details* · raw hex / ASCII"
	}
	record, loaded := s.Records[s.Selected]
	status := recordViewStatus(record, loaded)
	lines := []string{
		styles.heading.Render(title),
		fmt.Sprintf("%s · %d/%d raw bytes", status, len(record.Raw), glaciate.ShardLength),
		viewPhysicalPosition(s),
	}
	if status == shardValid || status == shardChecksumInvalid {
		lines = append(lines,
			fmt.Sprintf("Batch %d · shard %d (%s)", record.Shard.BatchSerial, record.Shard.ShardSerial, shardViewRole(record.Shard.ShardSerial)),
			fmt.Sprintf("File CRC32C %08x · stored shard CRC32C %08x", record.Shard.FileChecksum, record.Shard.Checksum))
	}
	var checksumErr *glaciate.ShardChecksumError
	if errors.As(record.Err, &checksumErr) {
		lines = append(lines, fmt.Sprintf("CRC32C computed %08x · expected %08x", checksumErr.Actual, checksumErr.Expected))
	}
	if record.Err != nil {
		lines = append(lines, "Error: "+viewErrorText(record.Err, s.Localizer))
	}
	if record.FramingWarning {
		lines = append(lines, "Framing warning: unexpected prefix/suffix; markers are outside shard CRC32C.")
	}
	if hasViewBatchPrefix(record) {
		data := record.Shard.Data
		padding := binary.BigEndian.Uint16(data[glaciate.ChecksumLength+glaciate.HashLength : glaciate.BatchPrefixLength])
		lines = append(lines,
			fmt.Sprintf("Batch prefix (serial 0): source CRC32C %08x", binary.BigEndian.Uint32(data[:glaciate.ChecksumLength])),
			"Cumulative BLAKE3 snapshot (not verified):",
			fmt.Sprintf("%x", data[glaciate.ChecksumLength:glaciate.ChecksumLength+glaciate.HashLength]))
		if padding == 0 {
			lines = append(lines, "Padding+1 0 · non-final batch")
		} else {
			lines = append(lines, fmt.Sprintf("Padding+1 %d · final batch, padding %d bytes", padding, padding-1))
		}
	}
	lines = append(lines,
		"Shard CRC32C checks the body, not markers or its stored CRC.",
		"File CRC32C is not BLAKE3 verification; batch completeness and recovery are not verified.",
		"Raw regions · inclusive record-relative byte offsets:")
	for _, region := range shardViewRegions() {
		lines = append(lines, fmt.Sprintf("%d..%d %s (%d bytes)", region.start, region.end-1, region.name, region.end-region.start))
	}
	if hasViewBatchPrefix(record) {
		for _, region := range batchViewRegions() {
			lines = append(lines, fmt.Sprintf("%d..%d %s (%d bytes)", region.start, region.end-1, region.name, region.end-region.start))
		}
	}
	return lines
}

func renderDetail(s viewState, width, height int, styles viewStyles) []string {
	lines := make([]string, height)
	if height == 0 {
		return lines
	}
	// Leave a useful hex viewport even when the metadata needs a taller window.
	metadataRows := max(0, height-max(1, height/3)-1)
	metadata := wrapViewLines(detailViewMetadata(s, styles), width)
	copy(lines[:metadataRows], metadata)
	if len(metadata) > metadataRows && metadataRows > 0 {
		lines[metadataRows-1] = styles.muted.Render("… resize for all metadata; hex scrolls below")
	}
	record := s.Records[s.Selected]
	raw := record.Raw[:min(len(record.Raw), glaciate.ShardLength)]
	if len(raw) == 0 {
		lines[metadataRows] = "Hex: no bytes loaded"
		return lines
	}
	columns, _ := hexViewport(width, height)
	start := max(0, min(s.HexOffset, len(raw)-1))
	end := min(len(raw), start+(height-metadataRows-1)*columns)
	lines[metadataRows] = styles.heading.Render(fmt.Sprintf("Hex +0x%04x · bytes %d..%d of %d · detail focus scrolls", start, start, max(start, end-1), len(raw)))
	for row, offset := metadataRows+1, start; row < height && offset < len(raw); row, offset = row+1, offset+columns {
		lines[row] = renderViewHexLine(raw, offset, columns, hasViewBatchPrefix(record))
	}
	return lines
}

// hexViewport is shared with keyboard navigation so a scroll step matches a
// displayed hex row even in narrow terminals or partial records.
func hexViewport(width, height int) (columns, rows int) {
	columns = 16
	for columns > 1 && 11+4*columns+12 > width {
		columns /= 2
	}
	metadataRows := max(0, height-max(1, height/3)-1)
	return columns, max(0, height-metadataRows-1)
}

func renderViewHexLine(raw []byte, offset, columns int, batchPrefix bool) string {
	if offset < 0 || offset >= len(raw) || columns <= 0 {
		return ""
	}
	columns = min(16, columns)
	end := offset + min(columns, len(raw)-offset)
	var hex, ascii strings.Builder
	for _, b := range raw[offset:end] {
		if hex.Len() > 0 {
			hex.WriteByte(' ')
		}
		fmt.Fprintf(&hex, "%02x", b)
		if b >= ' ' && b <= '~' {
			ascii.WriteByte(b)
		} else {
			ascii.WriteByte('.')
		}
	}
	var regions []string
	for _, region := range shardViewRegions() {
		if offset < region.end && end > region.start {
			regions = append(regions, region.short)
		}
	}
	if batchPrefix {
		for _, region := range batchViewRegions() {
			if offset < region.end && end > region.start {
				regions = append(regions, region.short)
			}
		}
	}
	return fmt.Sprintf("+%04x  %-*s  |%-*s| %s", offset, columns*3-1, hex.String(), columns, ascii.String(), strings.Join(regions, "/"))
}

func renderFooter(s viewState, styles viewStyles) []string {
	var status []string
	if s.PromptOpen && s.PromptErr != nil {
		status = append(status, "Jump error: "+viewErrorText(s.PromptErr, s.Localizer))
	}
	if s.Err != nil {
		status = append(status, "Error: "+viewErrorText(s.Err, s.Localizer))
	}
	if len(s.DiscoveryErrors) > 0 {
		status = append(status, fmt.Sprintf("Discovery errors %d: %s", len(s.DiscoveryErrors), viewErrorText(s.DiscoveryErrors[0], s.Localizer)))
	}
	if s.Discovering {
		status = append(status, "Discovering…")
	}
	if s.Loading {
		status = append(status, "Loading visible records…")
	}
	if s.Scan != "" {
		status = append(status, "Scan: "+safeViewText(s.Scan))
	}
	if len(status) == 0 {
		status = append(status, "Ready · read-only")
	}
	notice := "Physical indexes follow file order, not logical batch order."
	if s.Notice != "" {
		notice = safeViewText(s.Notice)
	}
	if s.PromptOpen {
		notice = "Jump: " + safeViewText(s.Prompt) + " · Enter apply / Esc cancel"
	}
	help := shortHelp()
	switch {
	case s.PromptOpen:
		help = "Enter apply · Esc cancel · Ctrl-C quit"
	case s.Help:
		help = "? / Esc close help · q quit · Ctrl-C cancel"
	case s.Details && s.Focus == "detail":
		help = "↑/↓ scroll bytes · PgUp/PgDn scroll · Tab focus · Esc close · ? help · q quit"
	}
	return []string{strings.Join(status, " · "), notice, styles.muted.Render(help)}
}

func renderHelp(width, height int, styles viewStyles) []string {
	content := []string{styles.heading.Render("Help · ? or Esc closes help")}
	content = append(content, keyHelpLines()...)
	content = append(content,
		"■ selection · ◾ other · green = deterministic batch/serial gradient.",
		"Checksum invalid = one orangish-red tone; decoded metadata is UNTRUSTED.",
		"Neutral = unread, unvalidated, incomplete, or I/O error; read the status.",
		"Shard CRC32C OK is not whole-file BLAKE3 or recovery verification.",
		"Prefix/suffix framing warnings are independent of the shard-body CRC32C.",
	)
	lines := make([]string, height)
	copy(lines, wrapViewLines(content, width))
	return lines
}

func wrapViewLines(lines []string, width int) []string {
	if width <= 0 {
		return nil
	}
	var wrapped []string
	for _, line := range lines {
		wrapped = append(wrapped, strings.Split(ansi.Hardwrap(line, width, true), "\n")...)
	}
	return wrapped
}

func fitViewLine(line string, width int) string {
	if width <= 0 {
		return ""
	}
	line = ansi.Truncate(line, width, "…")
	return line + strings.Repeat(" ", max(0, width-ansi.StringWidth(line)))
}

type viewLocalizableError interface {
	LocalizeWith(*i18n.Localizer) (string, error)
}

func viewErrorText(err error, localizer *i18n.Localizer) string {
	if err == nil {
		return ""
	}
	if localizer != nil {
		var localized viewLocalizableError
		if errors.As(err, &localized) {
			if text, localizeErr := localized.LocalizeWith(localizer); localizeErr == nil && text != "" {
				return safeViewText(text)
			}
		}
	}
	return safeViewText(err.Error())
}

// Escape rather than merely stripping ANSI, so malicious names stay identifiable.
// Bound work on arbitrary paths/diagnostics before width measurement or wrapping.
func safeViewText(text string) string {
	var out strings.Builder
	for len(text) > 0 {
		r, size := utf8.DecodeRuneInString(text)
		piece := text[:size]
		if r == utf8.RuneError && size == 1 {
			piece = fmt.Sprintf("\\x%02x", text[0])
		} else if !unicode.IsPrint(r) {
			quoted := strconv.QuoteRune(r)
			piece = quoted[1 : len(quoted)-1]
		}
		if out.Len()+len(piece) > maxViewTextBytes {
			out.WriteRune('…')
			break
		}
		out.WriteString(piece)
		text = text[size:]
	}
	return out.String()
}
