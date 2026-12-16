package tui

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	tea "charm.land/bubbletea/v2"
	"github.com/dkotik/glaciate"
)

const modelTestMaxSize = 1_000_000

type modelTestLoad struct {
	ctx    context.Context
	source Source
	spans  []Span
}

type modelTestScan struct {
	source Source
	span   Span
}

type modelTestIO struct {
	discoveries int
	opens       []string
	loads       []modelTestLoad
	scans       []modelTestScan
}

func modelTestSource(t *testing.T, path string, size int64) Source {
	t.Helper()
	if size < 0 || size > modelTestMaxSize {
		t.Fatalf("source size %d exceeds small-fixture bounds", size)
	}
	return Source{Path: path, Size: size}
}

func modelTestRecords(t *testing.T, source Source, spans []Span) []Record {
	t.Helper()
	if source.Size < 0 || source.Size > modelTestMaxSize {
		t.Fatalf("load source size %d exceeds small-fixture bounds", source.Size)
	}
	var records []Record
	for _, span := range spans {
		if span.Start < 0 || span.Count <= 0 || span.Start > RecordCount(source.Size)-span.Count {
			t.Fatalf("load span %+v is outside a %d-byte source", span, source.Size)
		}
		for index := span.Start; index < span.Start+span.Count; index++ {
			record := viewTestRecord(index, 42, uint8(index))
			if available := int(min(int64(glaciate.ShardLength), source.Size-record.Offset)); available < glaciate.ShardLength {
				record.Raw = record.Raw[:available:available]
				record.Shard = glaciate.Shard{}
				record.Err = &glaciate.ShardLengthError{Actual: available, Expected: glaciate.ShardLength}
			}
			records = append(records, record)
		}
	}
	return records
}

func modelTestNew(t *testing.T, sources ...Source) (*Model, *modelTestIO) {
	t.Helper()
	paths := make([]string, len(sources))
	for i, source := range sources {
		if source.Size < 0 || source.Size > modelTestMaxSize {
			t.Fatalf("source size %d exceeds small-fixture bounds", source.Size)
		}
		paths[i] = source.Path
	}
	m := NewModel(t.Context(), paths)
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Errorf("Close() = %v", err)
		}
	})
	calls := &modelTestIO{}
	m.io = operations{
		discover: func(ctx context.Context, got []string) ([]Source, []error) {
			calls.discoveries++
			if !slices.Equal(got, paths) {
				t.Errorf("discover paths = %v, want %v", got, paths)
			}
			return slices.Clone(sources), nil
		},
		open: func(ctx context.Context, path string) (Source, error) {
			calls.opens = append(calls.opens, path)
			for _, source := range sources {
				if source.Path == path {
					return source, ctx.Err()
				}
			}
			return Source{}, fmt.Errorf("unexpected open of %q", path)
		},
		load: func(ctx context.Context, source Source, spans []Span) ([]Record, error) {
			calls.loads = append(calls.loads, modelTestLoad{ctx: ctx, source: source, spans: slices.Clone(spans)})
			return modelTestRecords(t, source, spans), nil
		},
		scan: func(ctx context.Context, source Source, span Span) (ScanCounts, error) {
			calls.scans = append(calls.scans, modelTestScan{source: source, span: span})
			if source.Size < 0 || source.Size > modelTestMaxSize || span.Start < 0 || span.Count < 0 || span.Count > 128 || span.Start > RecordCount(source.Size)-span.Count {
				t.Fatalf("scan %+v of %d-byte source exceeds test bounds", span, source.Size)
			}
			return ScanCounts{Valid: span.Count, Bytes: min(span.Count*glaciate.ShardLength, source.Size-span.Start*glaciate.ShardLength)}, ctx.Err()
		},
	}
	return m, calls
}

func modelTestUpdate(t *testing.T, m *Model, message tea.Msg) tea.Cmd {
	t.Helper()
	got, command := m.Update(message)
	if got != m {
		t.Fatalf("Update(%T) returned a different model", message)
	}
	return command
}

func modelTestKey(code rune) tea.KeyPressMsg {
	return tea.KeyPressMsg(tea.Key{Code: code})
}

func modelTestText(text string) tea.KeyPressMsg {
	code, _ := utf8.DecodeRuneInString(text)
	return tea.KeyPressMsg(tea.Key{Code: code, Text: text})
}

func modelTestMessages(command tea.Cmd) []tea.Msg {
	if command == nil {
		return nil
	}
	message := command()
	if batch, ok := message.(tea.BatchMsg); ok {
		var messages []tea.Msg
		for _, child := range batch {
			messages = append(messages, modelTestMessages(child)...)
		}
		return messages
	}
	if message == nil {
		return nil
	}
	return []tea.Msg{message}
}

func modelTestDiscovery(t *testing.T, command tea.Cmd) discoveredMsg {
	t.Helper()
	var discoveries []discoveredMsg
	for _, message := range modelTestMessages(command) {
		if msg, ok := message.(discoveredMsg); ok {
			discoveries = append(discoveries, msg)
		}
	}
	if len(discoveries) != 1 {
		t.Fatalf("Init emitted %d discovery messages, want one", len(discoveries))
	}
	return discoveries[0]
}

func modelTestPageMessage(t *testing.T, message tea.Msg) pageLoadedMsg {
	t.Helper()
	msg, ok := message.(pageLoadedMsg)
	if !ok {
		t.Fatalf("command returned %T, want pageLoadedMsg", message)
	}
	return msg
}

func modelTestRunPage(t *testing.T, command tea.Cmd) pageLoadedMsg {
	t.Helper()
	if command == nil {
		t.Fatal("missing page-load command")
	}
	return modelTestPageMessage(t, command())
}

func modelTestRunScan(t *testing.T, command tea.Cmd) scanLoadedMsg {
	t.Helper()
	if command == nil {
		t.Fatal("missing scan command")
	}
	message := command()
	msg, ok := message.(scanLoadedMsg)
	if !ok {
		t.Fatalf("command returned %T, want scanLoadedMsg", message)
	}
	return msg
}

func modelTestReady(t *testing.T, sources []Source, selected int64, width, height int) (*Model, *modelTestIO) {
	t.Helper()
	m, calls := modelTestNew(t, sources...)
	m.selected = selected
	if command := modelTestUpdate(t, m, tea.WindowSizeMsg{Width: width, Height: height}); command != nil {
		t.Fatal("window-size update loaded a page before discovery")
	}
	command := modelTestUpdate(t, m, discoveredMsg{sources: slices.Clone(sources)})
	if command != nil {
		msg := modelTestRunPage(t, command)
		if msg.err != nil {
			t.Fatal(msg.err)
		}
		if next := modelTestUpdate(t, m, msg); next != nil {
			t.Fatal("fully loaded initial page emitted more work")
		}
	}
	return m, calls
}

func modelTestCacheSource(t *testing.T, m *Model) {
	t.Helper()
	source, ok := m.source()
	if !ok || source.Size == 0 {
		return
	}
	for _, record := range modelTestRecords(t, source, []Span{{Count: RecordCount(source.Size)}}) {
		m.cache.put(record)
	}
	if command := modelTestUpdate(t, m, nil); command != nil {
		t.Fatal("fully cached source emitted work")
	}
}

func modelTestIndexes(span Span) []int64 {
	var indexes []int64
	for i := int64(0); i < span.Count; i++ {
		indexes = append(indexes, span.Start+i)
	}
	return indexes
}

func modelTestAssertVisible(t *testing.T, m *Model, want []int64) {
	t.Helper()
	got := make([]int64, 0, len(m.visible))
	for index, record := range m.visible {
		got = append(got, index)
		if record.Index != index || record.Offset != index*glaciate.ShardLength {
			t.Errorf("visible slot %d has index %d and byte offset %d", index, record.Index, record.Offset)
		}
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("visible indexes = %v, want %v", got, want)
	}
}

func modelTestAssertLoad(t *testing.T, got modelTestLoad, source Source, spans []Span) {
	t.Helper()
	if got.source.Path != source.Path || got.source.Size != source.Size || !got.source.ModTime.Equal(source.ModTime) {
		t.Errorf("load source = %+v, want %+v", got.source, source)
	}
	if !slices.Equal(got.spans, spans) {
		t.Errorf("load spans = %v, want only visible missing spans %v", got.spans, spans)
	}
}

func modelTestAwait[T any](t *testing.T, channel <-chan T) T {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case value := <-channel:
		return value
	case <-ctx.Done():
		t.Fatalf("waiting for test synchronization: %v", ctx.Err())
		var zero T
		return zero
	}
}

func modelTestStart(command tea.Cmd) <-chan tea.Msg {
	done := make(chan tea.Msg, 1)
	go func() { done <- command() }()
	return done
}

func TestModelConstructionAndInit(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		paths []string
	}{
		{name: "no paths"},
		{name: "one path", paths: []string{"metadata-only.gla"}},
		{name: "multiple paths", paths: []string{"first.gla", "second.gla"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			paths, wantPaths := slices.Clone(tt.paths), slices.Clone(tt.paths)
			m := NewModel(t.Context(), paths)
			t.Cleanup(func() { _ = m.Close() })
			if len(paths) > 0 {
				paths[0] = "caller-mutated.gla"
			}
			source := modelTestSource(t, "discovered.gla", glaciate.ShardLength)
			failure := errors.New("one unreadable input")
			var discoveries, payloadOperations int
			m.io = operations{
				discover: func(ctx context.Context, got []string) ([]Source, []error) {
					discoveries++
					if ctx.Err() != nil || !slices.Equal(got, wantPaths) {
						t.Errorf("discovery context/paths = %v/%v, want live context/%v", ctx.Err(), got, wantPaths)
					}
					return []Source{source}, []error{failure}
				},
				open: func(context.Context, string) (Source, error) { payloadOperations++; return Source{}, nil },
				load: func(context.Context, Source, []Span) ([]Record, error) { payloadOperations++; return nil, nil },
				scan: func(context.Context, Source, Span) (ScanCounts, error) { payloadOperations++; return ScanCounts{}, nil },
			}
			command := m.Init()
			if len(m.paths) > 0 {
				m.paths[len(m.paths)-1] = "model-mutated-after-init.gla"
			}
			if discoveries != 0 || payloadOperations != 0 || m.active != nil {
				t.Fatal("construction or Init performed eager I/O")
			}
			message := modelTestDiscovery(t, command)
			if discoveries != 1 || payloadOperations != 0 {
				t.Fatalf("Init operations = %d metadata / %d payload, want 1 / 0", discoveries, payloadOperations)
			}
			if !m.discovering || len(m.sources) != 0 || len(m.visible) != 0 {
				t.Fatal("discovery command mutated model before Update")
			}
			if next := modelTestUpdate(t, m, message); next != nil {
				t.Fatal("metadata without a viewport emitted a load")
			}
			if m.discovering || len(m.sources) != 1 || m.sources[0].Path != source.Path || len(m.discoveryErrors) != 1 || !errors.Is(m.discoveryErrors[0], failure) {
				t.Fatal("Update did not install metadata and discovery errors")
			}
		})
	}
}

func TestModelInitialViewportGate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		width, height int
		metadataFirst bool
		empty, absent bool
		details, help bool
		want          Span
	}{
		{name: "metadata before viewport", width: 9, height: 18, metadataFirst: true, want: Span{Count: 6}},
		{name: "viewport before metadata", width: 9, height: 18, want: Span{Count: 6}},
		{name: "EOF caps the visible page", width: 80, height: 24, want: Span{Count: 14}},
		{name: "unknown width", height: 18, metadataFirst: true},
		{name: "unknown height", width: 9},
		{name: "no whole cell fits", width: 2, height: 18},
		{name: "reserved rows consume viewport", width: 9, height: 16},
		{name: "negative dimensions", width: -1, height: -1},
		{name: "empty file", width: 9, height: 18, empty: true},
		{name: "no discovered files", width: 9, height: 18, absent: true},
		{name: "help hides all cells", width: 9, height: 18, help: true},
		{name: "narrow detail overlay loads only the selected record", width: 9, height: 18, details: true, want: Span{Count: 1}},
		{name: "metadata before detail overlay viewport", width: 9, height: 18, metadataFirst: true, details: true, want: Span{Count: 1}},
		{name: "detail overlay without body rows", width: 9, height: 8, details: true},
		{name: "detail overlay without width", height: 18, details: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			size := int64(14 * glaciate.ShardLength)
			if tt.empty {
				size = 0
			}
			source := modelTestSource(t, "viewport.gla", size)
			sources := []Source{source}
			if tt.absent {
				sources = nil
			}
			m, calls := modelTestNew(t, sources...)
			m.details, m.help = tt.details, tt.help
			window := tea.WindowSizeMsg{Width: tt.width, Height: tt.height}
			if !tt.metadataFirst {
				if command := modelTestUpdate(t, m, window); command != nil {
					t.Fatal("viewport without metadata emitted a load")
				}
			}
			metadata := modelTestDiscovery(t, m.Init())
			if len(calls.loads) != 0 || len(calls.scans) != 0 || len(calls.opens) != 0 {
				t.Fatal("Init read payloads or refreshed a file")
			}
			command := modelTestUpdate(t, m, metadata)
			if tt.metadataFirst {
				if command != nil {
					t.Fatal("metadata without dimensions emitted a load")
				}
				command = modelTestUpdate(t, m, window)
			}
			if m.page != tt.want {
				t.Fatalf("initial page = %+v, want %+v", m.page, tt.want)
			}
			if tt.details && m.capacity != 0 {
				t.Fatalf("narrow detail overlay retained a hidden grid capacity of %d", m.capacity)
			}
			if len(calls.loads) != 0 {
				t.Fatal("Update performed I/O instead of returning a command")
			}
			if tt.want.Count == 0 {
				if command != nil || m.active != nil {
					t.Fatal("unusable viewport or empty source scheduled payload I/O")
				}
				return
			}
			message := modelTestRunPage(t, command)
			if len(calls.loads) != 1 {
				t.Fatalf("load calls = %d, want one", len(calls.loads))
			}
			modelTestAssertLoad(t, calls.loads[0], source, []Span{tt.want})
			if len(m.visible) != 0 || m.cache.bytes != 0 {
				t.Fatal("load command installed data before Update")
			}
			if next := modelTestUpdate(t, m, message); next != nil {
				t.Fatal("loaded initial page emitted speculative work")
			}
			modelTestAssertVisible(t, m, modelTestIndexes(tt.want))
		})
	}
}

func TestModelVisibleMissingRanges(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		size     int64
		selected int64
		cached   []int64
		page     Span
		missing  []Span
	}{
		{name: "only the visible page", size: 20 * glaciate.ShardLength, page: Span{Count: 6}, missing: []Span{{Count: 6}}},
		{name: "cached endpoints leave one interior range", size: 20 * glaciate.ShardLength, cached: []int64{0, 5, 19}, page: Span{Count: 6}, missing: []Span{{Start: 1, Count: 4}}},
		{name: "separated holes are not widened over cached records", size: 20 * glaciate.ShardLength, cached: []int64{0, 2, 4}, page: Span{Count: 6}, missing: []Span{{Start: 1, Count: 1}, {Start: 3, Count: 1}, {Start: 5, Count: 1}}},
		{name: "nonzero page ignores cached neighbors", size: 20 * glaciate.ShardLength, selected: 8, cached: []int64{5, 6, 8, 11, 12}, page: Span{Start: 6, Count: 6}, missing: []Span{{Start: 7, Count: 1}, {Start: 9, Count: 2}}},
		{name: "complete page needs no command", size: 20 * glaciate.ShardLength, cached: []int64{0, 1, 2, 3, 4, 5, 6}, page: Span{Count: 6}},
		{name: "short last page", size: 14 * glaciate.ShardLength, selected: 13, cached: []int64{12}, page: Span{Start: 12, Count: 2}, missing: []Span{{Start: 13, Count: 1}}},
		{name: "partial last record remains a visible slot", size: 13*glaciate.ShardLength + 7, selected: 13, cached: []int64{12}, page: Span{Start: 12, Count: 2}, missing: []Span{{Start: 13, Count: 1}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := modelTestSource(t, "missing.gla", tt.size)
			m, calls := modelTestNew(t, source)
			m.selected = tt.selected
			for _, index := range tt.cached {
				m.cache.put(modelTestRecords(t, source, []Span{{Start: index, Count: 1}})[0])
			}
			modelTestUpdate(t, m, tea.WindowSizeMsg{Width: 9, Height: 18})
			command := modelTestUpdate(t, m, discoveredMsg{sources: []Source{source}})
			if m.page != tt.page {
				t.Fatalf("page = %+v, want %+v", m.page, tt.page)
			}
			var cachedVisible []int64
			for _, index := range tt.cached {
				if contains(tt.page, index) {
					cachedVisible = append(cachedVisible, index)
				}
			}
			modelTestAssertVisible(t, m, cachedVisible)
			before, bytesBefore := maps.Clone(m.visible), m.cache.bytes
			_ = m.View()
			_ = m.View()
			if next := modelTestUpdate(t, m, nil); next != nil || len(calls.loads) != 0 {
				t.Fatal("View or repeated Update duplicated an unexecuted page request")
			}
			if len(tt.missing) == 0 {
				if command != nil || m.active != nil {
					t.Fatal("fully cached page scheduled a read")
				}
				return
			}
			message := modelTestRunPage(t, command)
			if len(calls.loads) != 1 {
				t.Fatalf("load calls = %d, want one", len(calls.loads))
			}
			modelTestAssertLoad(t, calls.loads[0], source, tt.missing)
			if message.id != m.active.id || message.session != m.session || message.page != tt.page {
				t.Fatal("page command lost its request/session/range identity")
			}
			if !reflect.DeepEqual(before, m.visible) || m.cache.bytes != bytesBefore {
				t.Fatal("worker mutated visible data or cache before Update")
			}
			if next := modelTestUpdate(t, m, message); next != nil || m.active != nil || m.pageErr != nil {
				t.Fatal("completed visible page scheduled more work or retained loading/error state")
			}
			modelTestAssertVisible(t, m, modelTestIndexes(tt.page))
			if tt.size%glaciate.ShardLength != 0 {
				record := m.visible[13]
				var lengthErr *glaciate.ShardLengthError
				if len(record.Raw) != 7 || !errors.As(record.Err, &lengthErr) {
					t.Fatal("partial record lost its actual bytes or nonfatal length error")
				}
			}
		})
	}
}

func TestModelNavigation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		start    int64
		key      tea.KeyPressMsg
		selected int64
		page     Span
		load     bool
	}{
		{name: "right within page", start: 4, key: modelTestKey(tea.KeyRight), selected: 5, page: Span{Count: 6}},
		{name: "right crosses page", start: 5, key: modelTestKey(tea.KeyRight), selected: 6, page: Span{Start: 6, Count: 6}, load: true},
		{name: "left clamps at first record", key: modelTestKey(tea.KeyLeft), page: Span{Count: 6}},
		{name: "left alias", start: 4, key: modelTestText("h"), selected: 3, page: Span{Count: 6}},
		{name: "right alias", start: 4, key: modelTestText("l"), selected: 5, page: Span{Count: 6}},
		{name: "down moves one visual row", start: 4, key: modelTestKey(tea.KeyDown), selected: 7, page: Span{Start: 6, Count: 6}, load: true},
		{name: "up moves one visual row", start: 7, key: modelTestKey(tea.KeyUp), selected: 4, page: Span{Count: 6}, load: true},
		{name: "down alias", start: 4, key: modelTestText("j"), selected: 7, page: Span{Start: 6, Count: 6}, load: true},
		{name: "up alias clamps at first record", start: 1, key: modelTestText("k"), page: Span{Count: 6}},
		{name: "next page preserves relative selection", start: 2, key: modelTestKey(tea.KeyPgDown), selected: 8, page: Span{Start: 6, Count: 6}, load: true},
		{name: "previous page preserves relative selection", start: 8, key: modelTestKey(tea.KeyPgUp), selected: 2, page: Span{Count: 6}, load: true},
		{name: "previous page clamps", start: 2, key: modelTestKey(tea.KeyPgUp), page: Span{Count: 6}},
		{name: "end selects short last page", key: modelTestKey(tea.KeyEnd), selected: 13, page: Span{Start: 12, Count: 2}, load: true},
		{name: "home selects first page", start: 13, key: modelTestKey(tea.KeyHome), page: Span{Count: 6}, load: true},
		{name: "right clamps at EOF", start: 13, key: modelTestKey(tea.KeyRight), selected: 13, page: Span{Start: 12, Count: 2}},
		{name: "next page clamps at EOF", start: 13, key: modelTestKey(tea.KeyPgDown), selected: 13, page: Span{Start: 12, Count: 2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := modelTestSource(t, "navigation.gla", 14*glaciate.ShardLength)
			m, calls := modelTestReady(t, []Source{source}, tt.start, 9, 18)
			m.hexOffset, m.notice = 32, "previous jump"
			before := len(calls.loads)
			command := modelTestUpdate(t, m, tt.key)
			if m.selected != tt.selected || m.page != tt.page || m.hexOffset != 0 || m.notice != "" {
				t.Fatalf("navigation selected/page/hex/notice = %d/%+v/%d/%q, want %d/%+v/0/empty", m.selected, m.page, m.hexOffset, m.notice, tt.selected, tt.page)
			}
			if len(calls.loads) != before || (command != nil) != tt.load {
				t.Fatalf("navigation eager reads = %d, command present = %v, want 0/%v", len(calls.loads)-before, command != nil, tt.load)
			}
			if tt.load {
				message := modelTestRunPage(t, command)
				modelTestAssertLoad(t, calls.loads[before], source, []Span{tt.page})
				if next := modelTestUpdate(t, m, message); next != nil {
					t.Fatal("navigation prefetched another page")
				}
			}
			modelTestAssertVisible(t, m, modelTestIndexes(tt.page))
		})
	}
}

func TestModelFocusAndDetailNavigation(t *testing.T) {
	t.Parallel()
	shiftTab := tea.KeyPressMsg(tea.Key{Code: tea.KeyTab, Mod: tea.ModShift})
	tests := []struct {
		name          string
		focus         string
		details, help bool
		hex           int
		keys          []tea.KeyPressMsg
		wantFocus     string
		wantDetails   bool
		wantHelp      bool
		wantHex       int
	}{
		{name: "tab opens detail", keys: []tea.KeyPressMsg{modelTestKey(tea.KeyTab)}, wantFocus: "detail", wantDetails: true},
		{name: "shift tab focuses sources", keys: []tea.KeyPressMsg{shiftTab}, wantFocus: "sources"},
		{name: "tab cycles all focus areas", keys: []tea.KeyPressMsg{modelTestKey(tea.KeyTab), modelTestKey(tea.KeyTab), modelTestKey(tea.KeyTab)}, wantFocus: "grid", wantDetails: true},
		{name: "reverse tab wraps from sources to detail", focus: "sources", keys: []tea.KeyPressMsg{shiftTab}, wantFocus: "detail", wantDetails: true},
		{name: "enter opens details and escape returns to grid", keys: []tea.KeyPressMsg{modelTestKey(tea.KeyEnter), modelTestKey(tea.KeyEscape)}, wantFocus: "grid"},
		{name: "help blocks navigation focus refresh scan and jump", keys: []tea.KeyPressMsg{modelTestText("?"), modelTestKey(tea.KeyDown), modelTestKey(tea.KeyTab), modelTestText("r"), modelTestText("s"), modelTestText("g")}, wantFocus: "grid", wantHelp: true},
		{name: "help toggles closed", keys: []tea.KeyPressMsg{modelTestText("?"), modelTestText("?")}, wantFocus: "grid"},
		{name: "escape dismisses help before details", focus: "detail", details: true, help: true, keys: []tea.KeyPressMsg{modelTestKey(tea.KeyEscape)}, wantFocus: "detail", wantDetails: true},
		{name: "detail next line", focus: "detail", details: true, hex: 32, keys: []tea.KeyPressMsg{modelTestKey(tea.KeyDown)}, wantFocus: "detail", wantDetails: true, wantHex: 33},
		{name: "detail previous line", focus: "detail", details: true, hex: 3, keys: []tea.KeyPressMsg{modelTestKey(tea.KeyLeft)}, wantFocus: "detail", wantDetails: true, wantHex: 2},
		{name: "detail previous line clamps", focus: "detail", details: true, keys: []tea.KeyPressMsg{modelTestKey(tea.KeyLeft)}, wantFocus: "detail", wantDetails: true},
		{name: "detail next page", focus: "detail", details: true, hex: 32, keys: []tea.KeyPressMsg{modelTestKey(tea.KeyPgDown)}, wantFocus: "detail", wantDetails: true, wantHex: 35},
		{name: "detail previous page", focus: "detail", details: true, hex: 32, keys: []tea.KeyPressMsg{modelTestKey(tea.KeyPgUp)}, wantFocus: "detail", wantDetails: true, wantHex: 29},
		{name: "detail previous page clamps", focus: "detail", details: true, hex: 2, keys: []tea.KeyPressMsg{modelTestKey(tea.KeyPgUp)}, wantFocus: "detail", wantDetails: true},
		{name: "detail home", focus: "detail", details: true, hex: 100, keys: []tea.KeyPressMsg{modelTestKey(tea.KeyHome)}, wantFocus: "detail", wantDetails: true},
		{name: "detail end", focus: "detail", details: true, keys: []tea.KeyPressMsg{modelTestKey(tea.KeyEnd)}, wantFocus: "detail", wantDetails: true, wantHex: glaciate.ShardLength - 1},
		{name: "detail scroll clamps at record end", focus: "detail", details: true, hex: glaciate.ShardLength - 2, keys: []tea.KeyPressMsg{modelTestKey(tea.KeyRight)}, wantFocus: "detail", wantDetails: true, wantHex: glaciate.ShardLength - 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := modelTestSource(t, "focus.gla", 14*glaciate.ShardLength)
			m, calls := modelTestReady(t, []Source{source}, 4, 9, 18)
			modelTestCacheSource(t, m)
			if tt.focus != "" {
				m.focus = tt.focus
			}
			m.details, m.help, m.hexOffset = tt.details, tt.help, tt.hex
			m.reflow(true)
			before := len(calls.loads)
			for _, press := range tt.keys {
				if command := modelTestUpdate(t, m, press); command != nil {
					t.Fatalf("focus/detail key %q emitted I/O for cached records", press.String())
				}
			}
			if m.focus != tt.wantFocus || m.details != tt.wantDetails || m.help != tt.wantHelp || m.hexOffset != tt.wantHex || m.selected != 4 {
				t.Errorf("focus/details/help/hex/selection = %s/%v/%v/%d/%d, want %s/%v/%v/%d/4", m.focus, m.details, m.help, m.hexOffset, m.selected, tt.wantFocus, tt.wantDetails, tt.wantHelp, tt.wantHex)
			}
			if len(calls.loads) != before || len(calls.opens) != 0 || len(calls.scans) != 0 || m.jumpOpen {
				t.Fatal("focus/help/detail navigation performed unrelated work")
			}
			if m.details && !m.help {
				if m.capacity != 0 || m.page != (Span{Start: 4, Count: 1}) {
					t.Fatalf("detail overlay capacity/page = %d/%+v, want 0/{4 1}", m.capacity, m.page)
				}
				modelTestAssertVisible(t, m, []int64{4})
			} else if m.page.Count == 0 {
				modelTestAssertVisible(t, m, []int64{4})
			}
		})
	}
}

func TestModelDetailHexNavigation(t *testing.T) {
	t.Parallel()
	type step struct {
		key    tea.KeyPressMsg
		offset int
	}
	tests := []struct {
		name          string
		size          int64
		selected      int64
		rawLength     int
		width, height int
		capacity      int64
		page          Span
		start         int
		steps         []step
	}{
		{
			name: "17 byte partial record End then Up uses a sixteen byte row", size: 2*glaciate.ShardLength + 17, selected: 2, rawLength: 17,
			width: 99, height: 24, page: Span{Start: 2, Count: 1},
			steps: []step{{key: modelTestKey(tea.KeyEnd), offset: 16}, {key: modelTestKey(tea.KeyUp)}, {key: modelTestKey(tea.KeyDown), offset: 16}, {key: modelTestKey(tea.KeyRight), offset: 16}, {key: modelTestKey(tea.KeyPgUp)}},
		},
		{
			name: "19 column overlay uses one byte rows and five row pages", size: 3 * glaciate.ShardLength, selected: 1, rawLength: glaciate.ShardLength,
			width: 19, height: 24, page: Span{Start: 1, Count: 1}, start: 32,
			steps: []step{{key: modelTestKey(tea.KeyDown), offset: 33}, {key: modelTestKey(tea.KeyUp), offset: 32}, {key: modelTestKey(tea.KeyRight), offset: 33}, {key: modelTestKey(tea.KeyLeft), offset: 32}, {key: modelTestKey(tea.KeyPgDown), offset: 37}, {key: modelTestKey(tea.KeyPgUp), offset: 32}, {key: modelTestKey(tea.KeyEnd), offset: glaciate.ShardLength - 1}, {key: modelTestKey(tea.KeyUp), offset: glaciate.ShardLength - 2}, {key: modelTestKey(tea.KeyHome)}, {key: modelTestKey(tea.KeyLeft)}},
		},
		{
			name: "19 column partial record End then Up stays within seventeen bytes", size: 2*glaciate.ShardLength + 17, selected: 2, rawLength: 17,
			width: 19, height: 24, page: Span{Start: 2, Count: 1},
			steps: []step{{key: modelTestKey(tea.KeyEnd), offset: 16}, {key: modelTestKey(tea.KeyUp), offset: 15}, {key: modelTestKey(tea.KeyPgUp), offset: 10}, {key: modelTestKey(tea.KeyPgDown), offset: 15}, {key: modelTestKey(tea.KeyDown), offset: 16}, {key: modelTestKey(tea.KeyRight), offset: 16}},
		},
		{
			name: "split detail pane uses its own eight byte rows and five row pages", size: 3 * glaciate.ShardLength, selected: 1, rawLength: glaciate.ShardLength,
			width: 120, height: 24, capacity: 152, page: Span{Count: 3}, start: 32,
			steps: []step{{key: modelTestKey(tea.KeyDown), offset: 40}, {key: modelTestKey(tea.KeyUp), offset: 32}, {key: modelTestKey(tea.KeyPgDown), offset: 72}, {key: modelTestKey(tea.KeyPgUp), offset: 32}, {key: modelTestKey(tea.KeyLeft), offset: 24}, {key: modelTestKey(tea.KeyRight), offset: 32}},
		},
		{
			name: "partial split pane End then Up uses actual raw length and pane stride", size: 2*glaciate.ShardLength + 17, selected: 2, rawLength: 17,
			width: 120, height: 24, capacity: 152, page: Span{Count: 3}, start: glaciate.ShardLength - 1,
			steps: []step{{key: modelTestKey(tea.KeyEnd), offset: 16}, {key: modelTestKey(tea.KeyUp), offset: 8}, {key: modelTestKey(tea.KeyUp)}, {key: modelTestKey(tea.KeyDown), offset: 8}, {key: modelTestKey(tea.KeyPgDown), offset: 16}, {key: modelTestKey(tea.KeyPgUp)}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := modelTestSource(t, "hex-navigation.gla", tt.size)
			m, calls := modelTestReady(t, []Source{source}, tt.selected, tt.width, tt.height)
			beforeLoads := len(calls.loads)
			if command := modelTestUpdate(t, m, modelTestKey(tea.KeyEnter)); command != nil {
				t.Fatal("opening details reread a cached selected record")
			}
			if m.capacity != tt.capacity || m.page != tt.page || len(m.visible[tt.selected].Raw) != tt.rawLength {
				t.Fatalf("detail capacity/page/raw length = %d/%+v/%d, want %d/%+v/%d", m.capacity, m.page, len(m.visible[tt.selected].Raw), tt.capacity, tt.page, tt.rawLength)
			}
			visible, bytes, session := maps.Clone(m.visible), m.cache.bytes, m.session
			m.hexOffset = tt.start
			for i, step := range tt.steps {
				if command := modelTestUpdate(t, m, step.key); command != nil || m.active != nil {
					t.Fatalf("step %d hex navigation scheduled a record load", i)
				}
				if m.hexOffset != step.offset {
					t.Errorf("step %d %q offset = %d, want %d", i, step.key.String(), m.hexOffset, step.offset)
				}
				if m.selected != tt.selected || m.page != tt.page || m.capacity != tt.capacity || m.focus != "detail" || !m.details || m.session != session || !reflect.DeepEqual(m.visible, visible) || m.cache.bytes != bytes {
					t.Fatalf("step %d hex navigation changed the selected record, layout, or cache", i)
				}
			}
			if len(calls.loads) != beforeLoads || len(calls.opens) != 0 || len(calls.scans) != 0 {
				t.Fatal("hex navigation performed unrelated I/O")
			}
		})
	}
}

func TestModelJumpPrompt(t *testing.T) {
	t.Parallel()
	ctrlH := tea.KeyPressMsg(tea.Key{Code: 'h', Mod: tea.ModCtrl})
	tests := []struct {
		name       string
		closed     bool
		absent     bool
		details    bool
		initial    string
		priorError bool
		keys       []tea.KeyPressMsg
		wantText   string
		wantOpen   bool
		wantErr    string
		selected   int64
		within     int
		wantNotice string
	}{
		{name: "opening clears old text and error", closed: true, initial: "old", priorError: true, keys: []tea.KeyPressMsg{modelTestText("g")}, wantOpen: true},
		{name: "input filters control and unsupported characters", keys: []tea.KeyPressMsg{modelTestText("1x!2\t3\x1b")}, wantText: "123", wantOpen: true},
		{name: "backspace removes one digit", initial: "123", keys: []tea.KeyPressMsg{modelTestKey(tea.KeyBackspace)}, wantText: "12", wantOpen: true},
		{name: "control h removes one digit", initial: "123", keys: []tea.KeyPressMsg{ctrlH}, wantText: "12", wantOpen: true},
		{name: "backspace removes a whole unicode rune", initial: "١٢", keys: []tea.KeyPressMsg{modelTestKey(tea.KeyBackspace)}, wantText: "١", wantOpen: true},
		{name: "backspace on empty input", keys: []tea.KeyPressMsg{modelTestKey(tea.KeyBackspace)}, wantOpen: true},
		{name: "bounded pasted input", keys: []tea.KeyPressMsg{modelTestText(strings.Repeat("7", 80))}, wantText: strings.Repeat("7", 64), wantOpen: true},
		{name: "escape cancels without navigation", initial: "12", priorError: true, keys: []tea.KeyPressMsg{modelTestKey(tea.KeyEscape)}, wantText: "12"},
		{name: "physical index jump", initial: "13", keys: []tea.KeyPressMsg{modelTestKey(tea.KeyEnter)}, wantText: "13", selected: 13, wantNotice: "Physical index 13 · byte +0"},
		{name: "one based page jump", initial: "p: 3", keys: []tea.KeyPressMsg{modelTestKey(tea.KeyEnter)}, wantText: "p: 3", selected: 12, wantNotice: "Physical index 12 · byte +0"},
		{name: "byte jump into partial tail", initial: "b: 53251", keys: []tea.KeyPressMsg{modelTestKey(tea.KeyEnter)}, wantText: "b: 53251", selected: 13, within: 3, wantNotice: "Physical index 13 · byte +3"},
		{name: "successful jump closes details", details: true, initial: "2", keys: []tea.KeyPressMsg{modelTestKey(tea.KeyEnter)}, wantText: "2", selected: 2, wantNotice: "Physical index 2 · byte +0"},
		{name: "invalid page stays open", initial: "p:0", keys: []tea.KeyPressMsg{modelTestKey(tea.KeyEnter)}, wantText: "p:0", wantOpen: true, wantErr: "page number"},
		{name: "index at EOF stays open", initial: "14", keys: []tea.KeyPressMsg{modelTestKey(tea.KeyEnter)}, wantText: "14", wantOpen: true, wantErr: "shard index"},
		{name: "byte at EOF stays open", initial: "b:53255", keys: []tea.KeyPressMsg{modelTestKey(tea.KeyEnter)}, wantText: "b:53255", wantOpen: true, wantErr: "byte offset"},
		{name: "no selected source stays open", absent: true, initial: "0", keys: []tea.KeyPressMsg{modelTestKey(tea.KeyEnter)}, wantText: "0", wantOpen: true, wantErr: "no source"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			sources := []Source{modelTestSource(t, "prompt.gla", 13*glaciate.ShardLength+7)}
			if tt.absent {
				sources = nil
			}
			m, calls := modelTestReady(t, sources, 0, 9, 18)
			modelTestCacheSource(t, m)
			m.jumpOpen, m.jump = !tt.closed, tt.initial
			if tt.priorError {
				m.jumpErr = errors.New("previous invalid input")
			}
			if tt.details {
				m.details, m.focus = true, "detail"
				m.reflow(true)
			}
			before := len(calls.loads)
			for _, press := range tt.keys {
				if command := modelTestUpdate(t, m, press); command != nil {
					t.Fatalf("prompt key %q emitted I/O for a fully cached source", press.String())
				}
			}
			if m.jump != tt.wantText || m.jumpOpen != tt.wantOpen || m.selected != tt.selected || m.hexOffset != tt.within {
				t.Errorf("prompt/open/selection/within = %q/%v/%d/%d, want %q/%v/%d/%d", m.jump, m.jumpOpen, m.selected, m.hexOffset, tt.wantText, tt.wantOpen, tt.selected, tt.within)
			}
			if tt.wantErr == "" && m.jumpErr != nil || tt.wantErr != "" && (m.jumpErr == nil || !strings.Contains(m.jumpErr.Error(), tt.wantErr)) {
				t.Errorf("prompt error = %v, want %q", m.jumpErr, tt.wantErr)
			}
			if tt.wantNotice != "" && (!strings.Contains(m.notice, tt.wantNotice) || m.focus != "grid" || m.details) {
				t.Errorf("successful jump did not restore grid focus and byte notice: focus=%s details=%v notice=%q", m.focus, m.details, m.notice)
			}
			if len(calls.loads) != before || len(calls.opens) != 0 || len(calls.scans) != 0 {
				t.Fatal("prompt handling performed unrelated I/O")
			}
		})
	}
}

func TestModelJumpDestinationLayout(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name            string
		width, height   int
		initialSelected int64
		prepare         []tea.Msg
		beforeCapacity  int64
		beforePage      Span
		input           string
		selected        int64
		capacity        int64
		page            Span
		cachedVisible   []int64
		missing         []Span
	}{
		{
			name: "p:2 from detail overlay uses destination grid capacity", width: 9, height: 18,
			prepare: []tea.Msg{modelTestKey(tea.KeyEnter)}, beforePage: Span{Count: 1}, input: "p:2",
			selected: 6, capacity: 6, page: Span{Start: 6, Count: 6}, missing: []Span{{Start: 6, Count: 6}},
		},
		{
			name: "p:2 from split detail layout uses destination grid capacity", width: 120, height: 17,
			prepare: []tea.Msg{modelTestKey(tea.KeyEnter)}, beforeCapacity: 19, beforePage: Span{Count: 19}, input: "p:2",
			selected: 40, capacity: 40, page: Span{Start: 40, Count: 40}, missing: []Span{{Start: 40, Count: 40}},
		},
		{
			name: "p:3 after shrinking anchored page forces canonical page reflow", width: 12, height: 18, initialSelected: 9,
			prepare: []tea.Msg{tea.WindowSizeMsg{Width: 9, Height: 18}}, beforeCapacity: 6, beforePage: Span{Start: 8, Count: 6}, input: "p:3",
			selected: 12, capacity: 6, page: Span{Start: 12, Count: 6}, cachedVisible: []int64{12, 13, 14, 15}, missing: []Span{{Start: 16, Count: 2}},
		},
		{
			name: "index jump inside shrinking anchored page also forces canonical reflow", width: 12, height: 18, initialSelected: 9,
			prepare: []tea.Msg{tea.WindowSizeMsg{Width: 9, Height: 18}}, beforeCapacity: 6, beforePage: Span{Start: 8, Count: 6}, input: "10",
			selected: 10, capacity: 6, page: Span{Start: 6, Count: 6}, cachedVisible: []int64{8, 9, 10, 11}, missing: []Span{{Start: 6, Count: 2}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := modelTestSource(t, "jump-layout.gla", 100*glaciate.ShardLength)
			m, calls := modelTestReady(t, []Source{source}, tt.initialSelected, tt.width, tt.height)
			beforeLoads := len(calls.loads)
			for _, message := range tt.prepare {
				if command := modelTestUpdate(t, m, message); command != nil {
					t.Fatalf("preparing cached layout with %T scheduled a read", message)
				}
			}
			if m.capacity != tt.beforeCapacity || m.page != tt.beforePage || m.selected != tt.initialSelected {
				t.Fatalf("pre-jump capacity/page/selection = %d/%+v/%d, want %d/%+v/%d", m.capacity, m.page, m.selected, tt.beforeCapacity, tt.beforePage, tt.initialSelected)
			}
			if command := modelTestUpdate(t, m, modelTestText("g")); command != nil || !m.jumpOpen {
				t.Fatal("opening jump prompt scheduled I/O or failed to open")
			}
			if command := modelTestUpdate(t, m, tea.PasteMsg{Content: tt.input}); command != nil || m.jump != tt.input || !m.jumpOpen || m.selected != tt.initialSelected || m.page != tt.beforePage {
				t.Fatal("pasting a destination applied the jump before confirmation")
			}
			beforeBytes, session, generation := m.cache.bytes, m.session, m.generation
			command := modelTestUpdate(t, m, modelTestKey(tea.KeyEnter))
			if m.selected != tt.selected || m.capacity != tt.capacity || m.page != tt.page || m.hexOffset != 0 || m.jumpOpen || m.jumpErr != nil || m.focus != "grid" || m.details || m.session != session {
				t.Fatalf("jump destination selection/capacity/page = %d/%d/%+v, want %d/%d/%+v with grid focus and closed details", m.selected, m.capacity, m.page, tt.selected, tt.capacity, tt.page)
			}
			if !strings.Contains(m.notice, fmt.Sprintf("Physical index %d · byte +0", tt.selected)) {
				t.Errorf("jump notice = %q, want destination index and byte offset", m.notice)
			}
			if command == nil || m.active == nil || m.active.id <= generation || m.active.session != session || m.active.page != tt.page || len(calls.loads) != beforeLoads || m.cache.bytes != beforeBytes {
				t.Fatal("jump failed to defer exactly one destination request with fresh identity")
			}
			modelTestAssertVisible(t, m, tt.cachedVisible)
			visible := maps.Clone(m.visible)
			message := modelTestRunPage(t, command)
			if len(calls.loads) != beforeLoads+1 {
				t.Fatalf("jump issued %d loads, want one", len(calls.loads)-beforeLoads)
			}
			modelTestAssertLoad(t, calls.loads[beforeLoads], source, tt.missing)
			if !reflect.DeepEqual(visible, m.visible) || m.cache.bytes != beforeBytes {
				t.Fatal("destination load mutated model before Update")
			}
			if next := modelTestUpdate(t, m, message); next != nil || m.active != nil || m.pageErr != nil {
				t.Fatal("completed jump page retained loading/error state or prefetched more records")
			}
			modelTestAssertVisible(t, m, modelTestIndexes(tt.page))
		})
	}
}

func TestModelPastePrompt(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		prompt  bool
		focus   string
		details bool
		help    bool
		initial string
		content string
		want    string
	}{
		{name: "prompt paste appends filtered text without submitting", prompt: true, initial: "b:", content: " 4x!0\t9\n6\x1b", want: "b: 4096"},
		{name: "prompt paste is bounded to sixty four bytes", prompt: true, initial: strings.Repeat("7", 63), content: "89123", want: strings.Repeat("7", 63) + "8"},
		{name: "pasted command characters are inert inside prompt", prompt: true, content: "qrs?g\t\x03\np:2", want: "p:2"},
		{name: "paste outside prompt preserves saved input and error", initial: "p:1", content: "gqrs?\x03\np:2", want: "p:1"},
		{name: "paste on sources does not switch source or open prompt", focus: "sources", initial: "b:7", content: "jgqrs?\np:2", want: "b:7"},
		{name: "paste in detail overlay does not scroll or open prompt", details: true, initial: "12", content: "gendqrs?\np:2", want: "12"},
		{name: "paste over help does not dismiss help or open prompt", help: true, initial: "0", content: "?gqrs\x1b\np:2", want: "0"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			sources := []Source{modelTestSource(t, "paste-a.gla", 14*glaciate.ShardLength), modelTestSource(t, "paste-b.gla", 10*glaciate.ShardLength)}
			m, calls := modelTestReady(t, sources, 4, 19, 18)
			var prepare []tea.KeyPressMsg
			if tt.details {
				prepare = append(prepare, modelTestKey(tea.KeyEnter))
			}
			if tt.focus == "sources" {
				prepare = append(prepare, tea.KeyPressMsg(tea.Key{Code: tea.KeyTab, Mod: tea.ModShift}))
			}
			if tt.help {
				prepare = append(prepare, modelTestText("?"))
			}
			for _, press := range prepare {
				if command := modelTestUpdate(t, m, press); command != nil {
					t.Fatal("preparing cached paste target scheduled I/O")
				}
			}
			m.jumpOpen, m.jump = tt.prompt, tt.initial
			var priorError error
			if !tt.prompt {
				priorError = errors.New("saved prompt error")
			}
			m.jumpErr, m.hexOffset, m.notice = priorError, 7, "saved selection notice"
			page, capacity, focus := m.page, m.capacity, m.focus
			session, generation, beforeLoads := m.session, m.generation, len(calls.loads)
			visible, bytes, beforeView := maps.Clone(m.visible), m.cache.bytes, m.View().Content
			command := modelTestUpdate(t, m, tea.PasteMsg{Content: tt.content})
			if command != nil || m.active != nil || m.jump != tt.want || m.jumpOpen != tt.prompt || m.jumpErr != priorError {
				t.Fatalf("paste command/prompt/open/error = %v/%q/%v/%v, want no command/%q/%v/%v", command != nil, m.jump, m.jumpOpen, m.jumpErr, tt.want, tt.prompt, priorError)
			}
			if m.page != page || m.capacity != capacity || m.focus != focus || m.details != tt.details || m.help != tt.help || m.selected != 4 || m.sourceIndex != 0 || m.hexOffset != 7 || m.notice != "saved selection notice" || m.session != session || m.generation != generation || m.quitting || m.refreshing || m.scan.running || m.ctx.Err() != nil {
				t.Fatal("paste dispatched a key action or changed navigation/lifecycle state")
			}
			if !reflect.DeepEqual(m.visible, visible) || m.cache.bytes != bytes || len(calls.loads) != beforeLoads || len(calls.opens) != 0 || len(calls.scans) != 0 {
				t.Fatal("paste changed records or performed unrelated I/O")
			}
			if !tt.prompt && m.View().Content != beforeView {
				t.Error("paste outside the prompt changed the rendered view")
			}
		})
	}
}

func TestParseJump(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		input    string
		size     int64
		capacity int64
		index    int64
		within   int
		wantErr  string
	}{
		{name: "first physical index", input: "0", size: 14 * glaciate.ShardLength, capacity: 6},
		{name: "trimmed index", input: " 13 ", size: 14 * glaciate.ShardLength, capacity: 6, index: 13},
		{name: "first one based page", input: "p:1", size: 14 * glaciate.ShardLength, capacity: 6},
		{name: "second page", input: " p: 2 ", size: 14 * glaciate.ShardLength, capacity: 6, index: 6},
		{name: "short last page", input: "p:3", size: 13*glaciate.ShardLength + 7, capacity: 6, index: 12},
		{name: "last byte of first record", input: "b:4095", size: 14 * glaciate.ShardLength, capacity: 6, within: 4095},
		{name: "first byte of second record", input: "b:4096", size: 14 * glaciate.ShardLength, capacity: 6, index: 1},
		{name: "last byte of partial record", input: "b:53254", size: 13*glaciate.ShardLength + 7, capacity: 6, index: 13, within: 6},
		{name: "index independent of viewport", input: "1", size: 2 * glaciate.ShardLength, index: 1},
		{name: "byte independent of viewport", input: "b:4097", size: 2 * glaciate.ShardLength, index: 1, within: 1},
		{name: "empty input", input: "", size: glaciate.ShardLength, capacity: 6, wantErr: "enter an index"},
		{name: "negative index", input: "-1", size: glaciate.ShardLength, capacity: 6, wantErr: "enter an index"},
		{name: "negative page", input: "p:-1", size: glaciate.ShardLength, capacity: 6, wantErr: "enter an index"},
		{name: "integer overflow", input: "9223372036854775808", size: glaciate.ShardLength, capacity: 6, wantErr: "enter an index"},
		{name: "unknown prefix", input: "x:1", size: 2 * glaciate.ShardLength, capacity: 6, wantErr: "use an index"},
		{name: "non decimal input", input: "0x10", size: 20 * glaciate.ShardLength, capacity: 6, wantErr: "enter an index"},
		{name: "zero page", input: "p:0", size: 14 * glaciate.ShardLength, capacity: 6, wantErr: "page number"},
		{name: "page past last", input: "p:4", size: 14 * glaciate.ShardLength, capacity: 6, wantErr: "page number"},
		{name: "page without viewport", input: "p:1", size: glaciate.ShardLength, wantErr: "page number"},
		{name: "page with negative capacity", input: "p:1", size: glaciate.ShardLength, capacity: -1, wantErr: "page number"},
		{name: "page in empty source", input: "p:1", capacity: 6, wantErr: "page number"},
		{name: "index in empty source", input: "0", capacity: 6, wantErr: "shard index"},
		{name: "index in negative source", input: "0", size: -1, capacity: 6, wantErr: "shard index"},
		{name: "index at EOF", input: "14", size: 14 * glaciate.ShardLength, capacity: 6, wantErr: "shard index"},
		{name: "byte at EOF", input: "b:53255", size: 13*glaciate.ShardLength + 7, capacity: 6, wantErr: "byte offset"},
		{name: "byte in empty source", input: "b:0", capacity: 6, wantErr: "byte offset"},
		// These are pure integer tests: no Source, reader, or file uses these sizes.
		{name: "100 TB last index", input: "24414062499", size: 100_000_000_000_000, capacity: 100, index: 24_414_062_499},
		{name: "100 TB last page", input: "p:244140625", size: 100_000_000_000_000, capacity: 100, index: 24_414_062_400},
		{name: "100 TB last byte", input: "b:99999999999999", size: 100_000_000_000_000, capacity: 100, index: 24_414_062_499, within: 4095},
		{name: "max int64 last index", input: "2251799813685247", size: math.MaxInt64, capacity: 1, index: 2_251_799_813_685_247},
		{name: "max int64 last byte", input: "b:9223372036854775806", size: math.MaxInt64, capacity: 1, index: 2_251_799_813_685_247, within: 4094},
		{name: "max int64 last one-record page", input: "p:2251799813685248", size: math.MaxInt64, capacity: 1, index: 2_251_799_813_685_247},
		{name: "oversize capacity has one page", input: "p:1", size: math.MaxInt64, capacity: math.MaxInt64},
		{name: "page multiplication overflow is rejected", input: "p:9223372036854775807", size: math.MaxInt64, capacity: math.MaxInt64, wantErr: "page number"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			index, within, err := parseJump(tt.input, tt.size, tt.capacity)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("parseJump(%q) error = %v, want %q", tt.input, err, tt.wantErr)
				}
				return
			}
			if err != nil || index != tt.index || within != tt.within {
				t.Errorf("parseJump(%q) = %d, %d, %v; want %d, %d, nil", tt.input, index, within, err, tt.index, tt.within)
			}
		})
	}
}

func TestModelResizeReuse(t *testing.T) {
	t.Parallel()
	type step struct {
		message tea.Msg
		page    Span
		missing []Span
	}
	tests := []struct {
		name          string
		width, height int
		selected      int64
		steps         []step
	}{
		{name: "same dimensions", width: 9, height: 18, selected: 4, steps: []step{{message: tea.WindowSizeMsg{Width: 9, Height: 18}, page: Span{Count: 6}}}},
		{name: "growth reads only new trailing slots", width: 9, height: 18, selected: 4, steps: []step{{message: tea.WindowSizeMsg{Width: 12, Height: 18}, page: Span{Count: 8}, missing: []Span{{Start: 6, Count: 2}}}}},
		{name: "growth reuses shifted overlap", width: 9, height: 18, selected: 10, steps: []step{{message: tea.WindowSizeMsg{Width: 12, Height: 18}, page: Span{Start: 8, Count: 8}, missing: []Span{{Start: 12, Count: 4}}}}},
		{name: "growth may expose an uncached prefix", width: 9, height: 18, selected: 7, steps: []step{{message: tea.WindowSizeMsg{Width: 12, Height: 18}, page: Span{Count: 8}, missing: []Span{{Count: 6}}}}},
		{name: "shrink does not align backwards into unread slots", width: 12, height: 18, selected: 9, steps: []step{{message: tea.WindowSizeMsg{Width: 9, Height: 18}, page: Span{Start: 8, Count: 6}}}},
		{name: "shrink retains a short cached suffix", width: 12, height: 18, selected: 15, steps: []step{{message: tea.WindowSizeMsg{Width: 9, Height: 18}, page: Span{Start: 14, Count: 2}}, {message: tea.WindowSizeMsg{Width: 12, Height: 18}, page: Span{Start: 8, Count: 8}}}},
		{name: "fewer rows reuse the old window", width: 9, height: 18, selected: 11, steps: []step{{message: tea.WindowSizeMsg{Width: 9, Height: 17}, page: Span{Start: 9, Count: 3}}}},
		{name: "zero cells preserve cached selection without reads", width: 9, height: 18, selected: 4, steps: []step{{message: tea.WindowSizeMsg{Width: 2, Height: 18}}, {message: tea.WindowSizeMsg{Width: 9, Height: 18}, page: Span{Count: 6}}}},
		{name: "help hides and restores cached page", width: 9, height: 18, selected: 4, steps: []step{{message: modelTestText("?")}, {message: modelTestKey(tea.KeyEscape), page: Span{Count: 6}}}},
		{name: "narrow detail overlay reuses the selected singleton without reads", width: 9, height: 18, selected: 4, steps: []step{{message: modelTestKey(tea.KeyEnter), page: Span{Start: 4, Count: 1}}, {message: modelTestKey(tea.KeyEscape), page: Span{Count: 6}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := modelTestSource(t, "resize.gla", 24*glaciate.ShardLength)
			m, calls := modelTestReady(t, []Source{source}, tt.selected, tt.width, tt.height)
			for i, step := range tt.steps {
				before := len(calls.loads)
				command := modelTestUpdate(t, m, step.message)
				if m.selected != tt.selected || m.page != step.page {
					t.Fatalf("step %d selection/page = %d/%+v, want %d/%+v", i, m.selected, m.page, tt.selected, step.page)
				}
				if len(calls.loads) != before {
					t.Fatal("resize performed eager I/O")
				}
				if len(step.missing) == 0 {
					if command != nil || m.active != nil {
						t.Fatalf("step %d shrinking/cached resize scheduled an extra read", i)
					}
				} else {
					message := modelTestRunPage(t, command)
					modelTestAssertLoad(t, calls.loads[before], source, step.missing)
					if next := modelTestUpdate(t, m, message); next != nil {
						t.Fatal("resize prefetched outside its newly visible missing ranges")
					}
				}
				want := modelTestIndexes(step.page)
				if step.page.Count == 0 {
					want = []int64{tt.selected}
				}
				modelTestAssertVisible(t, m, want)
			}
		})
	}
}

func TestModelCoalescesCancelledPages(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		messages []tea.Msg
		selected int64
		page     Span
	}{
		{name: "rapid next pages collapse to latest", messages: []tea.Msg{modelTestKey(tea.KeyPgDown), modelTestKey(tea.KeyPgDown), modelTestKey(tea.KeyPgDown)}, selected: 18, page: Span{Start: 18, Count: 6}},
		{name: "returning to cancelled range does not resurrect it", messages: []tea.Msg{modelTestKey(tea.KeyPgDown), modelTestKey(tea.KeyHome)}, page: Span{Count: 6}},
		{name: "rapid resizes collapse to latest geometry", messages: []tea.Msg{tea.WindowSizeMsg{Width: 12, Height: 18}, tea.WindowSizeMsg{Width: 9, Height: 17}}, page: Span{Count: 3}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := modelTestSource(t, "coalescing.gla", 30*glaciate.ShardLength)
			m, _ := modelTestNew(t, source)
			started := make(chan modelTestLoad, 2)
			release := make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			var count atomic.Int32
			m.io.load = func(ctx context.Context, source Source, spans []Span) ([]Record, error) {
				started <- modelTestLoad{ctx: ctx, source: source, spans: slices.Clone(spans)}
				if count.Add(1) == 1 {
					select {
					case <-release:
					case <-t.Context().Done():
						return nil, t.Context().Err()
					}
				}
				// A completed OS read can still return useful-looking data after cancellation.
				return modelTestRecords(t, source, spans), nil
			}
			modelTestUpdate(t, m, tea.WindowSizeMsg{Width: 9, Height: 18})
			firstCommand := modelTestUpdate(t, m, discoveredMsg{sources: []Source{source}})
			if firstCommand == nil {
				t.Fatal("missing first page command")
			}
			firstID := m.active.id
			done := modelTestStart(firstCommand)
			first := modelTestAwait(t, started)
			modelTestAssertLoad(t, first, source, []Span{{Count: 6}})
			for _, message := range tt.messages {
				if command := modelTestUpdate(t, m, message); command != nil {
					t.Fatal("navigation launched a second page before cancelled work completed")
				}
			}
			if m.selected != tt.selected || m.page != tt.page || m.active == nil || m.active.id != firstID || !m.active.cancelled {
				t.Fatal("navigation did not retain one cancelled active request and the latest desired page")
			}
			if !errors.Is(first.ctx.Err(), context.Canceled) || count.Load() != 1 {
				t.Fatal("obsolete request was not synchronously cancelled or more work started")
			}
			unblock()
			stale := modelTestPageMessage(t, modelTestAwait(t, done))
			if len(m.visible) != 0 || m.cache.bytes != 0 {
				t.Fatal("cancelled worker changed model state before Update")
			}
			replacement := modelTestUpdate(t, m, stale)
			if replacement == nil || m.active == nil || m.active.id <= firstID || m.active.page != tt.page || m.cache.bytes != 0 || len(m.visible) != 0 {
				t.Fatal("stale data was applied or the latest coalesced page was not scheduled")
			}
			replacementID := m.active.id
			guard := viewTestRecord(29, 77, 29)
			m.cache.put(guard)
			stale.err = ErrSourceChanged
			if command := modelTestUpdate(t, m, stale); command != nil || m.active.id != replacementID {
				t.Fatal("duplicate stale completion disturbed the replacement request")
			}
			if retained, ok := m.cache.get(29); !ok || !reflect.DeepEqual(retained, guard) {
				t.Fatal("stale source-changed error invalidated the current cache")
			}
			message := modelTestRunPage(t, replacement)
			latest := modelTestAwait(t, started)
			modelTestAssertLoad(t, latest, source, []Span{tt.page})
			if count.Load() != 2 || latest.ctx.Err() != nil {
				t.Fatal("replacement was duplicated or used the cancelled request context")
			}
			if next := modelTestUpdate(t, m, message); next != nil {
				t.Fatal("coalesced completion scheduled speculative I/O")
			}
			modelTestAssertVisible(t, m, modelTestIndexes(tt.page))
		})
	}
}

func TestModelPageResultIdentity(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		mutate    func(*Model, *pageLoadedMsg)
		keepsWork bool
	}{
		{name: "different request ID", mutate: func(_ *Model, msg *pageLoadedMsg) { msg.id++ }, keepsWork: true},
		{name: "different source session", mutate: func(_ *Model, msg *pageLoadedMsg) { msg.session++ }},
		{name: "different visible range", mutate: func(_ *Model, msg *pageLoadedMsg) { msg.page.Start++ }},
		{name: "cancelled request with identical geometry", mutate: func(m *Model, _ *pageLoadedMsg) { m.active.cancelled = true; m.active.cancel() }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := modelTestSource(t, "identity.gla", 14*glaciate.ShardLength)
			m, calls := modelTestNew(t, source)
			modelTestUpdate(t, m, tea.WindowSizeMsg{Width: 9, Height: 18})
			command := modelTestUpdate(t, m, discoveredMsg{sources: []Source{source}})
			message := modelTestRunPage(t, command)
			original, id := message, m.active.id
			tt.mutate(m, &message)
			next := modelTestUpdate(t, m, message)
			if m.cache.bytes != 0 || len(m.visible) != 0 || m.pageErr != nil {
				t.Fatal("mismatched or cancelled result was installed")
			}
			if tt.keepsWork {
				if next != nil || m.active == nil || m.active.id != id || calls.loads[0].ctx.Err() != nil {
					t.Fatal("unrelated completion cancelled or replaced the real active request")
				}
				if next = modelTestUpdate(t, m, original); next != nil {
					t.Fatal("real completion emitted more work")
				}
			} else {
				if next == nil || m.active == nil || m.active.id <= id || !errors.Is(calls.loads[0].ctx.Err(), context.Canceled) {
					t.Fatal("rejected completion did not retire the old request and schedule a fresh one")
				}
				message = modelTestRunPage(t, next)
				if next = modelTestUpdate(t, m, message); next != nil {
					t.Fatal("replacement completion emitted more work")
				}
			}
			modelTestAssertVisible(t, m, []int64{0, 1, 2, 3, 4, 5})
		})
	}
}

func TestModelSourceSwitch(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		key     tea.KeyPressMsg
		pending bool
		index   int
	}{
		{name: "down selects next source", key: modelTestKey(tea.KeyDown), index: 1},
		{name: "right selects next source", key: modelTestKey(tea.KeyRight), index: 1},
		{name: "last selects empty source", key: modelTestKey(tea.KeyEnd), index: 2},
		{name: "first source clamps without invalidation", key: modelTestKey(tea.KeyUp)},
		{name: "switch waits for cancelled page completion", key: modelTestKey(tea.KeyDown), pending: true, index: 1},
		{name: "empty source also rejects old completion", key: modelTestKey(tea.KeyEnd), pending: true, index: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			sources := []Source{modelTestSource(t, "a.gla", 14*glaciate.ShardLength), modelTestSource(t, "b.gla", 10*glaciate.ShardLength), modelTestSource(t, "empty.gla", 0)}
			m, calls := modelTestReady(t, sources, 4, 9, 18)
			var old pageLoadedMsg
			if tt.pending {
				old = modelTestRunPage(t, modelTestUpdate(t, m, modelTestKey(tea.KeyPgDown)))
			}
			m.hexOffset = 32
			beforeSession, beforeBytes, beforeLoads := m.session, m.cache.bytes, len(calls.loads)
			if command := modelTestUpdate(t, m, tea.KeyPressMsg(tea.Key{Code: tea.KeyTab, Mod: tea.ModShift})); command != nil {
				t.Fatal("focus change emitted I/O")
			}
			command := modelTestUpdate(t, m, tt.key)
			if m.sourceIndex != tt.index || len(calls.loads) != beforeLoads {
				t.Fatalf("source index/eager loads = %d/%d, want %d/0", m.sourceIndex, len(calls.loads)-beforeLoads, tt.index)
			}
			if tt.index == 0 {
				if m.session != beforeSession || m.cache.bytes != beforeBytes || command != nil || m.selected != 4 || m.hexOffset != 32 {
					t.Fatal("clamped source navigation invalidated the current session")
				}
				return
			}
			if m.session != beforeSession+1 || m.selected != 0 || m.hexOffset != 0 || m.cache.bytes != 0 || len(m.visible) != 0 || m.pageErr != nil {
				t.Fatal("source switch did not reset selection, cache, and session")
			}
			if tt.pending {
				if command != nil || m.active == nil || !m.active.cancelled || !errors.Is(calls.loads[beforeLoads-1].ctx.Err(), context.Canceled) {
					t.Fatal("source switch did not coalesce behind cancelled page work")
				}
				command = modelTestUpdate(t, m, old)
				if m.cache.bytes != 0 || len(m.visible) != 0 {
					t.Fatal("old source records leaked into the new session")
				}
			}
			if tt.index == 2 {
				if command != nil || m.active != nil || m.page != (Span{}) {
					t.Fatal("empty source emitted payload I/O")
				}
				return
			}
			message := modelTestRunPage(t, command)
			modelTestAssertLoad(t, calls.loads[len(calls.loads)-1], sources[1], []Span{{Count: 6}})
			if tt.pending && message.id <= old.id || message.session != m.session {
				t.Fatal("source switch reused a request or source session ID")
			}
			if next := modelTestUpdate(t, m, message); next != nil {
				t.Fatal("new source prefetched beyond its page")
			}
			modelTestAssertVisible(t, m, []int64{0, 1, 2, 3, 4, 5})
		})
	}
}

func TestModelSourceSwitchDetailOverlay(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		pending bool
		empty   bool
	}{
		{name: "source switch in detail overlay requests selected singleton"},
		{name: "detail overlay source switch rejects cancelled grid completion", pending: true},
		{name: "empty source in detail overlay schedules no record", empty: true},
		{name: "empty detail overlay source rejects cancelled grid completion", pending: true, empty: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			sources := []Source{modelTestSource(t, "overlay-a.gla", 30*glaciate.ShardLength), modelTestSource(t, "overlay-b.gla", 10*glaciate.ShardLength), modelTestSource(t, "overlay-empty.gla", 0)}
			m, calls := modelTestReady(t, sources, 4, 19, 18)
			var old pageLoadedMsg
			var oldContext context.Context
			if tt.pending {
				old = modelTestRunPage(t, modelTestUpdate(t, m, modelTestKey(tea.KeyPgDown)))
				oldContext = calls.loads[len(calls.loads)-1].ctx
			}
			if command := modelTestUpdate(t, m, modelTestKey(tea.KeyEnter)); command != nil || m.capacity != 0 || m.page != (Span{Start: m.selected, Count: 1}) || !m.details || m.focus != "detail" {
				t.Fatal("opening detail overlay did not select exactly one record without starting a hidden grid load")
			}
			if command := modelTestUpdate(t, m, modelTestKey(tea.KeyTab)); command != nil || m.focus != "sources" || !m.details {
				t.Fatal("focus change did not retain the detail overlay")
			}
			m.hexOffset = 7
			session, generation, beforeLoads := m.session, m.generation, len(calls.loads)
			press, index, page := modelTestKey(tea.KeyDown), 1, (Span{Count: 1})
			if tt.empty {
				press, index, page = modelTestKey(tea.KeyEnd), 2, Span{}
			}
			command := modelTestUpdate(t, m, press)
			if m.sourceIndex != index || m.session != session+1 || m.selected != 0 || m.hexOffset != 0 || m.capacity != 0 || m.page != page || !m.details || m.focus != "sources" || m.pageErr != nil {
				t.Fatal("overlay source switch lost focus/layout or failed to reset source selection and session")
			}
			if m.cache.bytes != 0 || len(m.visible) != 0 || len(calls.loads) != beforeLoads {
				t.Fatal("overlay source switch retained old source data or eagerly read records")
			}
			if tt.pending {
				if command != nil || m.active == nil || !m.active.cancelled || !errors.Is(oldContext.Err(), context.Canceled) {
					t.Fatal("overlay source switch did not wait for the cancelled grid request")
				}
				command = modelTestUpdate(t, m, old)
				if m.cache.bytes != 0 || len(m.visible) != 0 {
					t.Fatal("cancelled grid completion populated the new overlay source cache")
				}
			}
			if tt.empty {
				if command != nil || m.active != nil || len(calls.loads) != beforeLoads {
					t.Fatal("empty overlay source scheduled a payload read")
				}
				return
			}
			if command == nil || m.active == nil || m.active.id <= generation || m.active.session != m.session || m.active.page != page {
				t.Fatal("overlay did not defer a fresh singleton request for the new source")
			}
			message := modelTestRunPage(t, command)
			if len(calls.loads) != beforeLoads+1 || message.page != page || message.session != m.session {
				t.Fatal("overlay issued more than one request or lost singleton/session identity")
			}
			modelTestAssertLoad(t, calls.loads[beforeLoads], sources[1], []Span{{Count: 1}})
			if m.cache.bytes != 0 || len(m.visible) != 0 {
				t.Fatal("overlay load mutated model before Update")
			}
			if next := modelTestUpdate(t, m, message); next != nil || m.active != nil || m.capacity != 0 || m.page != page || len(m.cache.entries) != 1 {
				t.Fatal("completed overlay load retained or scheduled hidden grid records")
			}
			modelTestAssertVisible(t, m, []int64{0})
			_ = m.View()
			if next := modelTestUpdate(t, m, nil); next != nil || len(calls.loads) != beforeLoads+1 {
				t.Fatal("rendering the new overlay source scheduled more records")
			}
		})
	}
}

func TestModelRefresh(t *testing.T) {
	t.Parallel()
	openErr := errors.New("metadata unavailable")
	tests := []struct {
		name         string
		old, fresh   int64
		selected     int64
		wantSelected int64
		page         Span
		err          error
	}{
		{name: "same size reloads the visible page", old: 14, fresh: 14, selected: 8, wantSelected: 8, page: Span{Start: 6, Count: 6}},
		{name: "growth fills newly visible slots", old: 2, fresh: 8, page: Span{Count: 6}},
		{name: "shrink truncates the current first page", old: 14, fresh: 2, page: Span{Count: 2}},
		{name: "shrink clamps selection inside current page", old: 14, fresh: 3, selected: 5, wantSelected: 2, page: Span{Count: 3}},
		{name: "shrink moves an old last page", old: 14, fresh: 4, selected: 13, wantSelected: 3, page: Span{Count: 4}},
		{name: "empty refreshed file has no page", old: 14},
		{name: "metadata error stops page loading", old: 14, fresh: 14, err: openErr},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := modelTestSource(t, "refresh.gla", tt.old*glaciate.ShardLength)
			fresh := modelTestSource(t, source.Path, tt.fresh*glaciate.ShardLength)
			m, calls := modelTestReady(t, []Source{source}, tt.selected, 9, 18)
			m.io.open = func(ctx context.Context, path string) (Source, error) {
				calls.opens = append(calls.opens, path)
				return fresh, tt.err
			}
			beforeSession, beforeLoads := m.session, len(calls.loads)
			command := modelTestUpdate(t, m, modelTestText("r"))
			if command == nil || m.session != beforeSession+1 || !m.refreshing || m.cache.bytes != 0 || len(m.visible) != 0 || m.pageErr != nil || len(calls.opens) != 0 {
				t.Fatal("refresh did not invalidate the session and defer metadata I/O")
			}
			message, ok := command().(refreshedMsg)
			if !ok || message.session != m.session || !m.refreshing || m.sources[0].Size != source.Size {
				t.Fatal("metadata command lost identity or mutated model before Update")
			}
			command = modelTestUpdate(t, m, message)
			if m.refreshing || !slices.Equal(calls.opens, []string{source.Path}) || len(calls.loads) != beforeLoads {
				t.Fatal("refresh completion retained refreshing state or eagerly loaded records")
			}
			if tt.err != nil {
				if !errors.Is(m.pageErr, tt.err) || command != nil || m.sources[0].Size != source.Size {
					t.Fatal("failed metadata refresh changed the source or started page I/O")
				}
				return
			}
			if m.selected != tt.wantSelected || m.page != tt.page || m.sources[0].Size != fresh.Size {
				t.Fatalf("refreshed selection/page/size = %d/%+v/%d, want %d/%+v/%d", m.selected, m.page, m.sources[0].Size, tt.wantSelected, tt.page, fresh.Size)
			}
			if tt.page.Count == 0 {
				if command != nil {
					t.Fatal("empty refreshed source scheduled a read")
				}
				return
			}
			loaded := modelTestRunPage(t, command)
			modelTestAssertLoad(t, calls.loads[beforeLoads], fresh, []Span{tt.page})
			if next := modelTestUpdate(t, m, loaded); next != nil {
				t.Fatal("refreshed page scheduled speculative I/O")
			}
			modelTestAssertVisible(t, m, modelTestIndexes(tt.page))
		})
	}
}

func TestModelRefreshResultIdentity(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		newFirst bool
		switchTo bool
	}{
		{name: "older refresh finishes first"},
		{name: "older refresh finishes last", newFirst: true},
		{name: "refresh finishes after switching sources", switchTo: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			sources := []Source{modelTestSource(t, "identity-a.gla", 14*glaciate.ShardLength), modelTestSource(t, "identity-b.gla", 10*glaciate.ShardLength)}
			m, _ := modelTestReady(t, sources, 0, 9, 18)
			version := int64(14)
			m.io.open = func(context.Context, string) (Source, error) {
				version++
				return modelTestSource(t, sources[0].Path, version*glaciate.ShardLength), nil
			}
			old := modelTestUpdate(t, m, modelTestText("r"))().(refreshedMsg)
			if tt.switchTo {
				modelTestUpdate(t, m, tea.KeyPressMsg(tea.Key{Code: tea.KeyTab, Mod: tea.ModShift}))
				command := modelTestUpdate(t, m, modelTestKey(tea.KeyDown))
				id, session := m.active.id, m.session
				if next := modelTestUpdate(t, m, old); next != nil || m.refreshing || m.sourceIndex != 1 || m.sources[1].Size != sources[1].Size || m.active.id != id || m.session != session {
					t.Fatal("old refresh changed the switched source or its pending page")
				}
				modelTestUpdate(t, m, modelTestRunPage(t, command))
				return
			}
			fresh := modelTestUpdate(t, m, modelTestText("r"))().(refreshedMsg)
			if fresh.session <= old.session {
				t.Fatal("successive refreshes did not advance source session IDs")
			}
			var command tea.Cmd
			if tt.newFirst {
				command = modelTestUpdate(t, m, fresh)
				id := m.active.id
				if next := modelTestUpdate(t, m, old); next != nil || m.active.id != id {
					t.Fatal("late old refresh disturbed a new page request")
				}
			} else {
				if next := modelTestUpdate(t, m, old); next != nil || !m.refreshing || m.sources[0].Size != sources[0].Size {
					t.Fatal("superseded refresh was applied")
				}
				command = modelTestUpdate(t, m, fresh)
			}
			if m.sources[0].Size != fresh.source.Size || m.refreshing || m.session != fresh.session {
				t.Fatal("latest refresh was not installed")
			}
			if next := modelTestUpdate(t, m, modelTestRunPage(t, command)); next != nil {
				t.Fatal("latest refreshed page emitted more work")
			}
		})
	}
}

func TestModelRefreshPendingPage(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		metadataFirst bool
	}{
		{name: "cancelled page finishes before metadata"},
		{name: "metadata finishes before cancelled page", metadataFirst: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := modelTestSource(t, "pending-refresh.gla", 20*glaciate.ShardLength)
			m, calls := modelTestReady(t, []Source{source}, 0, 9, 18)
			old := modelTestRunPage(t, modelTestUpdate(t, m, modelTestKey(tea.KeyPgDown)))
			oldContext := calls.loads[len(calls.loads)-1].ctx
			refresh := modelTestUpdate(t, m, modelTestText("r"))
			if !errors.Is(oldContext.Err(), context.Canceled) || m.active == nil || !m.active.cancelled {
				t.Fatal("refresh did not cancel the active page")
			}
			metadata := refresh().(refreshedMsg)
			first, second := tea.Msg(old), tea.Msg(metadata)
			if tt.metadataFirst {
				first, second = second, first
			}
			if command := modelTestUpdate(t, m, first); command != nil {
				t.Fatal("replacement started before both old work and metadata completed")
			}
			command := modelTestUpdate(t, m, second)
			if command == nil || m.active == nil || m.active.id <= old.id || m.active.session != metadata.session || m.cache.bytes != 0 || len(m.visible) != 0 {
				t.Fatal("refresh applied stale page data or failed to issue one replacement")
			}
			message := modelTestRunPage(t, command)
			modelTestAssertLoad(t, calls.loads[len(calls.loads)-1], source, []Span{{Start: 6, Count: 6}})
			if next := modelTestUpdate(t, m, message); next != nil {
				t.Fatal("replacement emitted extra work")
			}
		})
	}
}

func TestModelPageErrors(t *testing.T) {
	t.Parallel()
	readErr := errors.New("device read failed")
	validationErr := errors.New("record checksum is invalid")
	tests := []struct {
		name       string
		err        error
		recordErr  error
		records    []int64
		invalidate bool
		retry      bool
	}{
		{name: "I/O failure preserves cached data and stops retries", err: readErr},
		{name: "partial I/O failure preserves returned records", err: readErr, records: []int64{1, 3}},
		{name: "record validation is nonfatal", recordErr: validationErr, records: []int64{1, 3, 4, 5}},
		{name: "source change invalidates every cached page", err: fmt.Errorf("changed during load: %w", ErrSourceChanged), records: []int64{1, 3}, invalidate: true},
		{name: "source change takes precedence over cancellation", err: errors.Join(context.Canceled, ErrSourceChanged), records: []int64{1}, invalidate: true},
		{name: "request cancellation never installs returned data", err: context.Canceled, records: []int64{1}, retry: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := modelTestSource(t, "errors.gla", 14*glaciate.ShardLength)
			m, calls := modelTestNew(t, source)
			for _, index := range []int64{0, 2, 9} {
				m.cache.put(modelTestRecords(t, source, []Span{{Start: index, Count: 1}})[0])
			}
			m.io.load = func(ctx context.Context, source Source, spans []Span) ([]Record, error) {
				calls.loads = append(calls.loads, modelTestLoad{ctx: ctx, source: source, spans: slices.Clone(spans)})
				var records []Record
				for _, index := range tt.records {
					record := modelTestRecords(t, source, []Span{{Start: index, Count: 1}})[0]
					record.Err = tt.recordErr
					records = append(records, record)
				}
				return records, tt.err
			}
			modelTestUpdate(t, m, tea.WindowSizeMsg{Width: 9, Height: 18})
			message := modelTestRunPage(t, modelTestUpdate(t, m, discoveredMsg{sources: []Source{source}}))
			modelTestAssertLoad(t, calls.loads[0], source, []Span{{Start: 1, Count: 1}, {Start: 3, Count: 3}})
			command := modelTestUpdate(t, m, message)
			if (command != nil) != tt.retry || (m.active != nil) != tt.retry || !errors.Is(calls.loads[0].ctx.Err(), context.Canceled) {
				t.Fatal("page failure did not retire its request or used the wrong retry policy")
			}
			if tt.invalidate {
				if m.cache.bytes != 0 || len(m.visible) != 0 || !errors.Is(m.pageErr, ErrSourceChanged) || !strings.Contains(m.pageErr.Error(), "refresh") {
					t.Fatal("source change retained cache entries or failed to request a refresh")
				}
			} else {
				want := []int64{0, 2}
				if !tt.retry {
					want = append(want, tt.records...)
				}
				slices.Sort(want)
				modelTestAssertVisible(t, m, want)
				if _, ok := m.cache.get(9); !ok {
					t.Fatal("ordinary read error invalidated an unrelated cached page")
				}
				if tt.retry || tt.err == nil {
					if m.pageErr != nil {
						t.Errorf("page error = %v, want nil", m.pageErr)
					}
				} else if !errors.Is(m.pageErr, tt.err) {
					t.Errorf("page error = %v, want %v", m.pageErr, tt.err)
				}
				if tt.recordErr != nil {
					for _, index := range tt.records {
						if !errors.Is(m.visible[index].Err, tt.recordErr) {
							t.Errorf("record %d lost its nonfatal validation error", index)
						}
					}
				}
			}
			_ = m.View()
			if next := modelTestUpdate(t, m, nil); next != nil || len(calls.loads) != 1 {
				t.Fatal("error rendering or an unrelated update retried the page")
			}
		})
	}
}

func TestModelClosePreventsLateWork(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		kind string
	}{
		{name: "scheduled discovery", kind: "discover"},
		{name: "scheduled page load", kind: "load"},
		{name: "scheduled metadata refresh", kind: "refresh"},
		{name: "scheduled scan", kind: "scan"},
		{name: "scheduled scan cadence timer", kind: "timer"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := modelTestSource(t, "late-work.gla", 130*glaciate.ShardLength)
			var m *Model
			var calls *modelTestIO
			var command tea.Cmd
			switch tt.kind {
			case "discover":
				m, calls = modelTestNew(t, source)
				command = m.Init()
			case "load":
				m, calls = modelTestNew(t, source)
				modelTestUpdate(t, m, tea.WindowSizeMsg{Width: 9, Height: 18})
				command = modelTestUpdate(t, m, discoveredMsg{sources: []Source{source}})
			default:
				m, calls = modelTestReady(t, []Source{source}, 0, 9, 18)
				switch tt.kind {
				case "refresh":
					command = modelTestUpdate(t, m, modelTestText("r"))
				case "scan", "timer":
					command = modelTestUpdate(t, m, modelTestText("s"))
					if tt.kind == "timer" {
						command = modelTestUpdate(t, m, modelTestRunScan(t, command))
					}
				}
			}
			if command == nil {
				t.Fatal("test did not schedule its target command")
			}
			beforeDiscovery, beforeOpens, beforeLoads, beforeScans := calls.discoveries, len(calls.opens), len(calls.loads), len(calls.scans)
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
			if err := m.Close(); err != nil || !errors.Is(m.ctx.Err(), context.Canceled) {
				t.Fatalf("repeated Close/context = %v/%v", err, m.ctx.Err())
			}
			for _, message := range modelTestMessages(command) {
				switch message.(type) {
				case discoveredMsg, pageLoadedMsg, refreshedMsg, scanLoadedMsg, scanTickMsg:
					t.Errorf("closed scope ran a scheduled command and returned %T", message)
				}
			}
			modelTestMessages(m.Init())
			modelTestMessages(modelTestUpdate(t, m, modelTestText("r")))
			modelTestMessages(modelTestUpdate(t, m, modelTestText("s")))
			modelTestMessages(modelTestUpdate(t, m, tea.WindowSizeMsg{Width: 12, Height: 18}))
			if calls.discoveries != beforeDiscovery || len(calls.opens) != beforeOpens || len(calls.loads) != beforeLoads || len(calls.scans) != beforeScans {
				t.Fatal("commands invoked or created after Close started new I/O")
			}
			if message := m.scope.wrap(func() tea.Msg { t.Error("closed scope ran new work"); return true })(); message != nil {
				t.Errorf("closed scope returned %T, want nil", message)
			}
		})
	}
}

func TestModelCloseWaitsForCleanup(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		kind string
	}{
		{name: "discovery", kind: "discover"},
		{name: "page load", kind: "load"},
		{name: "metadata refresh", kind: "refresh"},
		{name: "scan", kind: "scan"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := modelTestSource(t, "cleanup.gla", 130*glaciate.ShardLength)
			var m *Model
			if tt.kind == "discover" || tt.kind == "load" {
				m, _ = modelTestNew(t, source)
			} else {
				m, _ = modelTestReady(t, []Source{source}, 0, 9, 18)
			}
			started := make(chan context.Context, 1)
			cancelled, cleaned, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			var workCount atomic.Int32
			work := func(ctx context.Context) {
				workCount.Add(1)
				started <- ctx
				<-ctx.Done()
				close(cancelled)
				select {
				case <-release:
				case <-t.Context().Done():
				}
				close(cleaned)
			}
			var command tea.Cmd
			switch tt.kind {
			case "discover":
				m.io.discover = func(ctx context.Context, _ []string) ([]Source, []error) { work(ctx); return nil, []error{ctx.Err()} }
				command = m.Init()
			case "load":
				m.io.load = func(ctx context.Context, _ Source, _ []Span) ([]Record, error) { work(ctx); return nil, ctx.Err() }
				modelTestUpdate(t, m, tea.WindowSizeMsg{Width: 9, Height: 18})
				command = modelTestUpdate(t, m, discoveredMsg{sources: []Source{source}})
			case "refresh":
				m.io.open = func(ctx context.Context, _ string) (Source, error) { work(ctx); return Source{}, ctx.Err() }
				command = modelTestUpdate(t, m, modelTestText("r"))
			case "scan":
				m.io.scan = func(ctx context.Context, _ Source, _ Span) (ScanCounts, error) {
					work(ctx)
					return ScanCounts{}, ctx.Err()
				}
				command = modelTestUpdate(t, m, modelTestText("s"))
			}
			if command == nil {
				t.Fatal("test did not schedule work")
			}
			finished := make(chan []tea.Msg, 1)
			go func() { finished <- modelTestMessages(command) }()
			ctx := modelTestAwait(t, started)
			closed := make(chan error, 1)
			go func() { closed <- m.Close() }()
			modelTestAwait(t, cancelled)
			if !errors.Is(ctx.Err(), context.Canceled) {
				t.Fatal("Close did not cancel the running command context")
			}
			select {
			case err := <-closed:
				t.Fatalf("Close returned before command-owned cleanup was released: %v", err)
			default:
			}
			unblock()
			if err := modelTestAwait(t, closed); err != nil {
				t.Fatal(err)
			}
			select {
			case <-cleaned:
			default:
				t.Fatal("Close returned before cleanup finished")
			}
			modelTestAwait(t, finished)
			modelTestMessages(command)
			if workCount.Load() != 1 {
				t.Fatal("a command started again after scope cleanup")
			}
		})
	}
}

func TestModelQuit(t *testing.T) {
	t.Parallel()
	ctrlC := tea.KeyPressMsg(tea.Key{Code: 'c', Mod: tea.ModCtrl})
	tests := []struct {
		name   string
		key    tea.KeyPressMsg
		prompt bool
		quit   bool
	}{
		{name: "q quits", key: modelTestText("q"), quit: true},
		{name: "control c quits", key: ctrlC, quit: true},
		{name: "control c quits from jump prompt", key: ctrlC, prompt: true, quit: true},
		{name: "q in prompt is not a global quit", key: modelTestText("q"), prompt: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := modelTestSource(t, "quit.gla", 14*glaciate.ShardLength)
			m, calls := modelTestReady(t, []Source{source}, 0, 9, 18)
			if scan := modelTestUpdate(t, m, modelTestText("s")); scan == nil {
				t.Fatal("missing pending scan")
			}
			scanContext := m.scan.ctx
			pending := modelTestRunPage(t, modelTestUpdate(t, m, modelTestKey(tea.KeyPgDown)))
			pageContext := calls.loads[len(calls.loads)-1].ctx
			m.jumpOpen = tt.prompt
			command := modelTestUpdate(t, m, tt.key)
			if m.quitting != tt.quit || (command != nil) != tt.quit {
				t.Fatalf("quitting/command = %v/%v, want %v/%v", m.quitting, command != nil, tt.quit, tt.quit)
			}
			if !tt.quit {
				if m.ctx.Err() != nil || pageContext.Err() != nil || scanContext.Err() != nil || !m.jumpOpen {
					t.Fatal("prompt input cancelled background work")
				}
				return
			}
			if _, ok := command().(tea.QuitMsg); !ok {
				t.Fatal("quit did not emit Bubble Tea's quit message")
			}
			if !errors.Is(m.ctx.Err(), context.Canceled) || !errors.Is(pageContext.Err(), context.Canceled) || !errors.Is(scanContext.Err(), context.Canceled) {
				t.Fatal("quit did not cancel root, page, and scan contexts")
			}
			width, height, bytes := m.width, m.height, m.cache.bytes
			for _, message := range []tea.Msg{tea.WindowSizeMsg{Width: 120, Height: 30}, pending, modelTestText("r"), discoveredMsg{}} {
				if next := modelTestUpdate(t, m, message); next != nil {
					t.Fatalf("quitting model handled %T", message)
				}
			}
			if m.width != width || m.height != height || m.cache.bytes != bytes {
				t.Fatal("messages mutated a quitting model")
			}
		})
	}
}

func modelTestScanSource(t *testing.T, complete, tail int, corrupt, framing []int) Source {
	t.Helper()
	length := complete*glaciate.ShardLength + tail
	if complete < 0 || tail < 0 || tail >= glaciate.ShardLength || length > modelTestMaxSize {
		t.Fatalf("scan fixture size %d exceeds small-fixture bounds", length)
	}
	data := make([]byte, length)
	for offset := 0; offset < length; offset += glaciate.ShardLength {
		copy(data[offset:], readerTestShard(uint8(offset/glaciate.ShardLength), 42))
	}
	for _, index := range corrupt {
		data[index*glaciate.ShardLength+glaciate.ShardTelomeresLength+17] ^= 1
	}
	for _, index := range framing {
		data[index*glaciate.ShardLength] = '!'
	}
	path := filepath.Join(t.TempDir(), "scan.gla")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	source, err := OpenSource(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	return source
}

func modelTestAddCounts(a, b ScanCounts) ScanCounts {
	return ScanCounts{Valid: a.Valid + b.Valid, Corrupt: a.Corrupt + b.Corrupt, Incomplete: a.Incomplete + b.Incomplete, Bytes: a.Bytes + b.Bytes}
}

func TestModelScanProgress(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name           string
		complete, tail int
		corrupt        []int
		framing        []int
		chunks         []ScanCounts
	}{
		{name: "valid records advance in bounded chunks", complete: 130, chunks: []ScanCounts{{Valid: 128, Bytes: 128 * glaciate.ShardLength}, {Valid: 2, Bytes: 2 * glaciate.ShardLength}}},
		{name: "bad checksums do not stop later records or chunks", complete: 130, corrupt: []int{0, 127, 128, 129}, chunks: []ScanCounts{{Valid: 126, Corrupt: 2, Bytes: 128 * glaciate.ShardLength}, {Corrupt: 2, Bytes: 2 * glaciate.ShardLength}}},
		{name: "partial tail contributes actual bytes", complete: 129, tail: 7, chunks: []ScanCounts{{Valid: 128, Bytes: 128 * glaciate.ShardLength}, {Valid: 1, Incomplete: 1, Bytes: glaciate.ShardLength + 7}}},
		{name: "bad and incomplete records remain nonfatal", complete: 129, tail: 17, corrupt: []int{0, 128}, chunks: []ScanCounts{{Valid: 127, Corrupt: 1, Bytes: 128 * glaciate.ShardLength}, {Corrupt: 1, Incomplete: 1, Bytes: glaciate.ShardLength + 17}}},
		{name: "framing warnings do not become checksum failures", complete: 130, framing: []int{0, 128}, chunks: []ScanCounts{{Valid: 128, Bytes: 128 * glaciate.ShardLength}, {Valid: 2, Bytes: 2 * glaciate.ShardLength}}},
		{name: "only an incomplete record", tail: 9, chunks: []ScanCounts{{Incomplete: 1, Bytes: 9}}},
		{name: "empty source completes without inventing a record", chunks: []ScanCounts{{}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := modelTestScanSource(t, tt.complete, tt.tail, tt.corrupt, tt.framing)
			m, calls := modelTestReady(t, []Source{source}, 0, 9, 18)
			m.io.scan = func(ctx context.Context, got Source, span Span) (ScanCounts, error) {
				calls.scans = append(calls.scans, modelTestScan{source: got, span: span})
				if got.Size > modelTestMaxSize || span.Count > 128 {
					t.Fatal("scan exceeded bounded fixture or chunk size")
				}
				return ScanRange(ctx, got, span)
			}
			visible, bytes, entries := maps.Clone(m.visible), m.cache.bytes, len(m.cache.entries)
			command := modelTestUpdate(t, m, modelTestText("s"))
			if command == nil || !m.scan.running || !m.scan.inFlight || m.scan.due || len(calls.scans) != 0 || m.scan.counts != (ScanCounts{}) {
				t.Fatal("scan action did not defer its first bounded chunk")
			}
			var total ScanCounts
			var next int64
			for i, want := range tt.chunks {
				message := modelTestRunScan(t, command)
				wantSpan := Span{Start: next, Count: min(int64(128), RecordCount(source.Size)-next)}
				if len(calls.scans) != i+1 || calls.scans[i].span != wantSpan || calls.scans[i].source.Path != source.Path || message.counts != want || message.err != nil {
					t.Fatalf("chunk %d request/result = %+v/%+v/%v, want %+v/%+v/nil", i, calls.scans[i], message.counts, message.err, wantSpan, want)
				}
				if m.scan.counts != total || m.scan.next != next {
					t.Fatal("scan worker mutated progress before Update")
				}
				command = modelTestUpdate(t, m, message)
				total = modelTestAddCounts(total, want)
				next += want.Valid + want.Corrupt + want.Incomplete
				if m.scan.counts != total || m.scan.next != next || m.scan.err != nil || m.scan.inFlight {
					t.Fatalf("chunk %d cumulative progress = %+v at %d, want %+v at %d", i, m.scan.counts, m.scan.next, total, next)
				}
				if i+1 == len(tt.chunks) {
					if command != nil || m.scan.running || !errors.Is(m.scan.ctx.Err(), context.Canceled) {
						t.Fatal("completed scan retained work or a live context")
					}
					break
				}
				if command == nil || !m.scan.running || m.scan.due {
					t.Fatal("progress did not schedule a cadence message before the next chunk")
				}
				if duplicate := modelTestUpdate(t, m, nil); duplicate != nil {
					t.Fatal("unrelated update bypassed scan cadence")
				}
				if stale := modelTestUpdate(t, m, scanTickMsg{id: m.scan.id - 1}); stale != nil || m.scan.due {
					t.Fatal("stale scan tick scheduled work")
				}
				// Inject the cadence event; do not sleep or execute a real-time timer.
				command = modelTestUpdate(t, m, scanTickMsg{id: m.scan.id})
				if command == nil || !m.scan.inFlight || m.scan.due || len(calls.scans) != i+1 {
					t.Fatal("cadence did not defer exactly one next chunk")
				}
			}
			if next != RecordCount(source.Size) || !strings.Contains(m.scanLabel(), "complete") || !strings.Contains(m.scanLabel(), fmt.Sprintf("%d valid / %d bad CRC / %d incomplete", total.Valid, total.Corrupt, total.Incomplete)) || !strings.Contains(m.scanLabel(), fmt.Sprintf("%d bytes", total.Bytes)) {
				t.Errorf("completed scan label/progress is inaccurate: %q", m.scanLabel())
			}
			if !reflect.DeepEqual(visible, m.visible) || m.cache.bytes != bytes || len(m.cache.entries) != entries {
				t.Fatal("scan retained payloads or changed the foreground cache")
			}
		})
	}
}

func TestModelScanStop(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name              string
		inFlight          bool
		restartBeforeTick bool
	}{
		{name: "stop cancels an in flight chunk and drains partial counts", inFlight: true},
		{name: "stop cancels a pending cadence timer"},
		{name: "old timer cannot affect a restarted scan", restartBeforeTick: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			source := modelTestSource(t, "stop-scan.gla", 130*glaciate.ShardLength)
			m, _ := modelTestReady(t, []Source{source}, 0, 9, 18)
			started := make(chan context.Context, 1)
			counts := ScanCounts{Valid: 127, Corrupt: 1, Bytes: 128 * glaciate.ShardLength}
			if tt.inFlight {
				counts = ScanCounts{Valid: 2, Corrupt: 1, Bytes: 3 * glaciate.ShardLength}
			}
			m.io.scan = func(ctx context.Context, _ Source, _ Span) (ScanCounts, error) {
				if tt.inFlight {
					started <- ctx
					<-ctx.Done()
					return counts, ctx.Err()
				}
				return counts, nil
			}
			command := modelTestUpdate(t, m, modelTestText("s"))
			id, scanContext := m.scan.id, m.scan.ctx
			var message scanLoadedMsg
			var timer tea.Cmd
			if tt.inFlight {
				done := modelTestStart(command)
				modelTestAwait(t, started)
				if next := modelTestUpdate(t, m, modelTestText("s")); next != nil || m.scan.running || !m.scan.inFlight {
					t.Fatal("stop did not cancel and drain the active scan")
				}
				if next := modelTestUpdate(t, m, modelTestText("s")); next != nil || m.scan.id != id {
					t.Fatal("restart overlapped a scan chunk that has not completed")
				}
				message = modelTestAwait(t, done).(scanLoadedMsg)
				if next := modelTestUpdate(t, m, message); next != nil {
					t.Fatal("stopped chunk scheduled more work")
				}
			} else {
				message = modelTestRunScan(t, command)
				timer = modelTestUpdate(t, m, message)
				if timer == nil {
					t.Fatal("progress did not schedule a cadence timer")
				}
				if next := modelTestUpdate(t, m, modelTestText("s")); next != nil {
					t.Fatal("stop scheduled another scan chunk")
				}
			}
			if m.scan.running || m.scan.inFlight || m.scan.counts != counts || m.scan.err != nil || !errors.Is(scanContext.Err(), context.Canceled) || !strings.Contains(m.scanLabel(), "stopped") {
				t.Fatal("stop lost partial progress, reported cancellation as fatal, or retained a live scan")
			}
			if !tt.restartBeforeTick && timer != nil {
				if next := modelTestUpdate(t, m, timer()); next != nil || m.scan.running {
					t.Fatal("cancelled cadence timer restarted a stopped scan")
				}
			}
			command = modelTestUpdate(t, m, modelTestText("s"))
			if command == nil || m.scan.id <= id || !m.scan.running || !m.scan.inFlight || m.scan.next != 0 || m.scan.counts != (ScanCounts{}) || m.scan.ctx.Err() != nil {
				t.Fatal("restart did not create a new independent scan with empty counts")
			}
			newID := m.scan.id
			if tt.restartBeforeTick {
				if next := modelTestUpdate(t, m, timer()); next != nil || m.scan.id != newID || m.scan.due {
					t.Fatal("cancelled old timer affected the new scan")
				}
			}
			if next := modelTestUpdate(t, m, message); next != nil || m.scan.id != newID || !m.scan.inFlight || m.scan.counts != (ScanCounts{}) {
				t.Fatal("old scan completion changed the restarted scan")
			}
		})
	}
}

func TestModelScanErrors(t *testing.T) {
	t.Parallel()
	readErr := errors.New("scan read failed")
	tests := []struct {
		name       string
		err        error
		background bool
		invalidate bool
	}{
		{name: "I/O failure retains counts and foreground cache", err: readErr},
		{name: "source change invalidates current source cache", err: fmt.Errorf("scan: %w", ErrSourceChanged), invalidate: true},
		{name: "source change on a background source preserves current source", err: ErrSourceChanged, background: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			sources := []Source{modelTestSource(t, "scan-error-a.gla", 130*glaciate.ShardLength), modelTestSource(t, "scan-error-b.gla", 14*glaciate.ShardLength)}
			m, _ := modelTestReady(t, sources, 0, 9, 18)
			counts := ScanCounts{Valid: 2, Corrupt: 1, Bytes: 3 * glaciate.ShardLength}
			m.io.scan = func(context.Context, Source, Span) (ScanCounts, error) { return counts, tt.err }
			message := modelTestRunScan(t, modelTestUpdate(t, m, modelTestText("s")))
			if tt.background {
				modelTestUpdate(t, m, tea.KeyPressMsg(tea.Key{Code: tea.KeyTab, Mod: tea.ModShift}))
				command := modelTestUpdate(t, m, modelTestKey(tea.KeyDown))
				modelTestUpdate(t, m, modelTestRunPage(t, command))
			}
			visible, bytes := maps.Clone(m.visible), m.cache.bytes
			if command := modelTestUpdate(t, m, message); command != nil || m.scan.running || m.scan.inFlight || m.scan.counts != counts || m.scan.next != 3 || !errors.Is(m.scan.err, tt.err) || !errors.Is(m.scan.ctx.Err(), context.Canceled) {
				t.Fatal("fatal scan error did not stop cleanly with its partial counts")
			}
			if tt.invalidate {
				if m.cache.bytes != 0 || len(m.visible) != 0 || !errors.Is(m.pageErr, ErrSourceChanged) || !strings.Contains(m.pageErr.Error(), "refresh") {
					t.Error("scan detected a changed current source but left stale cached records usable instead of requiring refresh")
				}
			} else if m.cache.bytes != bytes || !reflect.DeepEqual(visible, m.visible) || m.pageErr != nil {
				t.Error("unrelated scan failure invalidated foreground records")
			}
			if !strings.Contains(m.scanLabel(), tt.err.Error()) {
				t.Errorf("scan status omitted fatal error: %q", m.scanLabel())
			}
			if command := modelTestUpdate(t, m, scanTickMsg{id: m.scan.id}); command != nil {
				t.Fatal("fatal scan error was retried automatically")
			}
		})
	}
}

func TestModelScanPagePriority(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		kind string
	}{
		{name: "initial page has priority over starting a scan", kind: "queued"},
		{name: "new page has priority over due scan continuation", kind: "continuation"},
		{name: "page can start while a scan result is pending", kind: "inflight"},
		{name: "source navigation keeps background scan but prioritizes new source page", kind: "source"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			sources := []Source{modelTestSource(t, "priority-a.gla", 130*glaciate.ShardLength), modelTestSource(t, "priority-b.gla", 14*glaciate.ShardLength)}
			var m *Model
			var calls *modelTestIO
			var pageCommand tea.Cmd
			var command tea.Cmd
			wantScan := Span{Start: 128, Count: 2}
			wantSource := sources[0]
			wantPage := Span{Start: 6, Count: 6}
			if tt.kind == "queued" {
				m, calls = modelTestNew(t, sources...)
				modelTestUpdate(t, m, tea.WindowSizeMsg{Width: 9, Height: 18})
				pageCommand = modelTestUpdate(t, m, discoveredMsg{sources: slices.Clone(sources)})
				if scan := modelTestUpdate(t, m, modelTestText("s")); scan != nil || !m.scan.running || !m.scan.due || m.scan.inFlight {
					t.Fatal("scan did not queue behind the foreground page")
				}
				wantScan, wantPage = Span{Count: 128}, Span{Count: 6}
			} else {
				m, calls = modelTestReady(t, sources, 0, 9, 18)
				scan := modelTestUpdate(t, m, modelTestText("s"))
				id, ctx := m.scan.id, m.scan.ctx
				if tt.kind != "inflight" {
					if timer := modelTestUpdate(t, m, modelTestRunScan(t, scan)); timer == nil {
						t.Fatal("first scan chunk did not schedule cadence")
					}
				}
				if tt.kind == "source" {
					modelTestUpdate(t, m, tea.KeyPressMsg(tea.Key{Code: tea.KeyTab, Mod: tea.ModShift}))
					pageCommand = modelTestUpdate(t, m, modelTestKey(tea.KeyDown))
					wantSource, wantPage = sources[1], Span{Count: 6}
				} else {
					pageCommand = modelTestUpdate(t, m, modelTestKey(tea.KeyPgDown))
				}
				if pageCommand == nil || m.scan.id != id || ctx.Err() != nil || !m.scan.running || m.scan.source.Path != sources[0].Path {
					t.Fatal("foreground navigation blocked on or reset the scan")
				}
				if tt.kind == "inflight" {
					if timer := modelTestUpdate(t, m, modelTestRunScan(t, scan)); timer == nil {
						t.Fatal("pending scan result did not report progress while page was pending")
					}
				}
				if command = modelTestUpdate(t, m, scanTickMsg{id: id}); command != nil || !m.scan.due || m.scan.inFlight {
					t.Fatal("due scan continuation ran ahead of the pending page")
				}
			}
			beforeScans := len(calls.scans)
			if pageCommand == nil {
				t.Fatal("foreground page was not scheduled")
			}
			page := modelTestRunPage(t, pageCommand)
			modelTestAssertLoad(t, calls.loads[len(calls.loads)-1], wantSource, []Span{wantPage})
			if len(calls.scans) != beforeScans {
				t.Fatal("page command performed scan I/O")
			}
			command = modelTestUpdate(t, m, page)
			if command == nil || m.active != nil || !m.scan.inFlight || m.scan.due || len(calls.scans) != beforeScans {
				t.Fatal("finished foreground page did not release one deferred scan chunk")
			}
			modelTestAssertVisible(t, m, modelTestIndexes(wantPage))
			countsBefore := m.scan.counts
			message := modelTestRunScan(t, command)
			last := calls.scans[len(calls.scans)-1]
			if len(calls.scans) != beforeScans+1 || last.source.Path != sources[0].Path || last.span != wantScan || m.scan.counts != countsBefore {
				t.Fatal("resumed scan used the wrong source/range or mutated progress outside Update")
			}
			modelTestUpdate(t, m, message)
			modelTestAssertVisible(t, m, modelTestIndexes(wantPage))
		})
	}
}

func TestModelRefreshScanCancellation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		background bool
	}{
		{name: "refresh cancels scan of the current source"},
		{name: "refresh does not cancel another source scan", background: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			sources := []Source{modelTestSource(t, "refresh-scan-a.gla", 130*glaciate.ShardLength), modelTestSource(t, "refresh-scan-b.gla", 14*glaciate.ShardLength)}
			m, calls := modelTestReady(t, sources, 0, 9, 18)
			if command := modelTestUpdate(t, m, modelTestText("s")); command == nil {
				t.Fatal("scan did not start")
			}
			id, ctx := m.scan.id, m.scan.ctx
			index := 0
			if tt.background {
				modelTestUpdate(t, m, tea.KeyPressMsg(tea.Key{Code: tea.KeyTab, Mod: tea.ModShift}))
				command := modelTestUpdate(t, m, modelTestKey(tea.KeyDown))
				modelTestUpdate(t, m, modelTestRunPage(t, command))
				index = 1
			}
			command := modelTestUpdate(t, m, modelTestText("r"))
			if command == nil || m.scan.id != id || m.scan.running != tt.background || (ctx.Err() == nil) != tt.background || len(calls.opens) != 0 {
				t.Fatal("refresh used the wrong per-source scan cancellation scope or eagerly opened metadata")
			}
			message := command().(refreshedMsg)
			if !slices.Equal(calls.opens, []string{sources[index].Path}) || message.session != m.session {
				t.Fatal("refresh opened the wrong source or lost its session ID")
			}
		})
	}
}
