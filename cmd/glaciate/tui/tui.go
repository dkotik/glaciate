package tui

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"

	"charm.land/bubbles/v2/key"
	tea "charm.land/bubbletea/v2"
	"github.com/dkotik/glaciate"
	"github.com/nicksnyder/go-i18n/v2/i18n"
	"golang.org/x/text/language"
)

type operations struct {
	discover func(context.Context, []string) ([]Source, []error)
	open     func(context.Context, string) (Source, error)
	load     func(context.Context, Source, []Span) ([]Record, error)
	scan     func(context.Context, Source, Span) (ScanCounts, error)
}

type discoveredMsg struct {
	sources []Source
	errors  []error
}

type refreshedMsg struct {
	session uint64
	source  Source
	err     error
}

type pageRequest struct {
	id, session uint64
	page        Span
	cancel      context.CancelFunc
	cancelled   bool
}

type pageLoadedMsg struct {
	id, session uint64
	page        Span
	records     []Record
	err         error
}

type scanState struct {
	id                uint64
	source            Source
	counts            ScanCounts
	next              int64
	running, inFlight bool
	due               bool
	ctx               context.Context
	cancel            context.CancelFunc
	err               error
}

type scanLoadedMsg struct {
	id     uint64
	counts ScanCounts
	err    error
}

type scanTickMsg struct{ id uint64 }

// Model owns all UI state. File access occurs only in commands returned by Init
// or Update, and commands return immutable results rather than mutating Model.
type Model struct {
	ctx    context.Context
	cancel context.CancelFunc
	scope  *commandScope
	io     operations
	paths  []string

	sources         []Source
	sourceIndex     int
	discovering     bool
	discoveryErrors []error
	refreshing      bool
	session         uint64
	generation      uint64
	width, height   int
	selected        int64
	capacity        int64
	page            Span
	visible         map[int64]Record
	cache           recordCache
	active          *pageRequest
	pageErr         error

	focus     string
	details   bool
	help      bool
	hexOffset int
	jumpOpen  bool
	jump      string
	jumpErr   error
	notice    string
	dark      bool
	localizer *i18n.Localizer
	quitting  bool
	scan      scanState
}

// NewModel constructs an inspector without doing any I/O. Init discovers only
// metadata; shard reads wait for a usable viewport and are emitted by Update.
func NewModel(ctx context.Context, paths []string) *Model {
	ctx, cancel := context.WithCancel(ctx)
	return &Model{
		ctx: ctx, cancel: cancel, scope: &commandScope{},
		io:    operations{discover: Discover, open: OpenSource, load: LoadRecords, scan: ScanRange},
		paths: append([]string(nil), paths...), discovering: true, session: 1,
		cache: newRecordCache(cacheBudget), visible: make(map[int64]Record),
		focus: "grid", dark: true,
		localizer: i18n.NewLocalizer(i18n.NewBundle(language.English), "en"),
	}
}

// Close cancels owned commands and waits until their file descriptors are closed.
// Scheduled commands invoked after Close cannot start new work.
func (m *Model) Close() error {
	m.cancel()
	m.scope.close()
	return nil
}

func (m *Model) Init() tea.Cmd {
	ctx, paths, discover := m.ctx, append([]string(nil), m.paths...), m.io.discover
	return tea.Batch(m.scope.wrap(func() tea.Msg {
		sources, failures := discover(ctx, paths)
		return discoveredMsg{sources: sources, errors: failures}
	}), tea.RequestBackgroundColor)
}

func (m *Model) Update(message tea.Msg) (tea.Model, tea.Cmd) {
	if m.quitting {
		return m, nil
	}
	switch msg := message.(type) {
	case tea.WindowSizeMsg:
		m.width, m.height = displaySize(msg.Width, msg.Height)
		m.reflow(true)
	case tea.BackgroundColorMsg:
		m.dark = msg.IsDark()
	case discoveredMsg:
		m.discovering = false
		m.sources, m.discoveryErrors = msg.sources, msg.errors
		m.reflow(false)
	case refreshedMsg:
		if msg.session != m.session {
			return m, nil
		}
		m.refreshing = false
		m.pageErr, m.notice = msg.err, ""
		if msg.err == nil && len(m.sources) != 0 {
			m.sources[m.sourceIndex] = msg.source
			m.page = Span{}
			m.reflow(false)
		}
	case pageLoadedMsg:
		if m.active == nil || m.active.id != msg.id {
			return m, nil
		}
		request := m.active
		request.cancel()
		m.active = nil
		if !request.cancelled && msg.session == m.session && msg.page == m.page {
			if errors.Is(msg.err, ErrSourceChanged) {
				m.cache = newRecordCache(cacheBudget)
				m.visible = make(map[int64]Record)
				m.pageErr = fmt.Errorf("%w; press r to refresh", msg.err)
			} else if !errors.Is(msg.err, context.Canceled) {
				for _, record := range msg.records {
					m.cache.put(record)
				}
				m.pageErr = msg.err
			}
		}
	case scanLoadedMsg:
		if msg.id != m.scan.id {
			return m, nil
		}
		m.scan.inFlight = false
		m.scan.counts.Valid += msg.counts.Valid
		m.scan.counts.Corrupt += msg.counts.Corrupt
		m.scan.counts.Incomplete += msg.counts.Incomplete
		m.scan.counts.Bytes += msg.counts.Bytes
		m.scan.next += msg.counts.Valid + msg.counts.Corrupt + msg.counts.Incomplete
		if msg.err != nil && !errors.Is(msg.err, context.Canceled) && m.scan.ctx.Err() == nil {
			m.scan.err, m.scan.running = msg.err, false
			if source, ok := m.source(); ok && source.Path == m.scan.source.Path && errors.Is(msg.err, ErrSourceChanged) {
				m.session++
				m.cache = newRecordCache(cacheBudget)
				m.visible = make(map[int64]Record)
				m.pageErr = fmt.Errorf("%w; press r to refresh", msg.err)
			}
		}
		if m.scan.next >= RecordCount(m.scan.source.Size) {
			m.scan.running = false
		}
		if !m.scan.running {
			if m.scan.cancel != nil {
				m.scan.cancel()
			}
		} else {
			id, ctx := m.scan.id, m.scan.ctx
			return m, m.scope.wrap(func() tea.Msg {
				timer := time.NewTimer(100 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-timer.C:
				case <-ctx.Done():
				}
				return scanTickMsg{id: id}
			})
		}
	case scanTickMsg:
		if msg.id == m.scan.id && m.scan.running {
			m.scan.due = true
		}
	case tea.PasteMsg:
		if m.jumpOpen {
			m.appendJump(msg.Content)
		}
	case tea.KeyPressMsg:
		if msg.String() == "ctrl+c" {
			return m.quit()
		}
		if m.jumpOpen {
			m.updateJump(msg)
		} else {
			if command, handled := m.updateKey(msg); handled {
				return m, command
			}
		}
	}
	return m, m.schedule()
}

func (m *Model) source() (Source, bool) {
	if m.sourceIndex < 0 || m.sourceIndex >= len(m.sources) {
		return Source{}, false
	}
	return m.sources[m.sourceIndex], true
}

func contains(span Span, index int64) bool {
	return index >= span.Start && index-span.Start < span.Count
}

func (m *Model) reflow(resize bool) {
	old, previousCapacity := m.page, m.capacity
	m.capacity = layoutFor(m.width, m.height, m.details, m.help).Capacity()
	source, ok := m.source()
	if !ok || RecordCount(source.Size) == 0 {
		m.page = Span{}
		return
	}
	m.selected = max(0, min(m.selected, RecordCount(source.Size)-1))
	if m.capacity == 0 {
		m.page = Span{}
		l := layoutFor(m.width, m.height, m.details, m.help)
		if !m.help && m.details && l.DetailWidth > 0 && l.BodyHeight > 0 {
			// The detail overlay exposes exactly one record, not an invisible grid.
			m.page = Span{Start: m.selected, Count: 1}
		}
		return
	}
	if m.capacity == previousCapacity && contains(old, m.selected) {
		return
	}
	m.page = PageRange(source.Size, m.selected, m.capacity)
	if resize && m.capacity < previousCapacity && contains(old, m.selected) {
		// Shrinking must not load records before the previously visible window.
		start := old.Start + (m.selected-old.Start)/m.capacity*m.capacity
		m.page = Span{Start: start, Count: min(m.capacity, old.Start+old.Count-start)}
	}
}

func (m *Model) schedule() tea.Cmd {
	m.visible, _ = m.cache.visible(m.page)
	if m.page.Count == 0 {
		if record, ok := m.cache.get(m.selected); ok {
			m.visible[m.selected] = record
		}
	}
	if m.active != nil {
		if m.active.session != m.session || m.active.page != m.page || m.refreshing {
			m.active.cancelled = true
			m.active.cancel()
		}
		return nil
	}
	if m.quitting || m.ctx.Err() != nil {
		return nil
	}
	_, missing := m.cache.visible(m.page)
	if len(missing) > 0 && !m.refreshing && m.pageErr == nil {
		source, ok := m.source()
		if !ok {
			return nil
		}
		ctx, cancel := context.WithCancel(m.ctx)
		m.generation++
		request := pageRequest{id: m.generation, session: m.session, page: m.page, cancel: cancel}
		m.active = &request
		load := m.io.load
		return m.scope.wrap(func() tea.Msg {
			records, err := load(ctx, source, missing)
			return pageLoadedMsg{id: request.id, session: request.session, page: request.page, records: records, err: err}
		})
	}
	if m.scan.running && m.scan.due && !m.scan.inFlight {
		m.scan.due, m.scan.inFlight = false, true
		id, ctx, source, scan := m.scan.id, m.scan.ctx, m.scan.source, m.io.scan
		// Amortize progress pacing for larger sources without retaining their data.
		// ScanRange still reuses one raw slot and checks cancellation per record.
		total := RecordCount(source.Size)
		chunk := min(int64(4096), max(int64(128), total/128))
		span := Span{Start: m.scan.next, Count: min(chunk, total-m.scan.next)}
		return m.scope.wrap(func() tea.Msg {
			counts, err := scan(ctx, source, span)
			return scanLoadedMsg{id: id, counts: counts, err: err}
		})
	}
	return nil
}

func (m *Model) updateKey(msg tea.KeyPressMsg) (tea.Cmd, bool) {
	switch {
	case key.Matches(msg, keys.Quit):
		_, command := m.quit()
		return command, true
	case key.Matches(msg, keys.Help):
		m.help = !m.help
		m.reflow(true)
	case key.Matches(msg, keys.Escape):
		if m.help {
			m.help = false
		} else {
			m.details, m.focus = false, "grid"
		}
		m.reflow(true)
	case m.help:
		return nil, true
	case key.Matches(msg, keys.Focus):
		areas := []string{"sources", "grid", "detail"}
		current := 0
		for i, area := range areas {
			if area == m.focus {
				current = i
			}
		}
		delta := 1
		if msg.String() == "shift+tab" {
			delta = 2
		}
		m.focus = areas[(current+delta)%len(areas)]
		if m.focus == "detail" {
			m.details = true
		}
		m.reflow(true)
	case key.Matches(msg, keys.Details):
		m.details, m.focus = true, "detail"
		m.reflow(true)
	case key.Matches(msg, keys.Jump):
		m.jumpOpen, m.jump, m.jumpErr = true, "", nil
	case key.Matches(msg, keys.Refresh):
		return m.refresh(), true
	case key.Matches(msg, keys.Scan):
		m.toggleScan()
	case key.Matches(msg, keys.Up, keys.Down, keys.Left, keys.Right, keys.PreviousPage, keys.NextPage, keys.First, keys.Last):
		m.navigate(msg)
	}
	return nil, false
}

func (m *Model) navigate(msg tea.KeyPressMsg) {
	if m.focus == "sources" {
		delta := 1
		if key.Matches(msg, keys.Up, keys.Left, keys.PreviousPage, keys.First) {
			delta = -1
		}
		next := max(0, min(len(m.sources)-1, m.sourceIndex+delta))
		if key.Matches(msg, keys.First) {
			next = 0
		}
		if key.Matches(msg, keys.Last) {
			next = len(m.sources) - 1
		}
		if next >= 0 && next != m.sourceIndex {
			m.switchSource(next)
		}
		return
	}
	if m.focus == "detail" {
		l := layoutFor(m.width, m.height, m.details, m.help)
		columns, rows := hexViewport(l.DetailWidth, l.BodyHeight)
		length := len(m.visible[m.selected].Raw)
		m.hexOffset = max(0, min(max(0, length-1), m.hexOffset))
		delta := columns
		if key.Matches(msg, keys.Up, keys.Left, keys.PreviousPage) {
			delta = -delta
		}
		if key.Matches(msg, keys.PreviousPage, keys.NextPage) {
			delta *= max(1, rows)
		}
		m.hexOffset = max(0, min(max(0, length-1), m.hexOffset+delta))
		if key.Matches(msg, keys.First) {
			m.hexOffset = 0
		}
		if key.Matches(msg, keys.Last) {
			m.hexOffset = max(0, length-1)
		}
		return
	}
	source, ok := m.source()
	if !ok || RecordCount(source.Size) == 0 {
		return
	}
	delta := int64(1)
	if key.Matches(msg, keys.Up, keys.Down) {
		delta = int64(max(1, layoutFor(m.width, m.height, m.details, m.help).GridColumns))
	}
	if key.Matches(msg, keys.PreviousPage, keys.NextPage) {
		delta = max(int64(1), m.capacity)
	}
	if key.Matches(msg, keys.Up, keys.Left, keys.PreviousPage) {
		delta = -delta
	}
	m.selected = max(0, min(RecordCount(source.Size)-1, m.selected+delta))
	if key.Matches(msg, keys.First) {
		m.selected = 0
	}
	if key.Matches(msg, keys.Last) {
		m.selected = RecordCount(source.Size) - 1
	}
	m.hexOffset, m.notice = 0, ""
	m.reflow(false)
}

func (m *Model) switchSource(index int) {
	m.sourceIndex, m.selected, m.hexOffset = index, 0, 0
	m.session++
	m.refreshing, m.pageErr, m.notice = false, nil, ""
	m.cache = newRecordCache(cacheBudget)
	m.page = Span{}
	m.reflow(false)
}

func (m *Model) refresh() tea.Cmd {
	source, ok := m.source()
	if !ok {
		return nil
	}
	m.session++
	m.refreshing, m.pageErr, m.notice = true, nil, "Refreshing metadata…"
	m.cache = newRecordCache(cacheBudget)
	m.visible = make(map[int64]Record)
	if m.active != nil {
		m.active.cancelled = true
		m.active.cancel()
	}
	if m.scan.source.Path == source.Path && m.scan.cancel != nil {
		m.scan.running = false
		m.scan.cancel()
	}
	ctx, session, open := m.ctx, m.session, m.io.open
	return m.scope.wrap(func() tea.Msg {
		fresh, err := open(ctx, source.Path)
		return refreshedMsg{session: session, source: fresh, err: err}
	})
}

func (m *Model) toggleScan() {
	if m.scan.running {
		m.scan.running = false
		m.scan.cancel()
		return
	}
	if m.scan.inFlight {
		return
	}
	source, ok := m.source()
	if !ok {
		return
	}
	ctx, cancel := context.WithCancel(m.ctx)
	m.scan = scanState{id: m.scan.id + 1, source: source, ctx: ctx, cancel: cancel, running: true, due: true}
}

func (m *Model) updateJump(msg tea.KeyPressMsg) {
	switch msg.String() {
	case "esc":
		m.jumpOpen, m.jumpErr = false, nil
	case "enter":
		source, ok := m.source()
		if !ok {
			m.jumpErr = errors.New("no source selected")
			return
		}
		// Applying a jump returns to the grid, so resolve page numbers in that layout.
		capacity := layoutFor(m.width, m.height, false, false).Capacity()
		index, within, err := parseJump(m.jump, source.Size, capacity)
		m.jumpErr = err
		if err == nil {
			m.selected, m.hexOffset, m.jumpOpen = index, within, false
			m.focus, m.details = "grid", false
			m.page = Span{}
			m.notice = fmt.Sprintf("Physical index %d · byte +%d within record", index, within)
			m.reflow(false)
		}
	case "backspace", "ctrl+h":
		runes := []rune(m.jump)
		if len(runes) > 0 {
			m.jump = string(runes[:len(runes)-1])
		}
	default:
		m.appendJump(msg.Key().Text)
	}
}

func (m *Model) appendJump(text string) {
	for _, r := range text {
		if len(m.jump) >= 64 {
			break
		}
		if unicode.IsDigit(r) || strings.ContainsRune("pb: ", r) {
			m.jump += string(r)
		}
	}
}

func parseJump(input string, size, capacity int64) (index int64, within int, err error) {
	kind, number := "index", strings.TrimSpace(input)
	if prefix, rest, ok := strings.Cut(number, ":"); ok {
		kind, number = prefix, strings.TrimSpace(rest)
	}
	value, err := strconv.ParseInt(number, 10, 64)
	if err != nil || value < 0 {
		return 0, 0, errors.New("enter an index, p:PAGE (one-based), or b:BYTE (zero-based)")
	}
	total := RecordCount(size)
	switch kind {
	case "index":
		index = value
	case "b":
		if value >= size {
			return 0, 0, errors.New("byte offset is outside the source")
		}
		index, within = value/glaciate.ShardLength, int(value%glaciate.ShardLength)
	case "p":
		if capacity <= 0 || value == 0 || total == 0 || value-1 > (total-1)/capacity {
			return 0, 0, errors.New("page number is outside the visible pagination range")
		}
		index = (value - 1) * capacity
	default:
		return 0, 0, errors.New("use an index, p:PAGE, or b:BYTE")
	}
	if index >= total {
		return 0, 0, errors.New("shard index is outside the source")
	}
	return index, within, nil
}

func (m *Model) quit() (tea.Model, tea.Cmd) {
	m.quitting = true
	m.cancel()
	return m, tea.Quit
}

func (m *Model) scanLabel() string {
	if m.scan.source.Path == "" {
		return ""
	}
	state := "stopped"
	if m.scan.running {
		state = "scanning"
	} else if m.scan.next >= RecordCount(m.scan.source.Size) {
		state = "complete"
	}
	label := fmt.Sprintf("%s · %d/%d records · %d valid / %d bad CRC / %d incomplete · %d bytes · %s",
		state, m.scan.next, RecordCount(m.scan.source.Size), m.scan.counts.Valid, m.scan.counts.Corrupt, m.scan.counts.Incomplete, m.scan.counts.Bytes, filepath.Base(m.scan.source.Path))
	if m.scan.err != nil {
		label += " · " + m.scan.err.Error()
	}
	return label
}

func (m *Model) View() tea.View {
	return render(viewState{
		Width: m.width, Height: m.height, Sources: m.sources, SourceIndex: m.sourceIndex,
		Discovering: m.discovering, DiscoveryErrors: m.discoveryErrors,
		Selected: m.selected, Page: m.page, Records: m.visible,
		Loading: m.active != nil || m.refreshing, Err: m.pageErr,
		Focus: m.focus, Details: m.details, Help: m.help, HexOffset: m.hexOffset,
		Prompt: m.jump, PromptOpen: m.jumpOpen, PromptErr: m.jumpErr, Notice: m.notice,
		Scan: m.scanLabel(), Dark: m.dark, Localizer: m.localizer,
	})
}
