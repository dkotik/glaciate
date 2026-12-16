//go:build integration

package tui

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/dkotik/glaciate"
)

const programIntegrationOutputLimit = 64 * 1024

type programIntegrationOutput struct {
	mu       sync.Mutex
	data     []byte
	overflow bool
	rendered chan struct{}
	once     sync.Once
}

func (w *programIntegrationOutput) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(p) > programIntegrationOutputLimit-len(w.data) {
		w.overflow = true
		return 0, errors.New("integration program exceeded its output limit")
	}
	w.data = append(w.data, p...)
	if bytes.Contains(p, []byte("Glaciate")) {
		w.once.Do(func() { close(w.rendered) })
	}
	return len(p), nil
}

func programIntegrationAwait[T any](t *testing.T, ctx context.Context, phase string, messages <-chan T) T {
	t.Helper()
	select {
	case message := <-messages:
		return message
	case <-ctx.Done():
		t.Fatalf("%s: %v", phase, ctx.Err())
		var zero T
		return zero
	}
}

func programIntegrationFixture(t *testing.T, ctx context.Context) (string, uint32) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "program.gla")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			t.Error(err)
		}
	}()

	original := []byte("a small finalized encoding for the real Bubble Tea lifecycle")
	checksum := glaciate.NewCastagnoliHash()
	writer := glaciate.NewWriter(file)
	for chunk, err := range glaciate.EachPrefixedChunk(ctx, bytes.NewReader(original), checksum) {
		if err != nil {
			t.Fatal(err)
		}
		binary.BigEndian.PutUint32(chunk.Chunk[:glaciate.ChecksumLength], checksum.Sum32())
		batch, err := glaciate.NewBatch(chunk, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := writer.WriteBatches([][]byte{batch}); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(ctx); err != nil {
		t.Fatal(err)
	}
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != (glaciate.BatchQuorum+1)*glaciate.ShardLength || info.Size() >= 100_000 {
		t.Fatalf("encoded fixture size = %d, want one finalized batch below 100 KB", info.Size())
	}
	return path, checksum.Sum32()
}

func TestProgramLifecycleIntegration(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		cancel bool
	}{
		{name: "quit key"},
		{name: "context cancellation", cancel: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
			defer stop()
			programCtx, cancel := context.WithCancel(ctx)
			defer cancel()

			path, wantChecksum := programIntegrationFixture(t, ctx)
			in, inputWriter := runTestPipe(t)
			rendered := make(chan struct{})
			output := &programIntegrationOutput{
				data: make([]byte, 0, programIntegrationOutputLimit), rendered: rendered,
			}
			model := NewModel(programCtx, []string{path})
			type loadedPage struct {
				ctx     context.Context
				records []Record
				err     error
			}
			loaded := make(chan loadedPage, 1)
			cleaned, releaseCleanup := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releaseCleanup) }) }
			load := model.io.load
			model.io.load = func(loadCtx context.Context, source Source, spans []Span) ([]Record, error) {
				defer close(cleaned)
				records, err := load(loadCtx, source, spans)
				loaded <- loadedPage{ctx: loadCtx, records: records, err: err}
				<-loadCtx.Done()
				// Hold command cleanup past Program.Run to exercise Model.Close's wait.
				select {
				case <-releaseCleanup:
				case <-ctx.Done():
				}
				return records, errors.Join(err, loadCtx.Err())
			}

			program := tea.NewProgram(model,
				tea.WithContext(programCtx), tea.WithInput(in), tea.WithOutput(output),
				tea.WithoutSignalHandler(), tea.WithWindowSize(80, 24),
				tea.WithEnvironment([]string{"TERM=dumb", "NO_COLOR=1"}),
			)
			type programResult struct {
				model tea.Model
				err   error
			}
			ran := make(chan programResult, 1)
			closed := make(chan error, 1)
			finished := make(chan struct{})
			go func() {
				defer close(finished)
				final, err := program.Run()
				ran <- programResult{model: final, err: err}
				closed <- model.Close()
			}()
			defer func() {
				cancel()
				release()
				cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
				defer stop()
				select {
				case <-finished:
				case <-cleanupCtx.Done():
					t.Error("program or owned command did not finish during cleanup")
				}
			}()

			var page loadedPage
			select {
			case page = <-loaded:
			case result := <-ran:
				t.Fatalf("program exited before reading its first page: %v", result.err)
			case <-ctx.Done():
				t.Fatalf("first page: %v", ctx.Err())
			}
			if page.err != nil || len(page.records) != glaciate.BatchQuorum+1 {
				t.Fatalf("first page = %d records, %v", len(page.records), page.err)
			}
			for _, record := range page.records {
				if record.Err != nil || record.FramingWarning || record.Shard.FileChecksum != wantChecksum {
					t.Fatalf("record %d: error=%v framing=%v file checksum=%08x, want %08x",
						record.Index, record.Err, record.FramingWarning, record.Shard.FileChecksum, wantChecksum)
				}
			}
			programIntegrationAwait(t, ctx, "first rendered frame", rendered)
			if tt.cancel {
				cancel()
			} else {
				program.Send(tea.KeyPressMsg(tea.Key{Code: 'q', Text: "q"}))
			}
			programIntegrationAwait(t, ctx, "command cancellation", page.ctx.Done())
			result := programIntegrationAwait(t, ctx, "program shutdown", ran)
			if result.model != model {
				t.Error("program did not return its inspector model")
			}
			if tt.cancel {
				if !errors.Is(result.err, context.Canceled) || !errors.Is(result.err, tea.ErrProgramKilled) {
					t.Errorf("Run() = %v, want context.Canceled and tea.ErrProgramKilled", result.err)
				}
			} else if result.err != nil || programCtx.Err() != nil {
				t.Errorf("quit Run()/parent context = %v/%v, want nil/nil", result.err, programCtx.Err())
			}
			select {
			case err := <-closed:
				t.Fatalf("Close returned before command cleanup was released: %v", err)
			default:
			}
			release()
			if err := programIntegrationAwait(t, ctx, "model close", closed); err != nil {
				t.Fatal(err)
			}
			select {
			case <-cleaned:
			default:
				t.Fatal("Close returned before owned command cleanup finished")
			}
			if !errors.Is(page.ctx.Err(), context.Canceled) || !errors.Is(model.ctx.Err(), context.Canceled) {
				t.Error("shutdown did not cancel model and page contexts")
			}
			for _, message := range modelTestMessages(model.Init()) {
				if _, ok := message.(discoveredMsg); ok {
					t.Error("a command started discovery after Model.Close")
				}
			}

			// Program.Run has returned and stopped the renderer before inspecting output.
			if output.overflow || !bytes.Contains(output.data, []byte("Glaciate")) {
				t.Fatalf("rendered output length/overflow = %d/%v", len(output.data), output.overflow)
			}
			entered := bytes.Index(output.data, []byte(ansi.SetModeAltScreenSaveCursor))
			restored := bytes.LastIndex(output.data, []byte(ansi.ResetModeAltScreenSaveCursor))
			if entered < 0 || restored <= entered {
				t.Error("program did not enter and then restore the alternate screen")
			}
			deadline, _ := ctx.Deadline()
			if err := in.SetReadDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			if err := inputWriter.SetWriteDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			want := []byte("caller-owned input remains usable")
			if _, err := inputWriter.Write(want); err != nil {
				t.Fatalf("caller input writer: %v", err)
			}
			got := make([]byte, len(want))
			if _, err := io.ReadFull(in, got); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("caller input after shutdown = %q, %v", got, err)
			}
			if _, err := output.Write([]byte("caller-owned output remains usable")); err != nil {
				t.Fatal(err)
			}
		})
	}
}
