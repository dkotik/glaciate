//go:build integration

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/dkotik/glaciate"
	"github.com/dkotik/glaciate/cmd/glaciate/tui"
)

func inspectIntegrationDrain(t *testing.T, ctx context.Context, model *tui.Model, command tea.Cmd) {
	t.Helper()
	pending := []tea.Cmd{command}
	for steps := 0; len(pending) > 0; steps++ {
		if steps >= 32 || ctx.Err() != nil {
			t.Fatalf("inspector commands did not settle: steps=%d context=%v", steps, ctx.Err())
		}
		command, pending = pending[0], pending[1:]
		if command == nil {
			continue
		}
		message := command()
		if batch, ok := message.(tea.BatchMsg); ok {
			pending = append(pending, batch...)
			continue
		}
		if message != nil {
			next, command := model.Update(message)
			if next != model {
				t.Fatal("inspector command replaced its model")
			}
			pending = append(pending, command)
		}
	}
}

func inspectIntegrationUpdate(t *testing.T, ctx context.Context, model *tui.Model, message tea.Msg) {
	t.Helper()
	next, command := model.Update(message)
	if next != model {
		t.Fatal("inspector update replaced its model")
	}
	inspectIntegrationDrain(t, ctx, model, command)
}

func TestInspectFinalizedEncodingIntegration(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		split   int
		corrupt bool
	}{
		{name: "single output", split: 1},
		{name: "split outputs", split: 3},
		{name: "invalid record does not stop single output", split: 1, corrupt: true},
		{name: "invalid record does not stop split outputs", split: 3, corrupt: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			const capacity = glaciate.ShardDataLength*glaciate.BatchQuorum - glaciate.BatchPrefixLength
			original := make([]byte, capacity+17)
			for i := range original {
				original[i] = byte(i*17 + i/7)
			}
			directory := t.TempDir()
			sourcePath := filepath.Join(directory, "source.txt")
			if err := os.WriteFile(sourcePath, original, 0o600); err != nil {
				t.Fatal(err)
			}
			destination := filepath.Join(directory, "encoded.gla")
			if err := runSplitInflateCommand(t, sourcePath, "--output", destination, "--split", strconv.Itoa(tt.split)); err != nil {
				t.Fatal(err)
			}
			wantChecksum := crc32.Checksum(original, crc32.MakeTable(crc32.Castagnoli))
			// The existing CLI helper requests 20% redundancy: two parity shards.
			const shardsPerBatch = glaciate.BatchQuorum + 2
			const totalRecords = 2 * shardsPerBatch
			seen := make(map[[2]uint64]bool, totalRecords)
			var encodedBytes int64
			for part := range tt.split {
				path := destination
				if tt.split > 1 {
					path = filepath.Join(directory, fmt.Sprintf("encoded.%dof%d.gla", part+1, tt.split))
				}
				info, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				wantCount := (totalRecords + tt.split - 1 - part) / tt.split
				if info.Size() != int64(wantCount*glaciate.ShardLength) || info.Size() >= 100_000 {
					t.Fatalf("split %d size = %d, want %d bytes below 100 KB", part+1, info.Size(), wantCount*glaciate.ShardLength)
				}
				encodedBytes += info.Size()
				if encodedBytes >= 100_000 {
					t.Fatalf("combined encoding exceeds the small-fixture bound: %d bytes", encodedBytes)
				}
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if tt.corrupt && part == 0 {
					raw[glaciate.ShardTelomeresLength+glaciate.BatchPrefixLength] ^= 0x80
					if err := os.WriteFile(path, raw, 0o600); err != nil {
						t.Fatal(err)
					}
				}

				source, err := tui.OpenSource(ctx, path)
				if err != nil {
					t.Fatal(err)
				}
				spans := []tui.Span{{Count: int64(wantCount)}}
				records, err := tui.LoadRecords(ctx, source, spans)
				if err != nil {
					t.Fatalf("LoadRecords(%s): %v", filepath.Base(path), err)
				}
				file, err := os.Open(path)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = file.Close() })
				direct, err := tui.ReadRecords(ctx, file, source.Size, spans)
				if err != nil {
					t.Fatalf("ReadRecords(%s): %v", filepath.Base(path), err)
				}
				if _, err := file.Stat(); err != nil {
					t.Fatalf("ReadRecords closed its caller-owned file: %v", err)
				}
				if len(records) != wantCount || !reflect.DeepEqual(records, direct) {
					t.Fatalf("split %d: LoadRecords/ReadRecords differ or returned %d records, want %d", part+1, len(records), wantCount)
				}
				for index, record := range records {
					offset := index * glaciate.ShardLength
					if record.Index != int64(index) || record.Offset != int64(offset) || !bytes.Equal(record.Raw, raw[offset:offset+glaciate.ShardLength]) {
						t.Fatalf("split %d record %d has incorrect physical position or raw bytes", part+1, index)
					}
					if tt.corrupt && part == 0 && index == 0 {
						var checksumErr *glaciate.ShardChecksumError
						if !errors.As(record.Err, &checksumErr) {
							t.Fatalf("corrupt record error = %v, want ShardChecksumError", record.Err)
						}
					} else if record.Err != nil {
						t.Fatalf("split %d record %d: %v", part+1, index, record.Err)
					}
					if record.FramingWarning || record.Shard.FileChecksum != wantChecksum {
						t.Fatalf("split %d record %d framing/checksum = %v/%08x, want false/%08x",
							part+1, index, record.FramingWarning, record.Shard.FileChecksum, wantChecksum)
					}
					identity := [2]uint64{record.Shard.BatchSerial, uint64(record.Shard.ShardSerial)}
					if identity[0] >= 2 || identity[1] >= shardsPerBatch || seen[identity] {
						t.Fatalf("unexpected or duplicate finalized shard %v", identity)
					}
					seen[identity] = true
				}

				model := tui.NewModel(ctx, []string{path})
				t.Cleanup(func() {
					if err := model.Close(); err != nil {
						t.Error(err)
					}
				})
				inspectIntegrationUpdate(t, ctx, model, tea.WindowSizeMsg{Width: 120, Height: 40})
				inspectIntegrationDrain(t, ctx, model, model.Init())
				inspectIntegrationUpdate(t, ctx, model, tea.KeyPressMsg(tea.Key{Code: tea.KeyEnter}))
				view := model.View()
				text := ansi.Strip(view.Content)
				wantStatus := "Shard CRC32C OK"
				if tt.corrupt && part == 0 {
					wantStatus = "Checksum invalid · UNTRUSTED"
				}
				for _, want := range []string{filepath.Base(path), wantStatus, "Physical index 0", fmt.Sprintf("File CRC32C %08x", wantChecksum)} {
					if !strings.Contains(text, want) {
						t.Fatalf("split %d view does not contain %q:\n%s", part+1, want, text)
					}
				}
				if !view.AltScreen {
					t.Error("inspector view did not request the alternate screen")
				}
				for _, key := range []rune{tea.KeyEscape, tea.KeyRight, tea.KeyEnter} {
					inspectIntegrationUpdate(t, ctx, model, tea.KeyPressMsg(tea.Key{Code: key}))
				}
				text = ansi.Strip(model.View().Content)
				if !strings.Contains(text, "Physical index 1") || !strings.Contains(text, "Shard CRC32C OK") {
					t.Fatalf("split %d could not inspect the next valid record:\n%s", part+1, text)
				}
			}
			if len(seen) != totalRecords {
				t.Errorf("inspected %d distinct finalized shards, want %d", len(seen), totalRecords)
			}
			if got, err := os.ReadFile(sourcePath); err != nil || !bytes.Equal(got, original) {
				t.Fatalf("inflation/inspection changed the original: %v", err)
			}
		})
	}
}
