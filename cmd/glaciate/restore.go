package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/dkotik/glaciate"
	"github.com/urfave/cli/v3"
)

func cmdRestore(ctx context.Context, c *cli.Command) error {
	sources := c.Args().Slice()
	if len(sources) == 0 {
		return cli.ShowSubcommandHelp(c)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	destination := c.String(flagOutput.Name)
	if destination == "" {
		destination = restoreOutputPath(sources[0])
	}
	paths, err := resolveRestoreSources(ctx, sources)
	if err != nil {
		return fmt.Errorf("restore inputs: %w", err)
	}
	if err := restoreToFile(ctx, paths, destination); err != nil {
		return fmt.Errorf("restore %q: %w", destination, err)
	}
	return nil
}

func restoreOutputPath(source string) string {
	base := filepath.Base(source)
	name, encoded := strings.CutSuffix(base, ".gla")
	if encoded {
		if group, _, split := parseRestoreSplitName(base); split {
			name = strings.TrimSuffix(group.prefix+group.suffix, ".gla")
		}
		if name != "" && name != "." && name != ".." {
			return filepath.Join(filepath.Dir(source), name)
		}
	}
	return source + ".restored"
}

func restoreToFile(ctx context.Context, sources []string, destination string) (err error) {
	output, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, output.Close())
		if err != nil {
			err = errors.Join(err, os.Remove(destination))
		}
	}()
	return restore(ctx, output, sources)
}

type restoreIndex struct {
	batches  map[uint64][]shardLocation
	checksum uint32
}

func (idx *restoreIndex) scan(ctx context.Context, path string) error {
	return scanShardFile(ctx, path, func(loc shardLocation, shard glaciate.Shard, err error) error {
		if err != nil {
			var lengthErr *glaciate.ShardLengthError
			if errors.As(err, &lengthErr) {
				return nil // A truncated tail cannot supply a shard, but other sources can.
			}
			return err
		}
		if shard.Validate() == nil {
			if len(idx.batches) == 0 {
				idx.checksum = shard.FileChecksum
			} else if idx.checksum != shard.FileChecksum {
				return fmt.Errorf("shard at byte %d has file CRC32C %08x, want %08x: supply shards from one original", loc.offset, shard.FileChecksum, idx.checksum)
			}
			idx.batches[shard.BatchSerial] = append(idx.batches[shard.BatchSerial], loc)
		}
		return nil
	})
}

func restore(ctx context.Context, w io.Writer, sources []string) (err error) {
	// Index offsets rather than keeping the entire encoded payload in memory.
	index := restoreIndex{batches: make(map[uint64][]shardLocation)}
	for _, path := range sources {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := index.scan(ctx, path); err != nil {
			return fmt.Errorf("read %q: %w", path, err)
		}
	}
	if len(index.batches) == 0 {
		return fmt.Errorf("no checksum-valid shards found")
	}

	var reader shardFileReader
	defer func() { err = errors.Join(err, reader.close()) }()
	checksum := glaciate.NewCastagnoliHash()
	output := io.MultiWriter(w, checksum)
	var shards []glaciate.Shard
	for i := range len(index.batches) {
		if err := ctx.Err(); err != nil {
			return err
		}
		serial := uint64(i)
		locations, ok := index.batches[serial]
		if !ok {
			return fmt.Errorf("missing batch %d", serial)
		}
		for _, loc := range locations {
			shard, err := reader.read(ctx, loc)
			if err != nil {
				return err
			}
			if shard.BatchSerial != serial || shard.FileChecksum != index.checksum {
				return fmt.Errorf("%q changed during restoration at byte %d", loc.source.path, loc.offset)
			}
			shards = append(shards, shard)
		}
		remaining, err := glaciate.Restore(output, shards)
		if err != nil {
			return err
		}
		if len(remaining) != 0 {
			return fmt.Errorf("batch %d has fewer than %d distinct usable shards", serial, glaciate.BatchQuorum)
		}
		clear(shards)
		shards = shards[:0]
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if actual := checksum.Sum32(); actual != index.checksum {
		return fmt.Errorf("restored file CRC32C is %08x, want %08x: input may be incomplete", actual, index.checksum)
	}
	return nil
}
