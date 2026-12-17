package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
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
	if err := restoreToFile(ctx, sources, destination); err != nil {
		return fmt.Errorf("restore %q: %w", destination, err)
	}
	return nil
}

func restoreOutputPath(source string) string {
	name, encoded := strings.CutSuffix(filepath.Base(source), ".gla")
	if encoded {
		suffix := filepath.Ext(name)
		part, count, split := strings.Cut(strings.TrimPrefix(suffix, "."), "of")
		if split {
			i, iErr := strconv.ParseUint(part, 10, 8)
			n, nErr := strconv.ParseUint(count, 10, 8)
			if iErr == nil && nErr == nil && n > 1 && i > 0 && i <= n {
				name = strings.TrimSuffix(name, suffix)
			}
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

type restoreSource struct {
	path     string
	bodyOnly bool
}

func (s restoreSource) framed(r io.Reader) io.Reader {
	if !s.bodyOnly {
		return r
	}
	return io.MultiReader(strings.NewReader(glaciate.ShardTelomeres), r, strings.NewReader(glaciate.ShardTelomeres))
}

type restoreLocation struct {
	source *restoreSource
	offset int64
}

type restoreIndex struct {
	batches  map[uint64][]restoreLocation
	checksum uint32
}

func (idx *restoreIndex) scan(ctx context.Context, path string) (err error) {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("source is not a regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()

	source := &restoreSource{
		path:     path,
		bodyOnly: filepath.Ext(path) == ".glashard" && info.Size() == int64(glaciate.ShardBodyLength),
	}
	var offset int64
	for shard, err := range glaciate.EachShard(ctx, source.framed(file)) {
		if err != nil {
			var lengthErr *glaciate.ShardLengthError
			if errors.As(err, &lengthErr) {
				break // A truncated tail cannot supply a shard, but other sources can.
			}
			return err
		}
		if shard.Validate() == nil {
			if len(idx.batches) == 0 {
				idx.checksum = shard.FileChecksum
			} else if idx.checksum != shard.FileChecksum {
				return fmt.Errorf("shard at byte %d has file CRC32C %08x, want %08x: supply shards from one original", offset, shard.FileChecksum, idx.checksum)
			}
			idx.batches[shard.BatchSerial] = append(idx.batches[shard.BatchSerial], restoreLocation{source: source, offset: offset})
		}
		offset += glaciate.ShardLength
	}
	return ctx.Err()
}

func (loc restoreLocation) read(ctx context.Context, file *os.File) (glaciate.Shard, error) {
	size := int64(glaciate.ShardLength)
	if loc.source.bodyOnly {
		size = int64(glaciate.ShardBodyLength)
	}
	r := loc.source.framed(io.NewSectionReader(file, loc.offset, size))
	for shard, err := range glaciate.EachShard(ctx, r) {
		return shard, err
	}
	return glaciate.Shard{}, io.ErrUnexpectedEOF
}

func restore(ctx context.Context, w io.Writer, sources []string) (err error) {
	// Index offsets rather than keeping the entire encoded payload in memory.
	index := restoreIndex{batches: make(map[uint64][]restoreLocation)}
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

	var file *os.File
	defer func() {
		if file != nil {
			err = errors.Join(err, file.Close())
		}
	}()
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
			if file == nil || file.Name() != loc.source.path {
				if file != nil {
					closeErr := file.Close()
					file = nil
					if closeErr != nil {
						return closeErr
					}
				}
				file, err = os.Open(loc.source.path)
				if err != nil {
					return err
				}
			}
			shard, err := loc.read(ctx, file)
			if err != nil {
				return fmt.Errorf("read %q at byte %d: %w", loc.source.path, loc.offset, err)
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
