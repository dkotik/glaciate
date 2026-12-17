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
)

type shardSource struct {
	path     string
	bodyOnly bool
}

func (s shardSource) recordSize() int64 {
	if s.bodyOnly {
		return int64(glaciate.ShardBodyLength)
	}
	return glaciate.ShardLength
}

func (s shardSource) framed(r io.Reader) io.Reader {
	if !s.bodyOnly {
		return r
	}
	return io.MultiReader(strings.NewReader(glaciate.ShardTelomeres), r, strings.NewReader(glaciate.ShardTelomeres))
}

type shardLocation struct {
	source *shardSource
	offset int64
}

// scanShardFile supplies locations and decoding errors to visit. Recovery may
// skip a truncated tail; strict validation must reject it.
func scanShardFile(ctx context.Context, path string, visit func(shardLocation, glaciate.Shard, error) error) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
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

	source := &shardSource{
		path:     path,
		bodyOnly: filepath.Ext(path) == ".glashard" && info.Size() == int64(glaciate.ShardBodyLength),
	}
	var offset int64
	for shard, readErr := range glaciate.EachShard(ctx, source.framed(file)) {
		if err := visit(shardLocation{source: source, offset: offset}, shard, readErr); err != nil {
			return err
		}
		offset += source.recordSize()
	}
	return ctx.Err()
}

// shardFileReader reuses the current file without keeping all inputs open.
type shardFileReader struct {
	file *os.File
}

func (r *shardFileReader) read(ctx context.Context, loc shardLocation) (glaciate.Shard, error) {
	if r.file == nil || r.file.Name() != loc.source.path {
		if err := r.close(); err != nil {
			return glaciate.Shard{}, err
		}
		file, err := os.Open(loc.source.path)
		if err != nil {
			return glaciate.Shard{}, err
		}
		r.file = file
	}
	section := io.NewSectionReader(r.file, loc.offset, loc.source.recordSize())
	for shard, err := range glaciate.EachShard(ctx, loc.source.framed(section)) {
		if err != nil {
			return glaciate.Shard{}, fmt.Errorf("read %q at byte %d: %w", loc.source.path, loc.offset, err)
		}
		return shard, nil
	}
	return glaciate.Shard{}, fmt.Errorf("read %q at byte %d: %w", loc.source.path, loc.offset, io.ErrUnexpectedEOF)
}

func (r *shardFileReader) close() error {
	if r.file == nil {
		return nil
	}
	err := r.file.Close()
	r.file = nil
	return err
}
