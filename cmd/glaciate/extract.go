package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/dkotik/glaciate"
	"github.com/urfave/cli/v3"
)

func cmdExtract(ctx context.Context, c *cli.Command) error {
	sources := c.Args().Slice()
	if len(sources) == 0 {
		return cli.ShowSubcommandHelp(c)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	output := c.String(flagOutput.Name)
	if output != "" {
		if err := os.MkdirAll(output, 0o700); err != nil {
			return fmt.Errorf("prepare extraction directory: %w", err)
		}
	}
	for _, path := range sources {
		if err := ctx.Err(); err != nil {
			return err
		}
		parent := output
		if parent == "" {
			parent = filepath.Dir(path)
		}
		directory := filepath.Join(parent, filepath.Base(path)+".shards")
		if err := extractSource(ctx, path, directory); err != nil {
			return fmt.Errorf("extract %q: %w", path, err)
		}
	}
	return nil
}

func extractSource(ctx context.Context, path, directory string) (err error) {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("source is not a regular file")
	}
	source, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, source.Close()) }()

	if err := os.Mkdir(directory, 0o700); err != nil {
		return err
	}
	return extract(ctx, source, directory)
}

func extract(
	ctx context.Context,
	r io.ReadSeeker,
	directory string,
) error {
	var raw [glaciate.ShardLength]byte
	for index := int64(0); ; index++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := io.ReadFull(r, raw[:])
		switch err {
		case io.EOF:
			return nil
		case io.ErrUnexpectedEOF:
			err = &glaciate.ShardLengthError{Actual: n, Expected: len(raw)}
		}
		if err != nil {
			return fmt.Errorf("read shard %d: %w", index, err)
		}

		// Validate one record at a time: EachShard stops after a checksum error,
		// but extraction must preserve damaged shards and continue to the next.
		for shard, err := range glaciate.EachShard(ctx, bytes.NewReader(raw[:])) {
			status := "ok"
			if err != nil {
				var checksumErr *glaciate.ShardChecksumError
				if !errors.As(err, &checksumErr) {
					return err
				}
				status = "damaged"
			}
			name := fmt.Sprintf("%08x-%d-%d-%s.glashard", shard.FileChecksum, shard.BatchSerial, shard.ShardSerial, status)
			body := raw[glaciate.ShardTelomeresLength : len(raw)-glaciate.ShardTelomeresLength]
			if err := writeExtractedShard(filepath.Join(directory, name), body); err != nil {
				return err
			}
		}
	}
}

func writeExtractedShard(path string, body []byte) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(body)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return fmt.Errorf("write extracted shard %q: %w", path, errors.Join(err, os.Remove(path)))
	}
	return nil
}
