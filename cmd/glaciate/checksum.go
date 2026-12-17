package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"

	"github.com/dkotik/glaciate"
	"github.com/urfave/cli/v3"
)

func cmdChecksum(ctx context.Context, c *cli.Command) error {
	paths := c.Args().Slice()
	if len(paths) == 0 {
		return cli.ShowSubcommandHelp(c)
	}
	for _, path := range paths {
		checksum, err := checksumFile(ctx, path)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		if _, err := fmt.Fprintf(c.Writer, "%08x  %s\n", checksum, path); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
	}
	return nil
}

func checksumFile(ctx context.Context, path string) (checksum uint32, err error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, file.Close()) }()

	return checksumSource(ctx, path, file)
}

const checksumProbeShards = 8

type checksumInput struct {
	ctx    context.Context
	reader io.Reader
}

func (in *checksumInput) Read(p []byte) (int, error) {
	if err := in.ctx.Err(); err != nil {
		return 0, err
	}
	return in.reader.Read(p)
}

func checksumSource(ctx context.Context, path string, r io.Reader) (uint32, error) {
	raw := glaciate.NewCastagnoliHash()
	input := &checksumInput{ctx: ctx, reader: io.TeeReader(r, raw)}

	type failure struct {
		offset int64
		batch  uint64
		shard  uint8
		err    error
	}
	logFailure := func(f failure) {
		slog.ErrorContext(ctx, "shard validation failed",
			"path", path, "byte_offset", f.offset,
			"batch_serial", f.batch, "shard_serial", f.shard,
			"error", f.err,
		)
	}

	// Until a shard validates, a failed CRC might just be part of a raw file.
	pending := make([]failure, 0, checksumProbeShards)
	var offset int64
	var checksum uint32
	encoded := false
	for shard, err := range glaciate.EachShard(ctx, input) {
		if err != nil {
			var lengthErr *glaciate.ShardLengthError
			if !encoded && errors.As(err, &lengthErr) {
				break // The tee already hashed the incomplete final record.
			}
			return 0, err
		}
		if err := shard.Validate(); err == nil {
			if !encoded {
				encoded = true
				input.reader = r
				for _, f := range pending {
					logFailure(f)
				}
			}
			checksum = shard.FileChecksum
		} else {
			f := failure{offset: offset, batch: shard.BatchSerial, shard: shard.ShardSerial, err: err}
			if encoded {
				logFailure(f)
			} else {
				pending = append(pending, f)
				if len(pending) == checksumProbeShards {
					break
				}
			}
		}
		offset += glaciate.ShardLength
	}
	if !encoded {
		if len(pending) == checksumProbeShards {
			// Continue the same digest beyond the probe, without decoding more records.
			input.reader = r
			if _, err := io.Copy(raw, input); err != nil {
				return 0, err
			}
		}
		checksum = raw.Sum32()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return checksum, nil
}
