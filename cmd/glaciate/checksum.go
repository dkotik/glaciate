package main

import (
	"context"
	"errors"
	"fmt"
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

	found := false
	for shard, err := range glaciate.EachShard(ctx, file) {
		if err != nil {
			return 0, err
		}
		if err := shard.Validate(); err != nil {
			return 0, err
		}
		checksum = shard.FileChecksum
		found = true
	}
	if !found {
		return 0, &glaciate.ShardLengthError{Actual: 0, Expected: glaciate.ShardLength}
	}
	return checksum, nil
}
