package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/dkotik/glaciate"
	"github.com/urfave/cli/v3"
)

func cmdValidate(ctx context.Context, c *cli.Command) error {
	sources := c.Args().Slice()
	if len(sources) == 0 {
		return cli.ShowSubcommandHelp(c)
	}
	paths, err := resolveShardSources(ctx, sources, true)
	if err != nil {
		return fmt.Errorf("validate inputs: %w", err)
	}
	if err := validate(ctx, paths); err != nil {
		return fmt.Errorf("validate %q: %w", sources[0], err)
	}
	return nil
}

func validate(ctx context.Context, paths []string) (err error) {
	// Index all records, including corrupt shards, without retaining their
	// payloads. Interweaving and splitting can change their physical order.
	batches := make(map[uint64][]shardLocation)
	for _, path := range paths {
		if err := scanShardFile(ctx, path, func(loc shardLocation, shard glaciate.Shard, err error) error {
			if err != nil {
				return fmt.Errorf("at byte %d: %w", loc.offset, err)
			}
			const maxShards = 1 << (8 * glaciate.ShardSerialInBatchEncodedLength)
			locations := batches[shard.BatchSerial]
			if len(locations) == maxShards {
				return fmt.Errorf("at byte %d: batch %d exceeds %d shard positions", loc.offset, shard.BatchSerial, maxShards)
			}
			batches[shard.BatchSerial] = append(locations, loc)
			return nil
		}); err != nil {
			return fmt.Errorf("read %q: %w", path, err)
		}
	}

	var reader shardFileReader
	defer func() { err = errors.Join(err, reader.close()) }()
	v := glaciate.NewValidator()
	defer func() {
		if finalErr := v.Close(); err == nil {
			err = finalErr
		}
	}()

	var shards []glaciate.Shard
	for _, serial := range slices.Sorted(maps.Keys(batches)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		for _, loc := range batches[serial] {
			shard, err := reader.read(ctx, loc)
			if err != nil {
				return err
			}
			if shard.BatchSerial != serial {
				return fmt.Errorf("%q changed during validation at byte %d", loc.source.path, loc.offset)
			}
			shards = append(shards, shard)
		}
		if err := v.Validate(shards); err != nil {
			return err
		}
		delete(batches, serial)
		clear(shards)
		shards = shards[:0]
	}
	return ctx.Err()
}
