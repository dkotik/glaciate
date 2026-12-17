package main

import (
	"context"
	"errors"
	"fmt"
	"io"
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
	var report io.Writer
	if c.Bool(flagVerbose.Name) {
		report = c.Writer
	}
	if err := validate(ctx, paths, report); err != nil {
		return fmt.Errorf("validate %q: %w", sources[0], err)
	}
	return nil
}

func validate(ctx context.Context, paths []string, report io.Writer) (err error) {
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
			err = reportFinalValidation(report, v, finalErr)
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
			return reportBatchValidation(report, serial, err)
		}
		if report != nil {
			// The final batch is not fully validated until Close checks its digests.
			if _, final := v.FinalBatch(); !final {
				if err := reportBatchValidation(report, serial, nil); err != nil {
					return err
				}
			}
		}
		delete(batches, serial)
		clear(shards)
		shards = shards[:0]
	}
	return ctx.Err()
}

func reportBatchValidation(w io.Writer, serial uint64, batchErr error) error {
	if w == nil {
		return batchErr
	}
	status := "ok"
	if batchErr != nil {
		status = "failed"
	}
	if _, err := fmt.Fprintf(w, "batch %d: %s\n", serial, status); err != nil {
		return errors.Join(batchErr, fmt.Errorf("write batch %d validation result: %w", serial, err))
	}
	return batchErr
}

func reportFinalValidation(w io.Writer, v glaciate.Validator, finalErr error) error {
	if w == nil {
		return finalErr
	}
	batch, found := v.FinalBatch()
	if !found {
		return finalErr
	}
	if err := reportBatchValidation(w, batch.Serial, finalErr); err != nil {
		return err
	}
	if batch.Verified {
		if _, err := fmt.Fprintf(w, "final BLAKE3: %x\nfinal CRC32C: %08x\n", batch.BLAKE3, batch.CRC32C); err != nil {
			return fmt.Errorf("write final validation checksums: %w", err)
		}
	}
	return nil
}
