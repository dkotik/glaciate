package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/dkotik/glaciate"
	"github.com/urfave/cli/v3"
	"golang.org/x/sync/errgroup"
)

func cmdInflate(ctx context.Context, c *cli.Command) (err error) {
	sources := c.Args().Slice()
	if len(sources) == 0 {
		return cli.ShowSubcommandHelp(c)
	}
	if len(sources) != 1 {
		return fmt.Errorf("inflate currently supports exactly one source")
	}

	source, err := os.Open(sources[0])
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, source.Close()) }()

	destination := sources[0] + ".gla"
	if c.IsSet(flagOutput.Name) {
		destination = c.String(flagOutput.Name)
	}
	splitCount := int(c.Uint8(flagSplit.Name))
	if splitCount == 0 {
		return fmt.Errorf("split must be at least 1")
	}
	outputs := make([]io.ReadWriteSeeker, splitCount)
	ready := false
	for i := range outputs {
		path := splitOutputPath(destination, i+1, splitCount)
		// Never truncate an existing file, including the source itself.
		output, openErr := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
		if openErr != nil {
			return openErr
		}
		defer func() {
			err = errors.Join(err, output.Close())
			if !ready {
				err = errors.Join(err, os.Remove(path))
			}
		}()
		outputs[i] = output
	}
	ready = true

	percent := int(c.Uint8(flagRedundancy.Name))
	redundancy := uint8((glaciate.BatchQuorum*percent + 99) / 100)
	return inflate(ctx, glaciate.NewMultiWriter(outputs...), source, redundancy)
}

func splitOutputPath(destination string, index, count int) string {
	if count == 1 {
		return destination
	}
	extension := filepath.Ext(destination)
	base := strings.TrimSuffix(destination, extension)
	if extension == "" {
		extension = ".gla"
	}
	return fmt.Sprintf("%s.%dof%d%s", base, index, count, extension)
}

func inflate(
	ctx context.Context,
	w glaciate.BatchWriter,
	r io.Reader,
	redundancy uint8,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	columns := glaciate.BatchQuorum + int(redundancy)
	if columns > 255 {
		return fmt.Errorf("interweaving supports at most 255 shards per batch, got %d", columns)
	}

	pipelineCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	group, workCtx := errgroup.WithContext(pipelineCtx)
	limit := min(glaciate.BatchQuorum+1, runtime.NumCPU())
	group.SetLimit(limit)

	grouped := make(chan [][]byte, 1)
	interweaved := make(chan [][]byte, 1)
	send := func(destination chan<- [][]byte, batches [][]byte) error {
		select {
		case destination <- batches:
			return nil
		case <-workCtx.Done():
			return workCtx.Err()
		}
	}

	produce := func(emit func([][]byte) error) error {
		const groupSize = 8
		batches := make([][]byte, 0, groupSize)
		checksum := glaciate.NewCastagnoliHash()
		for chunk, err := range glaciate.EachPrefixedChunk(workCtx, r, checksum) {
			if err != nil {
				return err
			}
			// Snapshot the cumulative source CRC before encoding metadata and parity.
			binary.BigEndian.PutUint32(chunk.Chunk[:glaciate.ChecksumLength], checksum.Sum32())
			batch, err := glaciate.NewBatch(chunk, redundancy)
			if err != nil {
				return err
			}
			batches = append(batches, batch)
			if len(batches) == groupSize {
				if err := emit(batches); err != nil {
					return err
				}
				batches = make([][]byte, 0, groupSize)
			}
		}
		if len(batches) != 0 {
			return emit(batches)
		}
		return nil
	}
	interweave := func(batches [][]byte) error {
		glaciate.Interweave(batches, uint8(columns))
		return send(interweaved, batches)
	}

	if limit == 1 {
		// A blocking two-stage pipeline cannot share a single errgroup slot.
		group.Go(func() error {
			defer close(interweaved)
			return produce(interweave)
		})
	} else {
		group.Go(func() error {
			defer close(grouped)
			return produce(func(batches [][]byte) error { return send(grouped, batches) })
		})
		group.Go(func() error {
			defer close(interweaved)
			for {
				select {
				case <-workCtx.Done():
					return workCtx.Err()
				case batches, ok := <-grouped:
					if !ok {
						return nil
					}
					if err := interweave(batches); err != nil {
						return err
					}
				}
			}
		})
	}

	var writeErr error
	for batches := range interweaved {
		if workCtx.Err() != nil {
			break
		}
		if writeErr = w.WriteBatches(batches); writeErr != nil {
			cancel()
			break
		}
	}
	if err := group.Wait(); writeErr != nil {
		return writeErr
	} else if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return w.Close(ctx)
}
