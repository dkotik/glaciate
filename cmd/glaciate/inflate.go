package main

import (
	"context"

	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"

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

	if err := ctx.Err(); err != nil {
		return err
	}

	path := sources[0]
	destination := c.String(flagOutput.Name)
	var source io.ReadSeeker
	if path == "-" {
		if destination == "" || destination == "-" {
			return errors.New("stdin requires --output with a file path")
		}
		source, err = inflateStdin(c.Reader)
		if err != nil {
			return fmt.Errorf("prepare stdin: %w", err)
		}
	} else {
		file, openErr := openInflateSource(path)
		if openErr != nil {
			return fmt.Errorf("open inflate source %q: %w", path, openErr)
		}
		defer func() { err = errors.Join(err, file.Close()) }()
		source = file
		if !c.IsSet(flagOutput.Name) {
			destination = path + ".gla"
		}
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

	redundancy := c.Uint8(flagRedundancy.Name)
	return inflate(ctx, glaciate.NewMultiWriter(outputs...), source, redundancy)
}

func openInflateSource(path string) (*os.File, error) {
	notRegular := errors.New("not a regular file; pipe the source through '-' to read stdin")
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, notRegular
	}
	file, err := openInflateFile(path)
	if err != nil {
		return nil, err
	}
	info, err = file.Stat()
	if err == nil && !info.Mode().IsRegular() {
		err = notRegular
	}
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return file, nil
}

func inflateStdin(input io.Reader) (io.ReadSeeker, error) {
	if file, ok := input.(*os.File); ok {
		info, err := file.Stat()
		if err != nil {
			return nil, err
		}
		if info.IsDir() {
			return nil, errors.New("stdin is a directory")
		}
		// Some devices accept a seek to the current position but cannot rewind.
		if !info.Mode().IsRegular() {
			return newInflateReplay(input), nil
		}
	}
	if r, ok := input.(io.ReadSeeker); ok {
		_, err := r.Seek(0, io.SeekCurrent)
		if err == nil {
			return r, nil
		}
		if !errors.Is(err, syscall.ESPIPE) && !errors.Is(err, errors.ErrUnsupported) {
			return nil, fmt.Errorf("probe seek: %w", err)
		}
	}
	return newInflateReplay(input), nil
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
	r io.ReadSeeker,
	redundancy uint8,
) error {
	return inflateWithIterator(ctx, w, r, redundancy, fixedInflateIterator)
}

func inflateWithIterator(
	ctx context.Context,
	w glaciate.BatchWriter,
	r io.ReadSeeker,
	redundancy uint8,
	newIterator newInflateIterator,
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
		return produceInflateBatches(workCtx, r, redundancy, newIterator, emit)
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
