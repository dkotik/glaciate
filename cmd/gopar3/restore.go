package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/dkotik/gopar3"
	"github.com/urfave/cli/v2"
	"golang.org/x/sync/errgroup"
)

func commandRestore(cliCtx *cli.Context) (err error) {
	sources := cliCtx.Args().Slice()
	if len(sources) == 0 {
		return cli.ShowSubcommandHelp(cliCtx)
	}
	output := cliCtx.String("output")
	info, err := os.Stat(output)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	} else if !info.IsDir() {
		return fmt.Errorf("output path is not a directory: %s", output)
	}

	return bindToOperatingSystemSignalContext(
		cliCtx.Context,
		func() (err error) {
			index, err := gopar3.NewIndex(cliCtx.Context, sources...)
			if err != nil {
				return err
			}
			if len(index) == 0 {
				return errors.New("no files to restore")
			}
			wg, ctx := errgroup.WithContext(cliCtx.Context)
			wg.SetLimit(runtime.NumCPU())
			for differentiator, source := range index {
				if source.Error != "" || len(source.Shards) < 1 {
					continue // TODO: explicit?
				}

				source := source
				base := strings.TrimSuffix(
					filepath.Base(source.Shards[0].Source),
					".gopar3",
				)
				ext := filepath.Ext(base)
				destination := filepath.Join(
					output,
					strings.TrimSuffix(base, ext)+differentiator+ext,
				)
				wg.Go(func() (err error) {
					if _, err = os.Stat(destination); err != nil {
						if !errors.Is(err, os.ErrNotExist) {
							return err
						}
					} else {
						return fmt.Errorf("file already exists: %s", destination)
					}
					w, err := os.Create(destination)
					if err != nil {
						return err
					}
					defer func() {
						err = errors.Join(err, w.Close())
					}()
					return gopar3.Restore(ctx, w, source)
				})
			}
			return wg.Wait()
		},
		func() error { return nil },
	)
	return err
}
