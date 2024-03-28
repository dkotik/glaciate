package main

import (
	"context"
	"errors"
	"os"

	"github.com/dkotik/gopar3"
	"github.com/urfave/cli/v2"
)

func commandRestore(cliCtx *cli.Context) (err error) {
	sources := cliCtx.Args().Slice()
	if len(sources) == 0 {
		return cli.ShowSubcommandHelp(cliCtx)
	}

	// TODO: apply bindToOperatingSystemSignalContext here?
	index, err := gopar3.NewIndex(cliCtx.Context, sources...)
	if err != nil {
		return err
	}
	if len(index) == 0 {
		return errors.New("no files to restore")
	}

	var w *os.File
	for differentiator, file := range index {
		w, err = os.Create(differentiator + ".tmp") // TODO: check if exists
		if err != nil {
			return err
		}
		if err = bindToOperatingSystemSignalContext(
			context.Background(),
			func() error {
				return gopar3.Restore(cliCtx.Context, w, file)
			},
			func() error { return w.Close() },
		); err != nil {
			return err
		}
		break
	}

	return err
}
