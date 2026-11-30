package main

import (
	"context"
	"encoding/json"
	"os"

	"github.com/dkotik/gopar3"
	"github.com/urfave/cli/v3"
)

func commandInspect(ctx context.Context, ctxCLI *cli.Command) (err error) {
	sources := ctxCLI.Args().Slice()
	if len(sources) == 0 {
		return cli.ShowSubcommandHelp(ctxCLI)
	}
	return bindToOperatingSystemSignalContext(
		ctx,
		func() error {
			index, err := gopar3.NewIndex(ctx, sources...)
			if err != nil {
				return err
			}
			encoder := json.NewEncoder(os.Stdout)
			encoder.SetEscapeHTML(false)
			encoder.SetIndent("", "  ")
			return encoder.Encode(index)
		},
		func() error { return nil },
	)
}
