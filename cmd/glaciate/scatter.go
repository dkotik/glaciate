package main

import (
	"context"
	"runtime"

	glaciate "github.com/dkotik/glaciate"
	"github.com/urfave/cli/v3"
	"golang.org/x/sync/errgroup"
)

func commandScatter(ctx context.Context, ctxCLI *cli.Command) (err error) {
	sources := ctxCLI.Args().Slice()
	if len(sources) == 0 {
		return cli.ShowSubcommandHelp(ctxCLI)
	}
	redundancyOption, err := getRedundancyOption(ctxCLI)
	if err != nil {
		return err
	}
	shardSizeOption, err := getShardSizeOption(ctxCLI, sources)
	if err != nil {
		return err
	}
	options := glaciate.WithOptions(
		glaciate.WithQuorumShards(uint8(ctxCLI.Uint("quorum"))),
		redundancyOption,
		shardSizeOption,
		glaciate.WithTelomeres(ctxCLI.Int("telomeres")),
	)

	return bindToOperatingSystemSignalContext(
		ctx,
		func() error {
			wg, ctx := errgroup.WithContext(ctx)
			wg.SetLimit(runtime.NumCPU())
			output := ctxCLI.String("output")

			for _, source := range sources {
				wg.Go(func() error {
					return glaciate.Scatter(
						ctx,
						output,
						source,
						options,
					)
				})
			}
			return wg.Wait()
		},
		func() error { return nil },
	)
}
