package main

import (
	"context"
	"runtime"

	"github.com/dkotik/gopar3"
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
	options := gopar3.WithOptions(
		gopar3.WithQuorumShards(uint8(ctxCLI.Uint("quorum"))),
		redundancyOption,
		shardSizeOption,
		gopar3.WithTelomeres(ctxCLI.Int("telomeres")),
	)

	return bindToOperatingSystemSignalContext(
		ctx,
		func() error {
			wg, ctx := errgroup.WithContext(ctx)
			wg.SetLimit(runtime.NumCPU())
			output := ctxCLI.String("output")

			for _, source := range sources {
				wg.Go(func() error {
					return gopar3.Scatter(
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
