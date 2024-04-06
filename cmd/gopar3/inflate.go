package main

import (
	"runtime"

	"github.com/dkotik/gopar3"
	"github.com/urfave/cli/v2"
	"golang.org/x/sync/errgroup"
)

func commandInflate(ctxCLI *cli.Context) (err error) {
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
		ctxCLI.Context,
		func() error {
			wg, ctx := errgroup.WithContext(ctxCLI.Context)
			wg.SetLimit(runtime.NumCPU())
			output := ctxCLI.String("output")

			for _, source := range sources {
				source := source
				wg.Go(func() error {
					return gopar3.Inflate(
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
