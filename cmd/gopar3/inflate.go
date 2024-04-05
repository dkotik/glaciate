package main

import (
	"github.com/dkotik/gopar3"
	"github.com/urfave/cli/v2"
)

func commandInflate(ctx *cli.Context) (err error) {
	sources := ctx.Args().Slice()
	if len(sources) == 0 {
		return cli.ShowSubcommandHelp(ctx)
	}
	redundancyOption, err := getRedundancyOption(ctx)
	if err != nil {
		return err
	}
	shardSizeOption, err := getShardSizeOption(ctx, sources)
	if err != nil {
		return err
	}

	options := gopar3.WithOptions(
		gopar3.WithQuorumShards(uint8(ctx.Uint("quorum"))),
		redundancyOption,
		shardSizeOption,
		gopar3.WithTelomeres(ctx.Int("telomeres")),
	)
	for _, source := range sources {
		if err = bindToOperatingSystemSignalContext(
			ctx.Context,
			func() error {
				return gopar3.Inflate(
					ctx.Context,
					ctx.String("output"),
					source,
					options,
				)
			},
			func() error { return nil },
		); err != nil {
			return err
		}
	}
	return nil
}
