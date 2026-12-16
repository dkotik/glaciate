package main

import (
	"context"

	"github.com/dkotik/glaciate/cmd/glaciate/tui"
	"github.com/urfave/cli/v3"
)

func cmdInspect(ctx context.Context, c *cli.Command) error {
	if c.Args().Len() == 0 {
		return cli.ShowSubcommandHelp(c)
	}
	return tui.Run(ctx, c.Args().Slice())
}
