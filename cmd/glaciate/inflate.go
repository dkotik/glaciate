package main

import (
	"context"

	"github.com/urfave/cli/v3"
)

func inflate(ctx context.Context, c *cli.Command) error {
	sources := c.Args().Slice()
	if len(sources) == 0 {
		return cli.ShowSubcommandHelp(c)
	}
	return nil
}
