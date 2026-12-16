package main

import (
	"context"
	"io"

	"github.com/dkotik/glaciate"
	"github.com/urfave/cli/v3"
)

func cmdInflate(ctx context.Context, c *cli.Command) error {
	sources := c.Args().Slice()
	if len(sources) == 0 {
		return cli.ShowSubcommandHelp(c)
	}
	return nil
}

func inflate(
	ctx context.Context,
	w glaciate.BatchWriter,
	r io.Reader,
	redundancy uint8,
) error {
	// fill out [@inflate.go](file:///Users/dima/Documents/glaciate/cmd/glaciate/inflate.go) with the following steps:

	// 1. create reader from each source.
	// 2. from output file
	return nil
}
