package main

import (
	"github.com/urfave/cli/v3"
)

var (
	flagOutput = &cli.StringFlag{
		Name:    "output",
		Aliases: []string{"o"},
		Value:   ".",
		Usage:   "`destination` for created files",
	}

	flagRedundancy = &cli.StringFlag{
		Name:    "redundancy",
		Aliases: []string{"r"},
		Value:   "35%",
		Usage:   "number of redudant shards to create or percentage of quorum shards rounded up",
	}
)
