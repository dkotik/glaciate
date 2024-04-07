/*
Package main provides a command line interface to:

- [gopar3.Inflate]
- [gopar3.Split]
- [gopar3.Scatter]
*/
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"runtime/debug"

	"github.com/urfave/cli/v2"
)

func main() {
	app := &cli.App{
		Name:  "gopar3",
		Usage: "protect files from partial loss or corruption",
		Commands: []*cli.Command{
			{
				Name:      "split",
				Usage:     "break input files into pieces, only a quorum of which is needed to recover each original file",
				ArgsUsage: "[...FILES]",
				Flags: []cli.Flag{
					flagOutput,
					flagQuorum,
					flagRedundancy,
					flagSize,
					flagTelomeres,
				},
				Action: commandSplit,
			},
			{
				Name:      "inflate",
				Usage:     "one output file for each input file",
				ArgsUsage: "[...FILES]",
				Flags: []cli.Flag{
					flagOutput,
					flagQuorum,
					flagRedundancy,
					flagSize,
					flagTelomeres,
				},
				Action: commandInflate,
			},
			{
				Name:      "scatter",
				Usage:     "break input files into individual shards, one per file",
				ArgsUsage: "[...FILES]",
				Flags: []cli.Flag{
					flagOutput,
					flagQuorum,
					flagRedundancy,
					flagSize,
					flagTelomeres,
				},
				Action: commandScatter,
			},
			{
				Name:      "inspect",
				Usage:     "scan each input file or directory for data shards",
				ArgsUsage: "[...FILES]",
				Flags:     []cli.Flag{
					// flagOutput,
					// flagQuorum,
					// flagParity,
					// flagSize,
				},
				Action: commandInspect,
			},
			{
				Name:      "restore",
				Usage:     "recover original files from shards kept in source files",
				ArgsUsage: "[...FILES]",
				Flags:     []cli.Flag{},
				Action:    commandRestore,
			},
			{
				Name:      "checksum",
				Usage:     "output a Castagnoli check sum for each source file",
				ArgsUsage: "[...FILES]",
				Flags:     []cli.Flag{},
				Action:    commandChecksum,
			},
			{
				Name:  "version",
				Usage: "print version details",
				Action: func(ctx *cli.Context) (err error) {
					info, ok := debug.ReadBuildInfo()
					if ok {
						for _, kv := range info.Settings {
							if kv.Key == "vcs.revision" {
								fmt.Printf("Version: %s\n", kv.Value)
								return nil
							}
						}
					}
					fmt.Println("Version: development")
					return nil
				},
			},
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := app.RunContext(ctx, os.Args); err != nil {
		log.Fatal(err)
	}
}
