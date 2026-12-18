/*
Package main provides a command line interface to:

- [glaciate.Inflate]
- [glaciate.Split]
- [glaciate.Scatter]
*/
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"

	"github.com/urfave/cli/v3"
)

func main() {
	app := &cli.Command{
		Name:        "glaciate",
		Usage:       "protect files from partial loss or corruption",
		Description: "By default, encoding writes SOURCE.gla next to the source. Use '-' with --output to encode standard input.",
		ArgsUsage:   "[SOURCE|-]",
		Flags: []cli.Flag{
			flagOutput,
			flagRedundancy,
			flagSplit,
		},
		Commands: []*cli.Command{
			{
				Name:      "inspect",
				Usage:     "interactively inspect files or directories for data shards (--output is ignored)",
				ArgsUsage: "[...FILES]",
				Action:    cmdInspect,
			},
			{
				Name:        "restore",
				Usage:       "recover one original file from encoded files or extracted shards",
				Description: "Pass shards from one original. Naming a split part also finds its sibling parts in the same directory. Without --output, strip .gla and the split marker from the first input's name, or append .restored to other names. Existing files are not overwritten.",
				ArgsUsage:   "[...FILES]",
				Action:      cmdRestore,
			},
			{
				Name:  "validate",
				Usage: "verify the integrity of one encoded original without restoring it",
				Description: "Pass encoded files or extracted shards from one original. Naming a split part discovers and requires all siblings in the same directory. " +
					"Checks shard CRC32C, parity, and cumulative CRC32C and BLAKE3. Silent on success unless --verbose is set; --output is ignored.",
				ArgsUsage: "[...FILES]",
				Flags:     []cli.Flag{flagVerbose},
				Action:    cmdValidate,
			},
			{
				Name:        "extract",
				Usage:       "split files into component shards for forensic analysis",
				Description: "Create a SOURCE.shards directory next to each source, or under the directory supplied with --output. Existing destinations are not overwritten.",
				ArgsUsage:   "[...FILES]",
				Action:      cmdExtract,
			},
			{
				Name:        "checksum",
				Usage:       "print a CRC32C for raw or Glaciate files",
				Description: "Probe the first eight shard-sized records. If any shard validates, print the stored file CRC32C and log invalid shards. Otherwise checksum the input bytes directly.",
				ArgsUsage:   "[...FILES]",
				Flags:       []cli.Flag{},
				Action:      cmdChecksum,
			},
			{
				Name:  "version",
				Usage: "print version details",
				Action: func(context.Context, *cli.Command) (err error) {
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
		Action: cmdInflate,
	}

	ctx, cancel := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer cancel()
	if err := app.Run(ctx, os.Args); err != nil {
		log.Fatal(err)
	}
}
