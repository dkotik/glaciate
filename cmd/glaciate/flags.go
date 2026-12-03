package main

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	glaciate "github.com/dkotik/glaciate"
	"github.com/urfave/cli/v3"
)

var (
	// TODO: SDTIN SDTOUT flags
	// growth      = flag.Float64P("growth", "g", 1.3, "all fragments together will take up this much\nmore space than the input")
	// telomeres   = flag.UintP("telomeres", "t", 8, "length of telomere padding protecting\nshard boundaries more padding increases\noutput resilience")
	// version = "Alpha"

	flagOutput = &cli.StringFlag{
		Name:    "output",
		Aliases: []string{"o"},
		Value:   ".",
		Usage:   "`destination` for created files",
	}

	flagTelomeres = &cli.UintFlag{
		Name:    "telomeres",
		Aliases: []string{"t"},
		Value:   11,
		Usage:   "`number` of telomere bytes \":\" that protect each data shard",
	}

	flagQuorum = &cli.UintFlag{
		Name:    "quorum",
		Aliases: []string{"q"},
		Value:   5,
		Usage:   "`number` of intact shards required for restoration",
	}

	flagRedundancy = &cli.StringFlag{
		Name:    "redundancy",
		Aliases: []string{"r"},
		Value:   "35%",
		Usage:   "number of redudant shards to create or percentage of quorum shards rounded up",
	}

	flagSize = &cli.UintFlag{
		Name:    "size",
		Aliases: []string{"s"},
		// Value:   1 << 20, // 1MB
		Usage:       "size of each shard in `bytes` without the metadata",
		DefaultText: "~1/24th of file size or 1MB",
	}
)

func getShardSizeOption(ctx *cli.Command, sources []string) (glaciate.Option, error) {
	if size := ctx.Uint("size"); size > 0 {
		return glaciate.WithShardSize(size), nil
	}
	// sources := ctx.Args().Slice()
	sizeSum := int64(128)
	for _, source := range sources {
		info, err := os.Stat(source)
		if err != nil {
			return nil, err
		}
		sizeSum += info.Size()
	}
	return glaciate.WithShardSize(min(
		1<<20, // 1MB
		uint(sizeSum/int64(len(sources)*24)),
	)), nil
}

func getRedundancyOption(ctx *cli.Command) (glaciate.Option, error) {
	redundancy := strings.TrimSpace(ctx.String("redundancy"))
	if len(redundancy) == 0 {
		return nil, errors.New("redundancy is not set")
	}
	if last := len(redundancy) - 1; redundancy[last] == '%' {
		percent, err := strconv.Atoi(redundancy[:last])
		if err != nil || percent < 1 {
			return nil, fmt.Errorf("cannot parse redundancy percentage %q: %w", redundancy, err)
		}
		return glaciate.WithRedundancy(1.0 + float64(percent)/100), nil
	}
	number, err := strconv.Atoi(redundancy)
	if err != nil || number < 1 || number > 254 {
		return nil, fmt.Errorf("cannot parse redundancy percentage %q: %w", redundancy, err)
	}
	return glaciate.WithRedundantShards(uint8(number)), nil
}
