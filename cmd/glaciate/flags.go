package main

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/dkotik/glaciate"
	"github.com/urfave/cli/v3"
)

var (
	flagOutput = &cli.StringFlag{
		Name:    "output",
		Aliases: []string{"o"},
		Usage:   "output `path` (see command help for defaults)",
	}

	flagSplit = &cli.FlagBase[uint8, cli.NoConfig, splitValue]{
		Name:    "split",
		Aliases: []string{"s"},
		Value:   1,
		Usage:   "split output into multiple files (default: 1)",
	}

	flagRedundancy = &cli.FlagBase[uint8, cli.NoConfig, redundancyValue]{
		Name:    "redundancy",
		Aliases: []string{"r"},
		Value:   15,
		Usage:   "minimum output growth as a whole-number `percentage` of the source size (requires %, 15% is the minimum)",
	}

	flagVerbose = &cli.BoolFlag{
		Name:  "verbose",
		Usage: "print batch validation results and the verified final BLAKE3 and CRC32C",
	}
)

type splitValue struct {
	value *uint8
}

func (splitValue) Create(value uint8, destination *uint8, _ cli.NoConfig) cli.Value {
	*destination = value
	return &splitValue{value: destination}
}

func (splitValue) ToString(value uint8) string {
	return strconv.FormatUint(uint64(value), 10)
}

func (v *splitValue) Set(input string) error {
	value, err := strconv.ParseUint(input, 10, 8)
	if err != nil {
		return fmt.Errorf("split must be a whole-number file count from 1 to 255: %w", err)
	}
	if value == 0 {
		return fmt.Errorf("split must be a whole-number file count from 1 to 255")
	}
	*v.value = uint8(value)
	return nil
}

func (v *splitValue) Get() any {
	return *v.value
}

func (v *splitValue) String() string {
	return v.ToString(*v.value)
}

type redundancyValue struct {
	percent *uint8
}

func (redundancyValue) Create(percent uint8, destination *uint8, _ cli.NoConfig) cli.Value {
	*destination = percent
	return &redundancyValue{percent: destination}
}

func (redundancyValue) ToString(percent uint8) string {
	return strconv.FormatUint(uint64(percent), 10) + "%"
}

func (v *redundancyValue) Set(input string) error {
	percent, ok := strings.CutSuffix(input, "%")
	if !ok {
		return fmt.Errorf("redundancy must end with %%: %q", input)
	}
	value, err := strconv.ParseUint(percent, 10, 8)
	if err != nil {
		return fmt.Errorf("redundancy must be a whole-number percentage from 0%% to 255%%: %w", err)
	}
	*v.percent = uint8(value)
	return nil
}

// Get returns the fewest parity shards that reach the requested growth for a
// full batch. Use the original data capacity so final padding doesn't count
// toward the target, and the total shard length to include tags and telomeres.
func (v *redundancyValue) Get() any {
	const (
		batchDataBytes  = glaciate.BatchQuorum*glaciate.ShardDataLength - glaciate.BatchPrefixLength
		scaledShardSize = 100 * glaciate.ShardLength
	)
	scaledMinimum := batchDataBytes * (100 + int(*v.percent))
	shards := (scaledMinimum + scaledShardSize - 1) / scaledShardSize
	return uint8(max(1, shards-glaciate.BatchQuorum))
}

func (v *redundancyValue) String() string {
	return v.ToString(*v.percent)
}
