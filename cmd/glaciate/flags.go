package main

import (
	"fmt"
	"strconv"
	"strings"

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
		Value:   35,
		Usage:   "redundant shards as a whole-number `percentage` of quorum shards, rounded up (requires %)",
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
	value *uint8
}

func (redundancyValue) Create(value uint8, destination *uint8, _ cli.NoConfig) cli.Value {
	*destination = value
	return &redundancyValue{value: destination}
}

func (redundancyValue) ToString(value uint8) string {
	return strconv.FormatUint(uint64(value), 10) + "%"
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
	*v.value = uint8(value)
	return nil
}

func (v *redundancyValue) Get() any {
	return *v.value
}

func (v *redundancyValue) String() string {
	return v.ToString(*v.value)
}
