package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/urfave/cli/v3"
)

func runInspectCommand(ctx context.Context, output io.Writer, args ...string) error {
	outputFlag := *flagOutput
	command := &cli.Command{
		Name: "glaciate", Writer: output, ErrWriter: io.Discard,
		Flags: []cli.Flag{&outputFlag},
		Commands: []*cli.Command{{
			Name: "inspect", Usage: "interactively inspect data shards", ArgsUsage: "[...FILES]",
			Action: cmdInspect,
		}},
	}
	return command.Run(ctx, append([]string{"glaciate", "inspect"}, args...))
}

func TestCmdInspectHelp(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		args   []string
		cancel bool
	}{
		{name: "no arguments"},
		{name: "explicit help", args: []string{"--help"}},
		{name: "inherited output flag", args: []string{"--output", "ignored.gla"}},
		{name: "inherited output alias", args: []string{"-o", "ignored.gla"}},
		{name: "canceled without arguments", cancel: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tt.cancel {
				cancel()
			}
			var output bytes.Buffer
			if err := runInspectCommand(ctx, &output, tt.args...); err != nil {
				t.Fatal(err)
			}
			if got := output.String(); !strings.Contains(got, "glaciate inspect") || !strings.Contains(got, "[...FILES]") {
				t.Errorf("output does not contain inspect help: %q", got)
			}
		})
	}
}

func TestCmdInspectCanceled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
	}{
		{name: "one path", args: []string{"input.gla"}},
		{name: "multiple paths", args: []string{"input.gla", "a directory"}},
		{name: "inherited output ignored", args: []string{"--output", "ignored.gla", "input.gla"}},
		{name: "option-like path", args: []string{"--", "-input.gla"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			var output bytes.Buffer
			if err := runInspectCommand(ctx, &output, tt.args...); !errors.Is(err, context.Canceled) {
				t.Fatalf("Run() = %v, want context.Canceled", err)
			}
			if output.Len() != 0 {
				t.Errorf("canceled inspect wrote CLI output: %q", output.String())
			}
		})
	}
}
