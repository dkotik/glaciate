package main

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/urfave/cli/v3"
)

func TestSplitFlag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		args    []string
		want    uint8
		wantErr bool
	}{
		{name: "default", want: 1},
		{name: "one file", args: []string{"--split", "1"}, want: 1},
		{name: "multiple files", args: []string{"--split", "8"}, want: 8},
		{name: "alias", args: []string{"-s", "3"}, want: 3},
		{name: "equals syntax", args: []string{"--split=12"}, want: 12},
		{name: "maximum", args: []string{"--split", "255"}, want: 255},
		{name: "zero", args: []string{"--split", "0"}, wantErr: true},
		{name: "empty", args: []string{"--split="}, wantErr: true},
		{name: "negative", args: []string{"--split", "-1"}, wantErr: true},
		{name: "overflow", args: []string{"--split", "256"}, wantErr: true},
		{name: "fraction", args: []string{"--split", "1.5"}, wantErr: true},
		{name: "non numeric", args: []string{"--split", "abc"}, wantErr: true},
		{name: "percentage", args: []string{"--split", "35%"}, wantErr: true},
		{name: "whitespace", args: []string{"--split", " 8"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			flag := *flagSplit
			called := false
			command := &cli.Command{
				Name: "test", Flags: []cli.Flag{&flag}, Writer: io.Discard, ErrWriter: io.Discard,
				Action: func(_ context.Context, c *cli.Command) error {
					called = true
					value, ok := c.Value("split").(uint8)
					if !ok {
						t.Fatalf("split has type %T, want uint8", c.Value("split"))
					}
					if value != tt.want || c.Uint8("split") != tt.want {
						t.Errorf("split = %d, want %d", value, tt.want)
					}
					return nil
				},
			}
			err := command.Run(t.Context(), append([]string{"test"}, tt.args...))
			if tt.wantErr {
				if err == nil || !strings.Contains(err.Error(), "whole-number file count from 1 to 255") {
					t.Fatalf("Run() = %v, want invalid file-count error", err)
				}
				if called {
					t.Error("action ran despite invalid split count")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !called {
				t.Error("action did not run")
			}
		})
	}
}

func TestSplitFlagDefaultText(t *testing.T) {
	t.Parallel()

	if got := flagSplit.GetValue(); got != "1" {
		t.Errorf("default text = %q, want %q", got, "1")
	}
}

func TestRedundancyFlag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		args    []string
		want    uint8
		wantErr string
	}{
		{name: "default", want: 1},
		{name: "percentage", args: []string{"--redundancy", "80%"}, want: 6},
		{name: "alias", args: []string{"-r", "50%"}, want: 4},
		{name: "equals syntax", args: []string{"--redundancy=75%"}, want: 6},
		{name: "zero still gets one parity shard", args: []string{"-r", "0%"}, want: 1},
		{name: "one parity shard meets 15 percent", args: []string{"-r", "15%"}, want: 1},
		{name: "one parity shard falls short of 16 percent", args: []string{"-r", "16%"}, want: 2},
		{name: "framing and batch tag count toward 58 percent", args: []string{"-r", "58%"}, want: 4},
		{name: "59 percent requires rounding up", args: []string{"-r", "59%"}, want: 5},
		{name: "above one hundred", args: []string{"-r", "150%"}, want: 11},
		{name: "maximum", args: []string{"-r", "255%"}, want: 18},
		{name: "missing percent", args: []string{"-r", "35"}, wantErr: "redundancy must end with %"},
		{name: "empty", args: []string{"--redundancy="}, wantErr: "redundancy must end with %"},
		{name: "missing number", args: []string{"-r", "%"}, wantErr: "whole-number percentage"},
		{name: "overflow", args: []string{"-r", "256%"}, wantErr: "whole-number percentage"},
		{name: "negative", args: []string{"-r", "-1%"}, wantErr: "whole-number percentage"},
		{name: "fraction", args: []string{"-r", "35.5%"}, wantErr: "whole-number percentage"},
		{name: "non numeric", args: []string{"-r", "abc%"}, wantErr: "whole-number percentage"},
		{name: "duplicate percent", args: []string{"-r", "35%%"}, wantErr: "whole-number percentage"},
		{name: "trailing whitespace", args: []string{"-r", "35% "}, wantErr: "redundancy must end with %"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			flag := *flagRedundancy
			called := false
			command := &cli.Command{
				Name:      "test",
				Flags:     []cli.Flag{&flag},
				Writer:    io.Discard,
				ErrWriter: io.Discard,
				Action: func(_ context.Context, c *cli.Command) error {
					called = true
					value, ok := c.Value("redundancy").(uint8)
					if !ok {
						t.Fatalf("redundancy has type %T, want uint8", c.Value("redundancy"))
					}
					if value != tt.want || c.Uint8("redundancy") != tt.want {
						t.Errorf("redundancy = %d, want %d", value, tt.want)
					}
					return nil
				},
			}

			err := command.Run(t.Context(), append([]string{"test"}, tt.args...))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("Run() error = %v, want error containing %q", err, tt.wantErr)
				}
				if called {
					t.Error("action ran despite invalid redundancy")
				}
				return
			}
			if err != nil {
				t.Fatalf("Run() error = %v", err)
			}
			if !called {
				t.Error("action did not run")
			}
		})
	}
}

func TestRedundancyFlagDefaultText(t *testing.T) {
	t.Parallel()

	if got := flagRedundancy.GetValue(); got != "15%" {
		t.Errorf("default text = %q, want %q", got, "15%")
	}
}
