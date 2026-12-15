package main

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/urfave/cli/v3"
)

func TestRedundancyFlag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		args    []string
		want    uint8
		wantErr string
	}{
		{name: "default", want: 35},
		{name: "percentage", args: []string{"--redundancy", "80%"}, want: 80},
		{name: "alias", args: []string{"-r", "50%"}, want: 50},
		{name: "equals syntax", args: []string{"--redundancy=75%"}, want: 75},
		{name: "zero", args: []string{"-r", "0%"}, want: 0},
		{name: "above one hundred", args: []string{"-r", "150%"}, want: 150},
		{name: "maximum", args: []string{"-r", "255%"}, want: 255},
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

			err := command.Run(context.Background(), append([]string{"test"}, tt.args...))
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

	if got := flagRedundancy.GetValue(); got != "35%" {
		t.Errorf("default text = %q, want %q", got, "35%")
	}
}
