package tui

import (
	"context"
	"errors"
	"os"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/term"
)

// Run starts the interactive shard inspector on standard input and output.
// Both streams must be terminals.
func Run(ctx context.Context, paths []string) error {
	return runWithIO(ctx, paths, os.Stdin, os.Stdout)
}

func runWithIO(ctx context.Context, paths []string, in, out *os.File) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if in == nil || out == nil || !term.IsTerminal(in.Fd()) || !term.IsTerminal(out.Fd()) {
		return errors.New("inspect requires interactive terminal input and output; use 'glaciate checksum' for scripting")
	}

	model := NewModel(ctx, paths)
	defer func() { err = errors.Join(err, model.Close()) }()

	_, err = tea.NewProgram(model,
		tea.WithContext(ctx),
		tea.WithInput(in),
		tea.WithOutput(out),
	).Run()
	return err
}
