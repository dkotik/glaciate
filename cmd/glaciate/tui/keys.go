package tui

import (
	"strings"

	"charm.land/bubbles/v2/key"
)

type keyMap struct {
	Up, Down, Left, Right, PreviousPage, NextPage, First, Last key.Binding
	Focus, Details, Escape, Jump, Refresh, Scan, Help, Quit    key.Binding
}

var keys = keyMap{
	Up:           key.NewBinding(key.WithKeys("up", "k"), key.WithHelp("↑/k", "up")),
	Down:         key.NewBinding(key.WithKeys("down", "j"), key.WithHelp("↓/j", "down")),
	Left:         key.NewBinding(key.WithKeys("left", "h"), key.WithHelp("←/h", "previous shard")),
	Right:        key.NewBinding(key.WithKeys("right", "l"), key.WithHelp("→/l", "next shard")),
	PreviousPage: key.NewBinding(key.WithKeys("pgup"), key.WithHelp("pgup", "previous page")),
	NextPage:     key.NewBinding(key.WithKeys("pgdown"), key.WithHelp("pgdown", "next page")),
	First:        key.NewBinding(key.WithKeys("home"), key.WithHelp("home", "first shard")),
	Last:         key.NewBinding(key.WithKeys("end"), key.WithHelp("end", "last shard")),
	Focus:        key.NewBinding(key.WithKeys("tab", "shift+tab"), key.WithHelp("tab", "switch focus")),
	Details:      key.NewBinding(key.WithKeys("enter"), key.WithHelp("enter", "details")),
	Escape:       key.NewBinding(key.WithKeys("esc"), key.WithHelp("esc", "back/cancel prompt")),
	Jump:         key.NewBinding(key.WithKeys("g"), key.WithHelp("g", "jump (index / p:page / b:byte)")),
	Refresh:      key.NewBinding(key.WithKeys("r"), key.WithHelp("r", "refresh source")),
	Scan:         key.NewBinding(key.WithKeys("s"), key.WithHelp("s", "start/stop scan")),
	Help:         key.NewBinding(key.WithKeys("?"), key.WithHelp("?", "help")),
	Quit:         key.NewBinding(key.WithKeys("q", "ctrl+c"), key.WithHelp("q", "quit")),
}

func keyHelpLines() []string {
	var lines []string
	for _, group := range [][]key.Binding{
		{keys.Up, keys.Down, keys.Left, keys.Right},
		{keys.PreviousPage, keys.NextPage, keys.First, keys.Last},
		{keys.Focus, keys.Details, keys.Escape},
		{keys.Jump}, {keys.Refresh, keys.Scan}, {keys.Help, keys.Quit},
	} {
		var labels []string
		for _, binding := range group {
			help := binding.Help()
			labels = append(labels, help.Key+" "+help.Desc)
		}
		lines = append(lines, strings.Join(labels, " · "))
	}
	return append(lines,
		"Detail focus: arrows scroll hex rows; pgup/pgdown scroll a viewport.",
		"Jump: bare index or b:byte is zero-based; p:page is one-based.",
		"In a jump prompt, q is not quit; Ctrl-C always cancels and quits.")
}

func shortHelp() string {
	var labels []string
	for _, binding := range []key.Binding{keys.Focus, keys.Details, keys.Scan, keys.Help, keys.Quit} {
		help := binding.Help()
		labels = append(labels, help.Key+" "+help.Desc)
	}
	return strings.Join(labels, " · ")
}
