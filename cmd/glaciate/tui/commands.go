package tui

import (
	"sync"

	tea "charm.land/bubbletea/v2"
)

// A scope closes the gap between program shutdown and already scheduled commands.
// Once closed, even a command invoked late cannot acquire new resources.
type commandScope struct {
	mu     sync.Mutex
	closed bool
	active sync.WaitGroup
}

func (s *commandScope) wrap(command tea.Cmd) tea.Cmd {
	return func() tea.Msg {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil
		}
		s.active.Add(1)
		s.mu.Unlock()
		defer s.active.Done()
		return command()
	}
}

func (s *commandScope) close() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	s.active.Wait()
}
