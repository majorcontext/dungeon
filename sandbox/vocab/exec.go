package vocab

import (
	"io"
	"time"
)

// ExecCommand is one bounded, synchronous command run inside a box's
// sandbox. Env adds to the container's own env. Stdin, when non-nil, is
// streamed to the command. A zero Timeout adds no bound beyond the context.
type ExecCommand struct {
	Cmd       []string
	Env       map[string]string
	Stdin     io.Reader
	Timeout   time.Duration
	TailBytes int
}

// ExecResult is the outcome of a completed ExecCommand.
type ExecResult struct {
	ExitCode int
	Stdout   string
	Stderr   string
}

// TerminalSize is one interactive-shell resize event in character cells.
type TerminalSize struct {
	Width  uint16
	Height uint16
}

// TerminalSizeQueue supplies resize events to an ExecStream Tty session. Next reports done once the queue is closed; size is then the zero value and must be ignored.
type TerminalSizeQueue interface {
	Next() (size TerminalSize, done bool)
}
