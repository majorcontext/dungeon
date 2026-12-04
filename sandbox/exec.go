package sandbox

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/majorcontext/dungeon/sandbox/vocab"
)

var (
	ErrAgentRefused     = errors.New("agent: refused")
	ErrAgentPinMismatch = errors.New("agent: server key does not match the pin")
)

type Execer interface {
	// Exec runs one bounded command and returns its output. A zero Timeout adds no bound beyond ctx.
	Exec(ctx context.Context, box Key, a AgentAccess, cmd ExecCommand) (ExecResult, error)
	// PTY streams a terminal until the command exits or ctx ends.
	PTY(ctx context.Context, box Key, a AgentAccess, opts PTYOptions) (PTYResult, error)
	// Start runs a command as a streaming Process. The process ends when ctx ends, req.Timeout passes, or Close is called.
	Start(ctx context.Context, box Key, a AgentAccess, req StreamRequest) (Process, error)
}

type StreamRequest struct {
	Cmd     []string
	Env     map[string]string
	Dir     string
	Timeout time.Duration
}

// Process is a running streaming command. Stdout and Stderr hold a bounded buffer each: the caller must read both,
// or call Close, for Wait to return.
type Process interface {
	Stdin() io.WriteCloser
	Stdout() io.Reader
	Stderr() io.Reader
	// Wait returns the exit code. A timeout fails with context.DeadlineExceeded and a cancelled ctx with its error.
	Wait() (exitCode int, err error)
	Close() error
}

type FileReader interface {
	ReadFile(ctx context.Context, box Key, a AgentAccess, name string) ([]byte, error)
}

type PTYOptions struct {
	Cmd    []string
	Env    map[string]string
	Stdin  io.Reader
	Stdout io.Writer
	Resize TerminalSizeQueue
}

type PTYResult struct{ ExitCode int }

type (
	ExecCommand       = vocab.ExecCommand
	ExecResult        = vocab.ExecResult
	TerminalSize      = vocab.TerminalSize
	TerminalSizeQueue = vocab.TerminalSizeQueue
)
