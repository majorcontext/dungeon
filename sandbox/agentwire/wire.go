// Package agentwire holds the wire types of the sandbox agent routes that the sandbox layer calls.
package agentwire

const (
	FrameStart  = "start"
	FrameResize = "resize"
	FrameExit   = "exit"
	FrameError  = "error"

	FrameStdinClose = "stdin_close"
	FrameStdinAck   = "stdin_ack"

	StdinWindow = 256 << 10

	StreamStdin  byte = 0
	StreamStdout byte = 1
	StreamStderr byte = 2

	MaxExecOutputBytes = 1 << 20

	CloseReasonTimeout = "timeout"
)

type ExecCall struct {
	Cmd       []string          `json:"cmd"`
	Env       map[string]string `json:"env,omitempty"`
	Stdin     []byte            `json:"stdin,omitempty"`
	TimeoutMS int64             `json:"timeout_ms,omitempty"`
	TailBytes int               `json:"tail_bytes,omitempty"`
}

type ExecOutcome struct {
	ExitCode int    `json:"exit_code"`
	Stdout   []byte `json:"stdout"`
	Stderr   []byte `json:"stderr"`
}

type Frame struct {
	Type      string            `json:"type"`
	Cmd       []string          `json:"cmd,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	Dir       string            `json:"dir,omitempty"`
	Acked     int               `json:"acked,omitempty"`
	TimeoutMS int64             `json:"timeout_ms,omitempty"`
	Rows      uint16            `json:"rows,omitempty"`
	Cols      uint16            `json:"cols,omitempty"`
	ExitCode  int               `json:"exit_code,omitempty"`
	Message   string            `json:"message,omitempty"`
}

type ErrorReply struct {
	Error string `json:"error"`
}

const (
	FSPathFile   = "/fs/file"
	FSPathList   = "/fs/list"
	FSPathMkdir  = "/fs/mkdir"
	FSPathRemove = "/fs/remove"
	FSPathSealed = "/fs/sealed"

	MaxFileTransferBytes = 256 << 20
	MaxListEntries       = 10000

	CodeNotFound   = "not_found"
	CodePermission = "permission_denied"
	CodeExists     = "exists"
	CodeNotEmpty   = "not_empty"
	CodeSymlink    = "symlink"
	CodeBadKind    = "wrong_kind"
	CodeTooLarge   = "too_large"
	CodeBadPath    = "bad_path"
)

type FSSealedReply struct {
	Path string `json:"path"`
}

type FSEntry struct {
	Name        string `json:"name"`
	Kind        string `json:"kind"`
	Size        int64  `json:"size"`
	Mode        uint32 `json:"mode"`
	ModTimeUnix int64  `json:"mtime_unix_ns"`
}

type FSList struct {
	Entries []FSEntry `json:"entries"`
}

type FSMkdirCall struct {
	Path    string `json:"path"`
	Mode    uint32 `json:"mode"`
	Parents bool   `json:"parents,omitempty"`
}

type FSRemoveCall struct {
	Path string `json:"path"`
}

type Health struct {
	Version string `json:"version"`
	Harness bool   `json:"harness"`
}
