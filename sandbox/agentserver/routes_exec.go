package agentserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"syscall"
	"time"

	"github.com/majorcontext/dungeon/sandbox/agentwire"
)

const (
	maxExecBody   = 16 << 20
	execWaitDelay = 2 * time.Second
)

func (s *Server) exec(w http.ResponseWriter, r *http.Request, _ Caller) {
	var req agentwire.ExecCall
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxExecBody)).Decode(&req); err != nil || len(req.Cmd) == 0 {
		WriteError(w, http.StatusBadRequest, "bad_request")
		return
	}
	ctx := r.Context()
	if req.TimeoutMS > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.TimeoutMS)*time.Millisecond)
		defer cancel()
	}
	cmd := exec.CommandContext(ctx, req.Cmd[0], req.Cmd[1:]...)
	cmd.Env = s.cfg.Environ()
	cmd.Dir = s.cfg.Dir()
	for k, v := range req.Env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	resolveIn(cmd)
	if req.Stdin != nil {
		cmd.Stdin = bytes.NewReader(req.Stdin)
	}
	stdout, stderr := &cappedBuffer{limit: agentwire.MaxExecOutputBytes}, &cappedBuffer{limit: agentwire.MaxExecOutputBytes}
	if req.TailBytes > 0 {
		stdout, stderr = &cappedBuffer{limit: req.TailBytes, tail: true}, &cappedBuffer{limit: req.TailBytes, tail: true}
	}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	cmd.SysProcAttr = execAttr(s.cfg.ExecUID)
	cmd.Cancel = func() error { return killGroup(cmd) }
	cmd.WaitDelay = execWaitDelay
	err := cmd.Run()
	res := agentwire.ExecOutcome{Stdout: stdout.bytes(), Stderr: stderr.bytes()}
	var exitErr *exec.ExitError
	switch {
	case ctx.Err() != nil:
		WriteError(w, http.StatusGatewayTimeout, "timeout")
		return
	case errors.As(err, &exitErr):
		res.ExitCode = exitCode(exitErr)
	case err != nil && !errors.Is(err, exec.ErrWaitDelay):
		res.ExitCode = 127
		res.Stderr = append(res.Stderr, fmt.Sprintf("%s: %s\n", req.Cmd[0], errors.Unwrap(err))...)
	}
	WriteJSON(w, http.StatusOK, res)
}

func exitCode(exitErr *exec.ExitError) int {
	if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return 128 + int(ws.Signal())
	}
	return exitErr.ExitCode()
}

func execAttr(uid int) *syscall.SysProcAttr {
	attr := &syscall.SysProcAttr{Setpgid: true}
	if os.Getuid() == 0 {
		attr.Credential = &syscall.Credential{Uid: uint32(uid), Gid: uint32(uid)}
	}
	return attr
}

type cappedBuffer struct {
	buf       bytes.Buffer
	limit     int
	truncated bool
	tail      bool
}

func (b *cappedBuffer) bytes() []byte {
	data := b.buf.Bytes()
	if b.tail && len(data) > b.limit {
		return data[len(data)-b.limit:]
	}
	return data
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if b.tail {
		b.buf.Write(p)
		if b.buf.Len() > 2*b.limit {
			kept := bytes.Clone(b.bytes())
			b.buf.Reset()
			b.buf.Write(kept)
		}
		return n, nil
	}
	if b.truncated {
		return n, nil
	}
	if room := b.limit - b.buf.Len(); len(p) > room {
		b.buf.Write(p[:max(room, 0)])
		b.truncated = true
		fmt.Fprintf(&b.buf, "\n[output truncated at %d bytes]", b.limit)
		return n, nil
	}
	b.buf.Write(p)
	return n, nil
}
