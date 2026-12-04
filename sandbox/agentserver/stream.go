package agentserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os/exec"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/majorcontext/dungeon/sandbox/agentwire"
)

const (
	streamChunk = 32 << 10
	// streamWriteWait bounds every socket write, so a client that accepts no output for this long is dropped.
	streamWriteWait = 10 * time.Minute
	streamFrameWait = time.Second
)

type streamSession struct {
	conn       *websocket.Conn
	wmu        sync.Mutex
	cancel     context.CancelFunc
	once       sync.Once
	mu         sync.Mutex
	terminated bool
	closeInput func()
	kill       func()
	wg         sync.WaitGroup
}

// terminate is the only way a stream ends: a read or write error, the timeout, the request context and an
// agent stop all call it.
func (s *streamSession) terminate(timedOut bool) {
	s.once.Do(func() {
		if timedOut {
			s.timeoutClose()
		}
		s.cancel()
		_ = s.conn.Close()
		s.mu.Lock()
		s.terminated = true
		closeInput, kill := s.closeInput, s.kill
		s.mu.Unlock()
		if closeInput != nil {
			closeInput()
		}
		if kill != nil {
			kill()
		}
	})
}

func (s *streamSession) attach(closeInput, kill func()) {
	s.mu.Lock()
	s.closeInput, s.kill = closeInput, kill
	late := s.terminated
	s.mu.Unlock()
	if late {
		closeInput()
		kill()
	}
}

func (s *streamSession) message(mt int, data []byte) error {
	s.wmu.Lock()
	_ = s.conn.SetWriteDeadline(time.Now().Add(streamWriteWait))
	err := s.conn.WriteMessage(mt, data)
	s.wmu.Unlock()
	if err != nil {
		s.terminate(false)
	}
	return err
}

func (s *streamSession) frame(f agentwire.Frame) {
	b, _ := json.Marshal(f)
	_ = s.message(websocket.TextMessage, b)
}

func (s *streamSession) timeoutClose() {
	s.tryFrame(agentwire.Frame{Type: agentwire.FrameError, Message: agentwire.CloseReasonTimeout})
	msg := websocket.FormatCloseMessage(websocket.CloseGoingAway, agentwire.CloseReasonTimeout)
	_ = s.conn.WriteControl(websocket.CloseMessage, msg, time.Now().Add(streamFrameWait))
}

// tryFrame never waits for a write that is in flight.
func (s *streamSession) tryFrame(f agentwire.Frame) {
	if !s.wmu.TryLock() {
		return
	}
	defer s.wmu.Unlock()
	_ = s.conn.SetWriteDeadline(time.Now().Add(streamFrameWait))
	_ = s.conn.WriteJSON(f)
}

func (s *streamSession) watch(ctx context.Context, stop <-chan struct{}) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		select {
		case <-ctx.Done():
		case <-stop:
		}
		s.terminate(deadlineHit(ctx))
	}()
}

func (srv *Server) stream(w http.ResponseWriter, r *http.Request, _ Caller) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()
	conn.SetReadLimit(ptyReadLimit)
	_ = conn.SetReadDeadline(time.Now().Add(ptyStartWait))
	start, err := readStart(conn)
	if err != nil {
		sendFrame(conn, agentwire.Frame{Type: agentwire.FrameError, Message: "bad start frame"})
		return
	}
	_ = conn.SetReadDeadline(time.Time{})

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	if start.TimeoutMS > 0 {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(ctx, time.Duration(start.TimeoutMS)*time.Millisecond)
		defer stop()
	}
	s := &streamSession{conn: conn, cancel: cancel}
	s.watch(ctx, srv.closing)
	defer s.wg.Wait()
	defer func() { s.terminate(deadlineHit(ctx)) }()
	dir := start.Dir
	if dir == "" {
		dir = srv.cfg.Dir()
	}
	code, err := srv.streamPipes(ctx, s, dir, start)
	switch {
	case ctx.Err() != nil:
	case err != nil:
		s.frame(agentwire.Frame{Type: agentwire.FrameError, Message: "start failed"})
	default:
		s.frame(agentwire.Frame{Type: agentwire.FrameExit, ExitCode: code})
		_ = s.message(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	}
}

func (srv *Server) streamPipes(ctx context.Context, s *streamSession, dir string, start agentwire.Frame) (int, error) {
	cmd := exec.CommandContext(ctx, start.Cmd[0], start.Cmd[1:]...)
	cmd.Env = srv.cfg.Environ()
	cmd.Dir = dir
	for k, v := range start.Env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	resolveIn(cmd)
	cmd.Stdout = tagWriter{s: s, tag: agentwire.StreamStdout}
	cmd.Stderr = tagWriter{s: s, tag: agentwire.StreamStderr}
	cmd.SysProcAttr = execAttr(srv.cfg.ExecUID)
	cmd.Cancel = func() error { return killGroup(cmd) }
	cmd.WaitDelay = execWaitDelay
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return 0, err
	}
	if err := cmd.Start(); err != nil {
		_ = s.message(websocket.BinaryMessage, append([]byte{agentwire.StreamStderr}, fmt.Sprintf("%s: %s\n", start.Cmd[0], errors.Unwrap(err))...))
		return 127, nil
	}
	s.attach(func() { _ = stdin.Close() }, func() { _ = killGroup(cmd) })
	serveStdin(ctx, s,
		func(b []byte) error { _, err := stdin.Write(b); return err },
		func() { _ = stdin.Close() })
	return waitCode(cmd), nil
}

func waitCode(cmd *exec.Cmd) int {
	var exitErr *exec.ExitError
	if err := cmd.Wait(); errors.As(err, &exitErr) {
		return exitCode(exitErr)
	}
	return 0
}

type tagWriter struct {
	s   *streamSession
	tag byte
}

func (w tagWriter) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		c := min(len(p), streamChunk)
		msg := make([]byte, 0, c+1)
		msg = append(append(msg, w.tag), p[:c]...)
		if err := w.s.message(websocket.BinaryMessage, msg); err != nil {
			return n - len(p), err
		}
		p = p[c:]
	}
	return n, nil
}

func deadlineHit(ctx context.Context) bool {
	return errors.Is(ctx.Err(), context.DeadlineExceeded)
}
