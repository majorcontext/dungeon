package agentclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/agentwire"
)

const (
	streamChunk = 32 << 10
	// StreamBufferBytes is the size of the Stdout buffer and of the Stderr buffer of a Process.
	StreamBufferBytes = 1 << 20
	// streamTimeoutGrace lets the agent report its own timeout before the client gives up on a stream it does not read.
	streamTimeoutGrace = 5 * time.Second
)

func (c *Client) Start(ctx context.Context, box sandbox.Key, a sandbox.AgentAccess, req sandbox.StreamRequest) (sandbox.Process, error) {
	conn, err := c.dialSocket(ctx, box, a, "/exec/stream")
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	if req.Timeout > 0 {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(ctx, req.Timeout+streamTimeoutGrace)
		inner := cancel
		cancel = func() { stop(); inner() }
	}
	start := agentwire.Frame{Type: agentwire.FrameStart, Cmd: req.Cmd, Env: req.Env, Dir: req.Dir,
		TimeoutMS: req.Timeout.Milliseconds()}
	if err := conn.WriteJSON(start); err != nil {
		cancel()
		_ = conn.Close()
		return nil, err
	}
	p := &process{conn: conn, cancel: cancel, stdout: newStreamBuf(), stderr: newStreamBuf(), stdin: newWindow(), done: make(chan struct{})}
	go func() {
		select {
		case <-ctx.Done():
		case <-p.done:
		}
		_ = conn.Close()
		select {
		case <-p.done:
			return
		default:
		}
		p.stdout.abort()
		p.stderr.abort()
		p.stdin.abort()
	}()
	go p.read(ctx)
	return p, nil
}

type process struct {
	wmu    sync.Mutex
	conn   *websocket.Conn
	cancel context.CancelFunc
	stdout *streamBuf
	stderr *streamBuf
	stdin  *window
	done   chan struct{}
	code   int
	err    error
}

func (p *process) Stdin() io.WriteCloser { return stdinWriter{p} }
func (p *process) Stdout() io.Reader     { return p.stdout }
func (p *process) Stderr() io.Reader     { return p.stderr }

func (p *process) Wait() (int, error) {
	<-p.done
	return p.code, p.err
}

func (p *process) Close() error {
	p.cancel()
	<-p.done
	return nil
}

func (p *process) write(mt int, b []byte) error {
	p.wmu.Lock()
	defer p.wmu.Unlock()
	return p.conn.WriteMessage(mt, b)
}

func (p *process) read(ctx context.Context) {
	defer func() {
		p.stdout.finish()
		p.stderr.finish()
		p.stdin.abort()
		close(p.done)
		p.cancel()
	}()
	p.conn.SetReadLimit(maxPTYFrame)
	for {
		mt, data, err := p.conn.ReadMessage()
		if err != nil {
			p.err = ctx.Err()
			if p.err == nil {
				p.err = readFailure(err)
			}
			return
		}
		switch mt {
		case websocket.BinaryMessage:
			if !p.route(data) {
				p.err = ctx.Err()
				return
			}
		case websocket.TextMessage:
			if p.control(data) {
				return
			}
		}
	}
}

func readFailure(err error) error {
	var ce *websocket.CloseError
	if errors.As(err, &ce) && ce.Text == agentwire.CloseReasonTimeout {
		return fmt.Errorf("agent: %w", context.DeadlineExceeded)
	}
	return errors.New("agent: stream closed without an exit frame")
}

func (p *process) route(data []byte) bool {
	if len(data) == 0 {
		return true
	}
	switch data[0] {
	case agentwire.StreamStdout:
		return p.stdout.put(data[1:])
	case agentwire.StreamStderr:
		return p.stderr.put(data[1:])
	}
	return true
}

func (p *process) control(data []byte) (ended bool) {
	var f agentwire.Frame
	if json.Unmarshal(data, &f) != nil {
		return false
	}
	switch f.Type {
	case agentwire.FrameExit:
		p.code = f.ExitCode
		return true
	case agentwire.FrameStdinAck:
		p.stdin.release(f.Acked)
	case agentwire.FrameError:
		p.err = fmt.Errorf("agent: stream: %s", f.Message)
		if f.Message == "timeout" {
			p.err = fmt.Errorf("agent: %w", context.DeadlineExceeded)
		}
		return true
	}
	return false
}

type stdinWriter struct{ p *process }

func (w stdinWriter) Write(b []byte) (int, error) {
	n := len(b)
	for len(b) > 0 {
		c := min(len(b), streamChunk)
		if err := w.p.stdin.acquire(c); err != nil {
			return n - len(b), err
		}
		msg := append([]byte{agentwire.StreamStdin}, b[:c]...)
		if err := w.p.write(websocket.BinaryMessage, msg); err != nil {
			return n - len(b), err
		}
		b = b[c:]
	}
	return n, nil
}

func (w stdinWriter) Close() error {
	b, _ := json.Marshal(agentwire.Frame{Type: agentwire.FrameStdinClose})
	return w.p.write(websocket.TextMessage, b)
}

type streamBuf struct {
	mu      sync.Mutex
	cond    *sync.Cond
	buf     []byte
	done    bool
	aborted bool
}

func newStreamBuf() *streamBuf {
	b := &streamBuf{}
	b.cond = sync.NewCond(&b.mu)
	return b
}

// put blocks while the buffer is full, so the socket reader stops and TCP backpressure reaches the agent.
func (b *streamBuf) put(p []byte) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for len(p) > 0 {
		for len(b.buf) >= StreamBufferBytes && !b.aborted {
			b.cond.Wait()
		}
		if b.aborted {
			return false
		}
		n := min(len(p), StreamBufferBytes-len(b.buf))
		b.buf = append(b.buf, p[:n]...)
		p = p[n:]
		b.cond.Broadcast()
	}
	return true
}

func (b *streamBuf) finish() {
	b.mu.Lock()
	b.done = true
	b.mu.Unlock()
	b.cond.Broadcast()
}

func (b *streamBuf) abort() {
	b.mu.Lock()
	b.aborted, b.done, b.buf = true, true, nil
	b.mu.Unlock()
	b.cond.Broadcast()
}

func (b *streamBuf) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for len(b.buf) == 0 && !b.done {
		b.cond.Wait()
	}
	if len(b.buf) == 0 {
		return 0, io.EOF
	}
	n := copy(p, b.buf)
	b.buf = b.buf[n:]
	b.cond.Broadcast()
	return n, nil
}

type window struct {
	mu      sync.Mutex
	cond    *sync.Cond
	used    int
	aborted bool
}

func newWindow() *window {
	w := &window{}
	w.cond = sync.NewCond(&w.mu)
	return w
}

func (w *window) acquire(n int) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for w.used+n > agentwire.StdinWindow && !w.aborted {
		w.cond.Wait()
	}
	if w.aborted {
		return io.ErrClosedPipe
	}
	w.used += n
	return nil
}

func (w *window) release(n int) {
	w.mu.Lock()
	w.used = max(w.used-n, 0)
	w.mu.Unlock()
	w.cond.Broadcast()
}

func (w *window) abort() {
	w.mu.Lock()
	w.aborted = true
	w.mu.Unlock()
	w.cond.Broadcast()
}
