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

const maxPTYFrame = 1 << 20

func (c *Client) PTY(ctx context.Context, box sandbox.Key, a sandbox.AgentAccess, opts sandbox.PTYOptions) (sandbox.PTYResult, error) {
	conn, err := c.dialSocket(ctx, box, a, "/pty")
	if err != nil {
		return sandbox.PTYResult{}, err
	}
	defer func() { _ = conn.Close() }()
	conn.SetReadLimit(maxPTYFrame)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		<-ctx.Done()
		_ = conn.Close()
	}()
	if err := conn.WriteJSON(agentwire.Frame{Type: agentwire.FrameStart, Cmd: opts.Cmd, Env: opts.Env}); err != nil {
		return sandbox.PTYResult{}, err
	}
	w := &syncConn{conn: conn}
	if opts.Stdin != nil {
		go w.pumpStdin(opts.Stdin)
	}
	if opts.Resize != nil {
		go w.pumpResize(opts.Resize)
	}
	return readPTY(ctx, conn, opts.Stdout)
}

func (c *Client) dialSocket(ctx context.Context, box sandbox.Key, a sandbox.AgentAccess, path string) (*websocket.Conn, error) {
	d := websocket.Dialer{NetDialTLSContext: c.tlsDial(box, a), HandshakeTimeout: 30 * time.Second}
	conn, resp, err := d.DialContext(ctx, "wss://"+c.host(box)+path, c.headers(box, a))
	if err != nil {
		if resp != nil {
			defer func() { _ = resp.Body.Close() }()
			return nil, ResponseError(resp)
		}
		return nil, unwrapPin(err)
	}
	return conn, nil
}

type syncConn struct {
	mu   sync.Mutex
	conn *websocket.Conn
}

func (w *syncConn) write(mt int, b []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.conn.WriteMessage(mt, b)
}

func (w *syncConn) pumpStdin(r io.Reader) {
	buf := make([]byte, 32<<10)
	for {
		n, err := r.Read(buf)
		if n > 0 && w.write(websocket.BinaryMessage, buf[:n]) != nil {
			return
		}
		if err != nil {
			return
		}
	}
}

func (w *syncConn) pumpResize(q sandbox.TerminalSizeQueue) {
	for {
		size, done := q.Next()
		if done {
			return
		}
		b, _ := json.Marshal(agentwire.Frame{Type: agentwire.FrameResize, Rows: size.Height, Cols: size.Width})
		if w.write(websocket.TextMessage, b) != nil {
			return
		}
	}
}

func readPTY(ctx context.Context, conn *websocket.Conn, out io.Writer) (sandbox.PTYResult, error) {
	for {
		mt, data, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return sandbox.PTYResult{}, ctx.Err()
			}
			return sandbox.PTYResult{}, errors.New("agent: pty closed without an exit frame")
		}
		switch mt {
		case websocket.BinaryMessage:
			if out != nil {
				if _, err := out.Write(data); err != nil {
					return sandbox.PTYResult{}, err
				}
			}
		case websocket.TextMessage:
			var f agentwire.Frame
			if json.Unmarshal(data, &f) != nil {
				continue
			}
			switch f.Type {
			case agentwire.FrameExit:
				return sandbox.PTYResult{ExitCode: f.ExitCode}, nil
			case agentwire.FrameError:
				return sandbox.PTYResult{}, fmt.Errorf("agent: pty: %s", f.Message)
			}
		}
	}
}
