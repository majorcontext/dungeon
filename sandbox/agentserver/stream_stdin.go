package agentserver

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/gorilla/websocket"

	"github.com/majorcontext/dungeon/sandbox/agentwire"
)

// stdinQueue counts queued bytes and the write in flight against agentwire.StdinWindow, so the client has at
// most one window unacknowledged and the socket read loop never waits on the command.
type stdinQueue struct {
	mu       sync.Mutex
	buf      []byte
	inflight int
	closed   bool
	wake     chan struct{}
}

func (q *stdinQueue) push(b []byte) bool {
	q.mu.Lock()
	ok := len(q.buf)+q.inflight+len(b) <= agentwire.StdinWindow
	if ok {
		q.buf = append(q.buf, b...)
	}
	q.mu.Unlock()
	q.signal()
	return ok
}

func (q *stdinQueue) end() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	q.signal()
}

func (q *stdinQueue) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (q *stdinQueue) drain(ctx context.Context, write func([]byte) error, finish func(), ack func(n int)) {
	for {
		select {
		case <-q.wake:
		case <-ctx.Done():
			return
		}
		q.mu.Lock()
		b, closed := q.buf, q.closed
		q.buf, q.inflight = nil, len(b)
		q.mu.Unlock()
		if len(b) > 0 {
			if write(b) != nil {
				return
			}
			q.mu.Lock()
			q.inflight = 0
			q.mu.Unlock()
			ack(len(b))
		}
		if closed {
			finish()
			return
		}
	}
}

func serveStdin(ctx context.Context, s *streamSession, write func([]byte) error, finish func()) {
	q := &stdinQueue{wake: make(chan struct{}, 1)}
	s.wg.Add(2)
	go func() {
		defer s.wg.Done()
		defer func() { s.terminate(deadlineHit(ctx)) }()
		readClient(s.conn, q)
	}()
	go func() {
		defer s.wg.Done()
		q.drain(ctx, write, finish, func(n int) { s.frame(agentwire.Frame{Type: agentwire.FrameStdinAck, Acked: n}) })
	}()
}

func readClient(conn *websocket.Conn, q *stdinQueue) {
	for {
		mt, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		switch mt {
		case websocket.BinaryMessage:
			if len(data) > 0 && data[0] == agentwire.StreamStdin && !q.push(data[1:]) {
				return
			}
		case websocket.TextMessage:
			var f agentwire.Frame
			if json.Unmarshal(data, &f) != nil {
				continue
			}
			if f.Type == agentwire.FrameStdinClose {
				q.end()
			}
		}
	}
}
