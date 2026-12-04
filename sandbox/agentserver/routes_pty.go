package agentserver

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"time"

	"github.com/gorilla/websocket"

	"github.com/majorcontext/dungeon/sandbox/agentwire"
)

const (
	ptyStartWait = 10 * time.Second
	ptyReadLimit = 1 << 20
	ptyWriteWait = 30 * time.Second
)

var upgrader = websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

func (s *Server) pty(w http.ResponseWriter, r *http.Request, _ Caller) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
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
	go func() {
		select {
		case <-s.closing:
			cancel()
			_ = conn.Close()
		case <-ctx.Done():
		}
	}()
	master, cmd, err := startPTY(ctx, s.cfg.Environ(), start, s.cfg.ExecUID)
	if err != nil {
		sendFrame(conn, agentwire.Frame{Type: agentwire.FrameError, Message: "start failed"})
		return
	}
	defer master.Close()
	go func() {
		<-ctx.Done()
		_ = master.Close()
	}()

	go func() {
		defer cancel()
		pumpClient(conn, master)
	}()

	buf := make([]byte, 32<<10)
	for {
		n, err := master.Read(buf)
		if n > 0 {
			_ = conn.SetWriteDeadline(time.Now().Add(ptyWriteWait))
			if conn.WriteMessage(websocket.BinaryMessage, buf[:n]) != nil {
				cancel()
				break
			}
		}
		if err != nil {
			break
		}
	}
	exit := 0
	var exitErr *exec.ExitError
	if err := cmd.Wait(); errors.As(err, &exitErr) {
		exit = exitErr.ExitCode()
	}
	sendFrame(conn, agentwire.Frame{Type: agentwire.FrameExit, ExitCode: exit})
	_ = conn.SetWriteDeadline(time.Now().Add(ptyWriteWait))
	_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
}

func readStart(conn *websocket.Conn) (agentwire.Frame, error) {
	mt, data, err := conn.ReadMessage()
	if err != nil {
		return agentwire.Frame{}, err
	}
	var f agentwire.Frame
	if mt != websocket.TextMessage || json.Unmarshal(data, &f) != nil || f.Type != agentwire.FrameStart || len(f.Cmd) == 0 {
		return agentwire.Frame{}, errors.New("agentserver: bad start frame")
	}
	return f, nil
}

func pumpClient(conn *websocket.Conn, master *os.File) {
	for {
		mt, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		switch mt {
		case websocket.BinaryMessage:
			if _, err := master.Write(data); err != nil {
				return
			}
		case websocket.TextMessage:
			var f agentwire.Frame
			if json.Unmarshal(data, &f) == nil && f.Type == agentwire.FrameResize && f.Rows > 0 && f.Cols > 0 {
				_ = setPTYSize(master, f.Rows, f.Cols)
			}
		}
	}
}

func sendFrame(conn *websocket.Conn, f agentwire.Frame) {
	_ = conn.SetWriteDeadline(time.Now().Add(ptyWriteWait))
	_ = conn.WriteJSON(f)
}
