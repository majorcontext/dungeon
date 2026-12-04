package agentserver

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"

	"github.com/majorcontext/dungeon/sandbox/agentwire"
)

func TestTimeoutReachesClient(t *testing.T) {
	for _, writing := range []bool{true, false} {
		sessions := make(chan *streamSession, 1)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			s := &streamSession{conn: conn, cancel: func() {}}
			if writing {
				s.wmu.Lock()
			}
			s.timeoutClose()
			sessions <- s
		}))
		c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		var frames []string
		for err == nil {
			var data []byte
			_, data, err = c.ReadMessage()
			frames = append(frames, string(data))
		}
		var ce *websocket.CloseError
		if !errors.As(err, &ce) || ce.Text != agentwire.CloseReasonTimeout {
			t.Fatalf("writing=%v: read error = %v; want a close with reason %q", writing, err, agentwire.CloseReasonTimeout)
		}
		if got := len(frames) == 2; got == writing {
			t.Fatalf("writing=%v: frames before the close = %q; want an error frame only when no write is in flight", writing, frames)
		}
		if writing {
			(<-sessions).wmu.Unlock()
		}
		_ = c.Close()
		srv.Close()
	}
}
