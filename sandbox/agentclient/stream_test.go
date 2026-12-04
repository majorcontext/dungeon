package agentclient

import (
	"context"
	"errors"
	"testing"

	"github.com/gorilla/websocket"

	"github.com/majorcontext/dungeon/sandbox/agentwire"
)

func TestReadFailureMapsTimeoutCloseToDeadline(t *testing.T) {
	timeout := &websocket.CloseError{Code: websocket.CloseGoingAway, Text: agentwire.CloseReasonTimeout}
	if err := readFailure(timeout); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("readFailure(timeout close) = %v; want context deadline exceeded", err)
	}
	other := &websocket.CloseError{Code: websocket.CloseGoingAway}
	if err := readFailure(other); errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("readFailure(close without reason) = %v; want a stream-closed error", err)
	}
}
