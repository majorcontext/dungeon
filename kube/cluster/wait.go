package cluster

import (
	"context"
	"time"
)

// backoffSleep waits attempt*250ms, at most 2s, or until ctx ends.
func backoffSleep(ctx context.Context, attempt int) error {
	delay := min(time.Duration(attempt)*250*time.Millisecond, 2*time.Second)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
