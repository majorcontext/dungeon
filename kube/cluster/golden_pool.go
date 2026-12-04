package cluster

import (
	"errors"
	"fmt"
)

// ErrGoldenPoolReentry fails a spawn whose golden claim may be bound; the cold path must not
// adopt it.
var ErrGoldenPoolReentry = errors.New("golden pool claim already bound or unverifiable")

var ErrGoldenPoolOwnReentry = fmt.Errorf("%w: the claim is held by this attempt", ErrGoldenPoolReentry)

// GoldenPoolError names the pool that a failed golden claim step used.
type GoldenPoolError struct {
	Pool string
	Err  error
}

func (e *GoldenPoolError) Error() string { return fmt.Sprintf("golden pool %s: %v", e.Pool, e.Err) }
func (e *GoldenPoolError) Unwrap() error { return e.Err }

// GoldenPoolOf returns the pool that err names, or "".
func GoldenPoolOf(err error) string {
	var pe *GoldenPoolError
	if errors.As(err, &pe) {
		return pe.Pool
	}
	return ""
}
