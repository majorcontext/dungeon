package sandbox

import (
	"context"
	"log/slog"
)

// GoldenFallback is one spawn that was eligible for golden adoption and went cold.
type GoldenFallback struct {
	BoxID  string
	Repo   string
	Pool   string
	Reason string
	Err    error
}

// GoldenFallbackRecorder logs and traces a GoldenFallback. A driver with none records nothing.
type GoldenFallbackRecorder func(ctx context.Context, logger *slog.Logger, f GoldenFallback)
