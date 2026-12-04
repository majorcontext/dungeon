package cluster

import (
	"context"
	"log/slog"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	goldenMissNoBoundReplica = "no_bound_replica"
	goldenMissClaimConflict  = "claim_conflict"
)

func (k LabelKeys) goldenClaimMiss(ctx context.Context, podLabels map[string]string, pool, reason string) (GoldenPoolReplica, bool, error) {
	attrs := []attribute.KeyValue{attribute.String("golden.fallback_reason", reason)}
	if pool != "" {
		attrs = append(attrs, attribute.String("golden.pool", pool))
	}
	trace.SpanFromContext(ctx).SetAttributes(attrs...)
	slog.WarnContext(ctx, "native golden pool: falling back to a cold spawn",
		"box_id", podLabels[k.BoxIDLabel], "pool", pool, "reason", reason)
	return GoldenPoolReplica{}, false, nil
}

func goldenInPool(poolName string, err error) error {
	return &GoldenPoolError{Pool: poolName, Err: err}
}
