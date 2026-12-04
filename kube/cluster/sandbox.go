package cluster

import (
	"context"
	"fmt"
	"strconv"

	"go.opentelemetry.io/otel"

	"github.com/majorcontext/dungeon/sandbox"
)

var tracer = otel.Tracer("github.com/majorcontext/dungeon/kube/cluster")

// ClaimInfo is a box pod's name and its labels.
type ClaimInfo struct {
	Name   string
	Labels map[string]string
}

// ListClaims lists every box pod.
func (c *Client) ListClaims(ctx context.Context) ([]ClaimInfo, error) {
	return c.listPlain(ctx)
}

// CreateSandbox is idempotent only for the attempt that owns the box; AlreadyExists alone
// proves nothing, so the spawn-token label compared by classifyOwner decides.
func (c *Client) CreateSandbox(ctx context.Context, spec BoxSpec) (SandboxRef, error) {
	spec.Placement = resolvePlacement(spec.Placement, c.Placement)

	if spec.Name == "" {
		return SandboxRef{}, fmt.Errorf("sandbox: name is required")
	}
	return c.createPlain(ctx, spec)
}

func classifyOwner(obj, mine claimIdentity, mode sandbox.Mode) sandbox.Ownership {
	return sandbox.Classify(obj.fence(), mine.fence(), mode)
}

const nanosEpochFloor = 1_000_000_000_000_000

type claimIdentity struct {
	token string
	epoch int64
}

func (i claimIdentity) fence() sandbox.Fence {
	return sandbox.Fence{Epoch: uint64(i.epoch), Token: i.token}
}

func parseClaimEpoch(value string) int64 {
	epoch, err := strconv.ParseInt(value, 10, 64)
	if err != nil || epoch < 0 || epoch >= nanosEpochFloor {
		return 0
	}
	return epoch
}

func (k LabelKeys) specIdentity(spec BoxSpec) claimIdentity {
	return claimIdentity{token: spec.Labels[k.SpawnTokenLabel], epoch: parseClaimEpoch(spec.Labels[k.ClaimEpochLabel])}
}
