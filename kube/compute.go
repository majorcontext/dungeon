package kube

import (
	"context"

	"github.com/majorcontext/dungeon/sandbox"
)

// Lifecycle adapts the Kubernetes client to lifecycle.Compute
// and lifecycle.Tasks for one region.
type Lifecycle struct {
	// The fields below seed the Driver that the caller builds for each region.
	// Zero values leave the matching sandbox setting off.
	GatekeeperEgressPort int
	DNSNameserver        string
	ControlPlanePodCIDRs []string
	PriorityClassName    string

	Site string

	// Driver creates, reads and deletes the sandbox of a box.
	Driver *Driver

	// WarmDiskEnabled gates the warm-disk methods.
	WarmDiskEnabled bool

	// ImageRegistryHost rewrites the registry host of the images of a spawn
	// to the pull-through cache of the region. Empty keeps the host.
	ImageRegistryHost string
}

func NewLifecycle() *Lifecycle { return &Lifecycle{} }

// DeleteSandboxIfOwned is the cleanup of a failed or superseded spawn attempt.
// It leaves the gatekeeper companion for the next attempt. A later or
// unprovable holder returns sandbox.ErrFenced.
func (a *Lifecycle) DeleteSandboxIfOwned(ctx context.Context, boxID string, fence sandbox.Fence) error {
	return a.Driver.Delete(ctx, sandbox.Key(boxID), fence)
}

// Inspect reads the sandbox of boxID from the Driver.
func (a *Lifecycle) Inspect(ctx context.Context, boxID string) (sandbox.Status, error) {
	return a.Driver.Inspect(ctx, sandbox.Key(boxID))
}

// Settle tells the driver that the sandbox of boxID was first seen running.
func (a *Lifecycle) Settle(ctx context.Context, boxID string) error {
	if settle := a.Driver.Caps().Settle; settle != nil {
		return settle.Settle(ctx, sandbox.Key(boxID))
	}
	return nil
}
