package kube

import (
	"context"
	"errors"
	"log/slog"

	"github.com/majorcontext/dungeon/sandbox"
)

// Create starts the sandbox on the site driver.
func (a *Lifecycle) Create(ctx context.Context, spec sandbox.Spec) (sandbox.Created, error) {
	return a.Driver.Create(ctx, spec)
}

// Arch reports the architecture that placement p runs on the site.
func (a *Lifecycle) Arch(_ context.Context, _ string, p sandbox.Placement) (string, error) {
	return a.Driver.Caps().Placer.Arch(p), nil
}

// DeleteSandbox deletes the sandbox through the driver, then its companion;
// a failed companion delete is logged.
func (a *Lifecycle) DeleteSandbox(ctx context.Context, boxID string, fence sandbox.Fence) error {
	return a.Driver.DeleteSandbox(ctx, boxID, fence)
}

// DeleteSandbox deletes the sandbox, then its companion; a failed companion
// delete is logged.
func (d *Driver) DeleteSandbox(ctx context.Context, boxID string, fence sandbox.Fence) error {
	if err := d.Delete(ctx, sandbox.Key(boxID), fence); err != nil {
		return err
	}
	if err := d.DeleteEgress(ctx, sandbox.Key(boxID), fence); err != nil {
		slog.Default().WarnContext(ctx, "delete gatekeeper companion", "box_id", boxID, "error", err.Error())
	}
	return nil
}

// MemoryUsage reports the pod memory of boxID; ok is false without a sample.
func (d *Driver) MemoryUsage(ctx context.Context, boxID string) (int64, bool, error) {
	res, err := d.Caps().Usage.Usage(ctx, sandbox.Key(boxID))
	if errors.Is(err, errNoUsageSample) {
		return 0, false, nil
	}
	return res.MemoryBytes, err == nil, err
}

func (a *Lifecycle) RevokeSandboxFences(ctx context.Context, boxID string, fence sandbox.Fence) (bool, error) {
	return a.Driver.RaiseFence(ctx, sandbox.Key(boxID), fence)
}
