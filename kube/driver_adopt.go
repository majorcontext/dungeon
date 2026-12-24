package kube

import (
	"context"
	"errors"
	"strconv"

	"go.majorcontext.com/dungeon/kube/cluster"
	"go.majorcontext.com/dungeon/sandbox"
)

const (
	goldenMissNoResolver    = "no_pool_resolver"
	goldenMissNoGeneration  = "no_golden_generation"
	goldenMissNoPools       = "no_pools"
	goldenMissCompanionOnly = "companion_only"
)

// adopt claims a parked golden replica of spec.Source for the box. A missing resolver,
// generation or claim is an ordinary miss: nothing is created and Adopted is false.
func (d *Driver) adopt(ctx context.Context, spec sandbox.Spec) (sandbox.Created, error) {
	if spec.CompanionOnly != "" {
		return d.goldenMiss(ctx, spec, goldenMissCompanionOnly)
	}
	if !d.Client.RunscProfile() {
		return d.goldenMiss(ctx, spec, goldenMissNoPools)
	}
	resolve := d.GoldenPoolTemplateFor
	if spec.Diskless {
		resolve = d.JJPoolFor
	}
	if resolve == nil {
		return d.goldenMiss(ctx, spec, goldenMissNoResolver)
	}
	poolTemplateName, ok, err := resolve(ctx, spec.Source, spec.Size)
	if err != nil {
		return sandbox.Created{}, err
	}
	if !ok {
		return d.goldenMiss(ctx, spec, goldenMissNoGeneration)
	}
	return d.runscAdopt(ctx, spec, poolTemplateName)
}

func (d *Driver) fenceLabels(f sandbox.Fence) map[string]string {
	labels := map[string]string{d.Client.Labels().SpawnTokenLabel: f.Token}
	if f.Epoch != 0 {
		labels[d.Client.Labels().ClaimEpochLabel] = strconv.FormatUint(f.Epoch, 10)
	}
	return labels
}

func (d *Driver) claimed(ctx context.Context, spec sandbox.Spec, poolTemplateName string, result cluster.GoldenPoolReplica, adopted bool, err error) (sandbox.Created, error) {
	if err != nil {
		if errors.Is(err, cluster.ErrGoldenPoolReentry) {
			held := sandbox.Created{Sandbox: result.SandboxName, Image: result.Image, EgressClient: result.EgressClient}
			if result.PVCName != "" {
				held.Volume = sandbox.NewVolume(d.Site, result.PVCName)
			}
			return held, goldenClaimError{err}
		}
		return sandbox.Created{}, goldenClaimError{err}
	}
	d.logger().InfoContext(ctx, "golden_warmpool: claim", "box_id", string(spec.Box), "repo", spec.Source, "pool", poolTemplateName, "adopted", adopted)
	if !adopted {
		return sandbox.Created{}, nil
	}
	created := sandbox.Created{Adopted: true, Sandbox: result.SandboxName, Pool: result.PoolName, Image: result.Image, Workspace: result.Workspace, EgressClient: result.EgressClient}
	if result.PVCName != "" {
		created.Volume = sandbox.NewVolume(d.Site, result.PVCName)
	}
	if a := result.Agent; a != nil {
		created.Agent = *a
	}
	return created, nil
}

func (d *Driver) goldenMiss(ctx context.Context, spec sandbox.Spec, reason string) (sandbox.Created, error) {
	if d.GoldenFallback != nil {
		d.GoldenFallback(ctx, d.logger(), sandbox.GoldenFallback{BoxID: string(spec.Box), Repo: spec.Source, Reason: reason})
	}
	return sandbox.Created{}, nil
}

// goldenClaimError keeps the message of a sandbox claim error. It matches each
// adoption sentinel when the claim error matches the cluster one, and names
// the pool for lifecycle's fallback log.
type goldenClaimError struct{ error }

func (e goldenClaimError) Unwrap() error { return e.error }

func (e goldenClaimError) Is(target error) bool {
	switch target {
	case sandbox.ErrAdoptionBound:
		return errors.Is(e.error, cluster.ErrGoldenPoolReentry)
	case sandbox.ErrAdoptionOwn:
		return errors.Is(e.error, cluster.ErrGoldenPoolOwnReentry)
	}
	return false
}

func (e goldenClaimError) GoldenPool() string { return cluster.GoldenPoolOf(e.error) }
