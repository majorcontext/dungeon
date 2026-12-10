package kube

import (
	"errors"
	"fmt"

	"go.majorcontext.com/motte/volume"

	"go.majorcontext.com/dungeon/kube/cluster"
	"go.majorcontext.com/dungeon/sandbox"
)

const jjPoolEpoch = 1

func (p driverPools) goldenSpecOf(t sandbox.GoldenTarget) (cluster.GoldenPoolSpec, error) {
	spec := p.goldenSpec(t)
	if t.JJ == nil || t.Replicas <= 0 {
		return spec, nil
	}
	if p.d.PoolWorkspaces == nil {
		return spec, fmt.Errorf("pool %s: %w: the driver has no pool workspaces", t.Name, errors.ErrUnsupported)
	}
	mode, err := p.d.workspaceMode()
	if err != nil || mode != sandbox.WorkspaceMount {
		return spec, fmt.Errorf("pool %s: %w: jj pools need the node plugin", t.Name, errors.ErrUnsupported)
	}
	if err := (sandbox.WorkspaceSpec{Kind: sandbox.WorkspaceVirtual, ID: "pool", Repo: t.JJ.Repo, Commit: t.JJ.Commit}).Validate(); err != nil {
		return spec, err
	}
	cfg := p.d.Workspace
	pub := volume.Publication{Workspace: "pool", Epoch: jjPoolEpoch, Repo: t.JJ.Repo, Commit: t.JJ.Commit, Runtime: cfg.Runtime}
	spec.Workspace = &cluster.WorkspaceMount{Mode: mode, CSIDriver: cfg.CSIDriver, Attributes: withLayers(pub.Attributes(), t.JJ.Layers), Preferred: cfg.PreferredNodeTerms}
	spec.DataSizeLimitMiB, spec.DataCSIDriver = DisklessDataLimitMiB, p.d.DisklessDataCSIDriver
	return spec, nil
}
