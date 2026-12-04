package kube

import (
	"context"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/sandbox"
)

type runscParity struct{ d *Driver }

// Check verifies the site against its own profile: a
// missing runsc RuntimeClass, fleet or golden disk storage class, or golden snapshot class is a mismatch, and a node that
// reports another runsc release is only logged, because a node upgrade rolls.
func (p runscParity) Check(ctx context.Context) (sandbox.Verdict, error) {
	log, site := p.d.logger(), p.d.Site
	f, err := p.d.Client.RunscParity(ctx, p.d.GoldenSnapshotClass, p.d.GoldenDiskStorageClass)
	if err != nil {
		if ctx.Err() == nil {
			log.Error("sandbox: runsc parity check failed", "region", site, "error", err.Error())
		}
		return sandbox.Verdict{Incomplete: true}, nil
	}
	if !f.RuntimeClass || !f.StorageClass || !f.SnapshotClass {
		log.Error("sandbox: runsc site lacks its RuntimeClass, storage class or golden snapshot class; region excluded from placement and golden pools", "region", site, "runtime_class", f.RuntimeClass, "storage_class", f.StorageClass, "snapshot_class", f.SnapshotClass)
		return sandbox.Verdict{Mismatch: true}, nil
	}
	for v, n := range f.Versions {
		if v != cluster.RunscVersion {
			log.Info("sandbox: runsc nodes report another release than the pin; upgrade in progress", "region", site, "version", v, "nodes", n, "pin", cluster.RunscVersion)
		}
	}
	return sandbox.Verdict{}, nil
}
