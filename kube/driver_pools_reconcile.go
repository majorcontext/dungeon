package kube

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.majorcontext.com/dungeon/kube/cluster"
	"go.majorcontext.com/dungeon/sandbox"
	"go.majorcontext.com/dungeon/sandbox/imageref"
	"go.majorcontext.com/dungeon/sandbox/vocab"
)

// poolRequeue is the next call that a pool in the middle of a ramp or a drain wants.
const poolRequeue = 30 * time.Second

// Reconcile takes one step for each pool of want. A failing pool does not stop the others.
func (p driverPools) Reconcile(ctx context.Context, want sandbox.PoolsDesired) (time.Duration, error) {
	var errs error
	var next time.Duration
	again := func(busy bool) {
		if busy {
			next = poolRequeue
		}
	}
	for _, t := range want.Nodes {
		if err := p.node(ctx, t); err != nil {
			errs = errors.Join(errs, fmt.Errorf("pool %s: %w", t.Name, err))
		}
	}
	for _, t := range want.Golden {
		busy, err := p.golden(ctx, t)
		again(busy)
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("pool %s: %w", t.Name, err))
		}
	}
	for _, name := range want.Remove {
		done, err := p.remove(ctx, name)
		again(!done)
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("remove pool %s: %w", name, err))
		}
	}
	return next, errs
}

func (p driverPools) node(ctx context.Context, t sandbox.NodeTarget) error {
	return p.runscNode(ctx, t)
}

func (p driverPools) nodeSpec(t sandbox.NodeTarget) cluster.WarmPoolSpec {
	shape := p.d.Client.ClassShape(t.Class)
	spec := cluster.WarmPoolSpec{
		Placement:            p.d.PoolPlacement,
		Name:                 t.Name,
		Class:                t.Class,
		Image:                t.Image,
		CPUMillis:            shape.CPUMillis,
		CPULimitMillis:       shape.CPULimitMillis,
		MemoryMiB:            shape.MemoryMiB,
		EphemeralStorageMiB:  shape.EphemeralStorageMiB,
		Replicas:             t.Replicas,
		GatekeeperEgressPort: p.d.GatekeeperEgressPort,
		DNSNameserver:        p.d.DNSNameserver,
		ControlPlanePodCIDRs: p.d.ControlPlanePodCIDRs,
		PriorityClassName:    p.d.WarmPoolPriorityClass,
		ZoneCount:            t.ZoneCount,
	}
	if t.DiskGiB > 0 {
		spec.PreAttachedDiskSizeGiB, spec.PreAttachedDiskStorageClass = t.DiskGiB, p.d.WarmDiskStorageClass
	}
	return spec
}

func (p driverPools) goldenSpec(t sandbox.GoldenTarget) cluster.GoldenPoolSpec {
	shape := p.d.Client.ClassShape(t.Class)
	return cluster.GoldenPoolSpec{
		Class:                t.Class,
		Name:                 t.Name,
		Image:                imageref.RewriteImageRegistryHost(t.Image, p.d.ImageRegistryHost),
		SnapshotName:         t.Snapshot.Ref(),
		DiskSizeGiB:          t.DiskGiB,
		DiskStorageClass:     p.d.GoldenDiskStorageClass,
		Replicas:             t.Replicas,
		CPUMillis:            shape.CPUMillis,
		CPULimitMillis:       shape.CPULimitMillis,
		MemoryMiB:            shape.MemoryMiB,
		EphemeralStorageMiB:  shape.EphemeralStorageMiB,
		GatekeeperEgressPort: p.d.GatekeeperEgressPort,
		DNSNameserver:        p.d.DNSNameserver,
		NoPublicEgress:       p.d.PoolNoPublicEgress,
		ControlPlanePodCIDRs: p.d.ControlPlanePodCIDRs,
		PriorityClassName:    p.d.GoldenPoolPriorityClass,
		Env:                  t.Env,
	}
}

// golden takes one step toward t and reports whether the pool wants another call.
func (p driverPools) golden(ctx context.Context, t sandbox.GoldenTarget) (busy bool, err error) {
	return p.runscGolden(ctx, t)
}

func (p driverPools) logSurplus(t sandbox.GoldenTarget, over []cluster.GoldenPoolReplica) {
	for _, v := range over {
		p.d.logger().Info("golden pool: retiring surplus replica", "pool", t.Name, "replica", v.SandboxName, "bound", v.Bound, "ready", v.Ready, "target", t.Replicas)
	}
}

// cheapest orders replicas cheapest to lose first: still restoring, not ready, another image, another snapshot, then by name.
func cheapest(replicas []cluster.GoldenPoolReplica, t sandbox.GoldenTarget, n int) []cluster.GoldenPoolReplica {
	rank := func(r cluster.GoldenPoolReplica) int {
		switch {
		case !r.Bound:
			return 0
		case !r.Ready:
			return 1
		case imageDigest(r.Image) != imageDigest(t.Image):
			return 2
		case t.JJ != nil && r.RestoredSnapshot != t.JJ.Commit, t.JJ == nil && r.RestoredSnapshot != t.Snapshot.Ref():
			return 3
		}
		return 4
	}
	sorted := slices.Clone(replicas)
	slices.SortStableFunc(sorted, func(a, b cluster.GoldenPoolReplica) int {
		if c := cmp.Compare(rank(a), rank(b)); c != 0 {
			return c
		}
		if c := a.Created.Compare(b.Created); c != 0 {
			return c
		}
		return strings.Compare(a.SandboxName, b.SandboxName)
	})
	return sorted[:max(0, min(n, len(sorted)))]
}

func imageDigest(ref string) string {
	if i := strings.LastIndexByte(ref, '@'); i >= 0 {
		return ref[i:]
	}
	return ref
}

func (p driverPools) remove(ctx context.Context, name string) (done bool, err error) {
	return p.runscRemove(ctx, name)
}

// RetireReplica deletes one replica that its pool still owns and no box adopted.
func (p driverPools) RetireReplica(ctx context.Context, pool, replica string) (bool, error) {
	return p.d.Client.RetireRunscGoldenReplica(ctx, pool, replica)
}

// FreePlaceholder deletes one placeholder of the named node pools that a replica of class could take the room of.
func (p driverPools) FreePlaceholder(ctx context.Context, pools []string, class vocab.SizeClass) (bool, error) {
	name, err := p.d.Client.FreeWarmPlaceholder(ctx, cluster.PlaceholderRequest{Pools: pools, Class: class})
	return name != "", err
}
