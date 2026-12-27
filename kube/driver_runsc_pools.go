package kube

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"go.majorcontext.com/dungeon/kube/cluster"
	"go.majorcontext.com/dungeon/sandbox"
	"go.majorcontext.com/dungeon/sandbox/clock"
)

// runscClient is what Driver uses of the runsc profile of the Kubernetes client.
type runscClient interface {
	RunscProfile() bool
	EnsureRunscGoldenPool(ctx context.Context, spec cluster.GoldenPoolSpec) (cluster.GoldenPoolSpec, error)
	CreateRunscGoldenReplica(ctx context.Context, spec cluster.GoldenPoolSpec, name string) error
	DeleteReplicaEnvSecret(ctx context.Context, replica string) error
	ReplicaEnvSecrets(ctx context.Context, pool string) ([]string, error)
	PutReplicaEnvSecret(ctx context.Context, pool, replica string, env map[string]string) error
	RunscGoldenReplicas(ctx context.Context, pool string) ([]cluster.RunscReplica, error)
	RetireRunscGoldenReplica(ctx context.Context, pool, name string) (bool, error)
	SweepRunscGoldenPVCs(ctx context.Context, pool string, drained bool) (int, error)
	CollectRunscPoolAgentSecrets(ctx context.Context, pool, keep string) error
	RunscGoldenPools(ctx context.Context) ([]string, error)
	DeleteRunscGoldenPool(ctx context.Context, pool string) error
	ClaimRunscGoldenReplica(ctx context.Context, pool string, spec cluster.BoxSpec) (cluster.GoldenPoolReplica, bool, error)
	EnsurePlaceholders(ctx context.Context, spec cluster.WarmPoolSpec) error
	DeletePlaceholders(ctx context.Context, name string) error
	PlaceholderStatus(ctx context.Context, name string) (cluster.WarmPoolStatus, error)
	Placeholders(ctx context.Context) ([]string, error)
	RunscParity(ctx context.Context, snapshotClass string, storageClasses ...string) (cluster.RunscFacts, error)
}

func (p driverPools) runscNode(ctx context.Context, t sandbox.NodeTarget) error {
	if t.Replicas <= 0 {
		return p.d.Client.DeletePlaceholders(ctx, t.Name)
	}
	spec := p.nodeSpec(t)
	spec.PreAttachedDiskSizeGiB, spec.PreAttachedDiskStorageClass = 0, ""
	return p.d.Client.EnsurePlaceholders(ctx, spec)
}

// runscGolden takes one level-triggered step toward t from the live replicas. It
// retires at once a replica that serves nothing (not ready for too long, or
// ready on a PVC that a box holds or that is terminating) and refills missing
// replicas, one at a time and never while a replica is pending or a delete has
// not finished. It never replaces a replica for an older snapshot, image or
// replica spec on its own: capacity owns the roll and asks for one replica above
// the target while it runs, so the surplus goes cheapest first (replicas of an
// older image or snapshot after the ones that are still restoring).
func (p driverPools) runscGolden(ctx context.Context, t sandbox.GoldenTarget) (busy bool, err error) {
	c := p.d.Client
	if t.Replicas > 0 && t.JJ == nil && t.Snapshot.Site() != p.d.Site {
		return false, fmt.Errorf("golden snapshot %s belongs to site %q, not %q", t.Snapshot.Ref(), t.Snapshot.Site(), p.d.Site)
	}
	spec, err := p.goldenSpecOf(t)
	if err != nil {
		return false, err
	}
	if t.Replicas > 0 {
		if spec, err = c.EnsureRunscGoldenPool(ctx, spec); err != nil {
			return false, err
		}
	}
	live, err := c.RunscGoldenReplicas(ctx, t.Name)
	if err != nil {
		return false, err
	}
	now := clock.Or(p.d.Clock).Now()
	var members, victims []cluster.GoldenPoolReplica
	terminating := 0
	for _, r := range live {
		switch {
		case r.Terminating:
			terminating++
		case !r.Ready && (r.Crashed || now.Sub(r.Created) > cluster.RunscReplicaStaleAfter), r.Ready && !r.Bound:
			victims = append(victims, r.GoldenPoolReplica)
		default:
			members = append(members, r.GoldenPoolReplica)
		}
	}
	pending := slices.ContainsFunc(members, func(r cluster.GoldenPoolReplica) bool { return !r.Bound || !r.Ready })
	missing := len(members)+len(victims)+terminating < t.Replicas
	grow := missing && !pending
	surplus := len(members) - t.Replicas
	over := cheapest(members, t, surplus)
	p.logSurplus(t, over)
	victims = append(victims, over...)
	for _, v := range victims {
		if _, err := c.RetireRunscGoldenReplica(ctx, t.Name, v.SandboxName); err != nil {
			return true, err
		}
	}
	if err := p.sweepEgress(ctx, t.Name, members); err != nil {
		return true, err
	}
	if grow {
		err = p.growReplica(ctx, t, spec)
	}
	if _, serr := c.SweepRunscGoldenPVCs(ctx, t.Name, false); serr != nil {
		err = errors.Join(err, serr)
	}
	if t.Replicas > 0 {
		err = errors.Join(err, c.CollectRunscPoolAgentSecrets(ctx, t.Name, spec.AgentSecret()))
	}
	return grow || len(victims) > 0 || missing || pending, err
}

func (p driverPools) growReplica(ctx context.Context, t sandbox.GoldenTarget, spec cluster.GoldenPoolSpec) error {
	name := cluster.RunscReplicaName(t.Name)
	if t.JJ != nil {
		if err := p.d.PoolWorkspaces.Open(ctx, cluster.PoolWorkspaceID(name), t.JJ.Owner, t.JJ.Repo, jjPoolEpoch); err != nil {
			return fmt.Errorf("open the workspace of replica %s: %w", name, err)
		}
	}
	if t.JJ != nil && p.d.PoolEgress != nil {
		if err := p.d.Client.PutReplicaEnvSecret(ctx, t.Name, name, nil); err != nil {
			return err
		}
		spec.EgressClient = cluster.NewEgressClient()
		jj := *t.JJ
		jj.EgressClient = spec.EgressClient
		env, err := p.d.PoolEgress.Open(ctx, name, jj)
		if err != nil {
			return fmt.Errorf("open the egress of replica %s: %w", name, err)
		}
		if err := p.d.Client.PutReplicaEnvSecret(ctx, t.Name, name, env); err != nil {
			return err
		}
		spec.EnvSecret = true
	}
	return p.d.Client.CreateRunscGoldenReplica(ctx, spec, name)
}

func (p driverPools) sweepEgress(ctx context.Context, pool string, members []cluster.GoldenPoolReplica) error {
	replicas, err := p.d.Client.ReplicaEnvSecrets(ctx, pool)
	if err != nil {
		return err
	}
	for _, replica := range replicas {
		if !slices.ContainsFunc(members, func(m cluster.GoldenPoolReplica) bool { return m.SandboxName == replica && !m.Ready }) {
			if err := p.releaseEgress(ctx, replica); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p driverPools) releaseEgress(ctx context.Context, replica string) error {
	if p.d.PoolEgress == nil {
		return nil
	}
	if err := p.d.PoolEgress.Release(ctx, replica); err != nil {
		return fmt.Errorf("release the egress of replica %s: %w", replica, err)
	}
	return p.d.Client.DeleteReplicaEnvSecret(ctx, replica)
}

// runscRemove retires every unadopted replica of a pool that no target names,
// and deletes the pool once none is left.
func (p driverPools) runscRemove(ctx context.Context, name string) (bool, error) {
	c := p.d.Client
	live, err := c.RunscGoldenReplicas(ctx, name)
	if err != nil {
		return false, err
	}
	for _, r := range live {
		if _, err := c.RetireRunscGoldenReplica(ctx, name, r.SandboxName); err != nil {
			return false, err
		}
	}
	if err := p.sweepEgress(ctx, name, nil); err != nil {
		return false, err
	}
	if len(live) > 0 {
		return false, nil
	}
	if left, err := c.SweepRunscGoldenPVCs(ctx, name, true); err != nil || left > 0 {
		return false, err
	}
	return true, c.DeleteRunscGoldenPool(ctx, name)
}

func (p driverPools) runscStatus(ctx context.Context, refs []sandbox.PoolRef) (sandbox.PoolStatus, error) {
	c := p.d.Client
	if len(refs) == 0 {
		nodes, err := c.Placeholders(ctx)
		if err != nil {
			return nil, err
		}
		golden, err := c.RunscGoldenPools(ctx)
		if err != nil {
			return nil, err
		}
		for _, n := range nodes {
			refs = append(refs, sandbox.PoolRef{Name: n})
		}
		for _, g := range golden {
			refs = append(refs, sandbox.PoolRef{Name: g, Golden: true})
		}
	}
	out := make(sandbox.PoolStatus, len(refs))
	for _, ref := range refs {
		if !ref.Golden {
			st, err := c.PlaceholderStatus(ctx, ref.Name)
			if err == nil || !isNotFound(err) {
				out[ref.Name] = nodeHealth(st, err)
			}
			continue
		}
		live, err := c.RunscGoldenReplicas(ctx, ref.Name)
		live = slices.DeleteFunc(live, func(r cluster.RunscReplica) bool { return r.Terminating })
		h := sandbox.PoolHealth{Target: len(live), Err: err}
		for _, r := range live {
			if r.Bound && r.Ready {
				h.Ready++
			}
			h.Replicas = append(h.Replicas, sandbox.PoolReplica{Name: r.SandboxName, Image: r.Image, Restored: r.RestoredSnapshot, Bound: r.Bound, Running: r.Ready, Unschedulable: r.Unschedulable, ShapeDrift: r.ShapeDrift, Created: r.Created})
		}
		out[ref.Name] = h
	}
	return out, nil
}

// runscAdopt claims a replica of the pool of spec. It writes the box policy with
// the egress settings of the driver, as a cold Create does.
func (d *Driver) runscAdopt(ctx context.Context, spec sandbox.Spec, poolTemplateName string) (sandbox.Created, error) {
	name, err := d.name(spec.Box)
	if err != nil {
		return sandbox.Created{}, err
	}
	pool := cluster.GoldenPoolOfTemplate(poolTemplateName)
	bs := cluster.BoxSpec{Name: name, Labels: d.fenceLabels(spec.Fence), PodLabels: map[string]string{d.Client.Labels().BoxIDLabel: string(spec.Box)}, GatekeeperEgressPort: d.GatekeeperEgressPort, ControlPlanePodCIDRs: d.ControlPlanePodCIDRs, NoPublicEgress: spec.NoPublicEgress}
	result, adopted, err := d.Client.ClaimRunscGoldenReplica(ctx, pool, bs)
	return d.claimed(ctx, spec, pool, result, adopted, err)
}
