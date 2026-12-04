package kube

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/sandbox"
)

type driverPrepull struct{ d *Driver }

func (p driverPrepull) MaxImages() int { return cluster.MaxPrepullTargets }

// Prepull keeps one DaemonSet per image on the nodes of the pre-pull placement, at the priority class of the warm pool.
func (p driverPrepull) Prepull(ctx context.Context, want sandbox.PrepullDesired) (sandbox.PrepullResult, error) {
	targets := make([]cluster.PrepullTarget, 0, len(want.Images))
	for _, img := range want.Images {
		targets = append(targets, cluster.PrepullTarget{Repo: img.Label, Digest: img.Ref})
	}
	res, err := p.d.Client.EnsurePrepull(ctx, cluster.PrepullSpec{Targets: targets, Placement: p.d.PrepullPlacement, PriorityClassName: p.d.WarmPoolPriorityClass})
	return sandbox.PrepullResult{Ensured: res.Ensured, Pruned: res.Pruned, Errors: res.Errors, Forbidden: res.Forbidden}, err
}

// Joins watches the pre-pull placement for joining nodes. A permission denial ends the watch and is logged apart from
// other failures, because only a grant fixes it.
func (p driverPrepull) Joins(ctx context.Context) (<-chan struct{}, error) {
	out := make(chan struct{}, 1)
	go func() {
		defer close(out)
		if err := p.d.Client.WatchNodeJoins(ctx, p.d.PrepullPlacement, out); err != nil {
			p.d.logger().Warn("prepull: node join watch: RBAC forbidden -- the service account is missing the nodes list/watch grant; this will not self-heal without a grant, the fixed-interval prepull ticker still covers new nodes",
				"site", p.d.Site, "forbidden", apierrors.IsForbidden(err), "error", err.Error())
		}
	}()
	return out, nil
}
