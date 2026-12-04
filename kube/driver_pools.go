package kube

import (
	"context"
	"errors"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/vocab"
)

type driverPools struct{ d *Driver }

func (p driverPools) PoolStatus(ctx context.Context, refs ...sandbox.PoolRef) (sandbox.PoolStatus, error) {
	return p.runscStatus(ctx, refs)
}

func (p driverPools) PlacementInventory(ctx context.Context, ref sandbox.PoolRef, placement vocab.PlacementOverride) (map[string]int, error) {
	nodePlacement := p.d.Client.EffectivePlacement(cluster.NodePlacement{ComputeClass: placement.ComputeClass, MachineFamily: placement.MachineFamily})
	if ref.Golden {
		c, ok := p.d.Client.(interface {
			RunscGoldenPlacementReady(context.Context, string, cluster.NodePlacement) (int, error)
		})
		if !ok {
			return nil, errors.New("runsc golden placement inventory unavailable")
		}
		n, err := c.RunscGoldenPlacementReady(ctx, ref.Name, nodePlacement)
		return map[string]int{"": n}, err
	}
	c, ok := p.d.Client.(interface {
		WarmPlacementReady(context.Context, string, cluster.NodePlacement) (map[string]int, error)
	})
	if !ok {
		return nil, errors.New("warm placement inventory unavailable")
	}
	return c.WarmPlacementReady(ctx, ref.Name, nodePlacement)
}

func nodeHealth(st cluster.WarmPoolStatus, err error) sandbox.PoolHealth {
	h := sandbox.PoolHealth{Target: st.Desired, Ready: st.Ready, Healthy: st.Healthy, Drift: st.DriftReason, Err: err}
	for _, pod := range st.Pods {
		h.Pods = append(h.Pods, sandbox.PoolPod{Name: pod.Name, Phase: pod.Phase, Node: pod.Node, Image: pod.Image, ShapeMatches: pod.ShapeMatchesDesired})
	}
	return h
}

func isNotFound(err error) bool { return errors.Is(err, cluster.ErrNotFound) }
