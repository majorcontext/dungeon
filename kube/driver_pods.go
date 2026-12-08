package kube

import (
	"context"

	"github.com/majorcontext/dungeon/sandbox"
)

type driverPods struct{ d *Driver }

func (p driverPods) Pods(ctx context.Context, selector string) ([]sandbox.PodState, error) {
	return p.d.Client.ListPods(ctx, selector)
}
