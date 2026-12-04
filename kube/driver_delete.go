package kube

import (
	"context"
	"errors"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/sandbox"
)

func (d *Driver) deleteSandbox(ctx context.Context, b sandbox.Key, f sandbox.Fence) error {
	name, err := d.name(b)
	if err != nil {
		return err
	}
	if _, err = d.Client.InspectSandbox(ctx, string(b)); err != nil {
		return err
	}
	err = d.Client.DeleteSandbox(ctx, name, f)
	if err != nil && !errors.Is(err, cluster.ErrNotFound) {
		return err
	}
	_, err = d.Client.InspectSandbox(ctx, string(b))
	return err
}

func (d *Driver) RaiseFence(ctx context.Context, b sandbox.Key, f sandbox.Fence) (bool, error) {
	d.logWrite(ctx, "RaiseFence", string(b))
	name, err := d.name(b)
	if err != nil {
		return false, err
	}
	return d.Client.RaiseSandboxFence(ctx, name, f)
}
