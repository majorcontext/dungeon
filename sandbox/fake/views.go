package fake

import (
	"context"
	"fmt"

	"github.com/majorcontext/dungeon/sandbox"
)

// Lifecycle is the compute view of the fake driver, keyed by box ID text.
type Lifecycle struct{ Driver *Driver }

func (l Lifecycle) Create(ctx context.Context, spec sandbox.Spec) (sandbox.Created, error) {
	return l.Driver.Create(ctx, spec)
}

func (l Lifecycle) Arch(_ context.Context, _ string, p sandbox.Placement) (string, error) {
	return l.Driver.Arch(p), nil
}

func (l Lifecycle) Inspect(ctx context.Context, boxID string) (sandbox.Status, error) {
	return l.Driver.Inspect(ctx, sandbox.Key(boxID))
}

func (l Lifecycle) DeleteSandboxIfOwned(ctx context.Context, boxID string, f sandbox.Fence) error {
	return l.Driver.Delete(ctx, sandbox.Key(boxID), f)
}

// DeleteSandbox deletes the sandbox, then its egress companion.
func (l Lifecycle) DeleteSandbox(ctx context.Context, boxID string, f sandbox.Fence) error {
	if err := l.Driver.Delete(ctx, sandbox.Key(boxID), f); err != nil {
		return err
	}
	if err := l.Driver.DeleteEgress(ctx, sandbox.Key(boxID), f); err != nil {
		return fmt.Errorf("fake: delete egress: %w", err)
	}
	return nil
}

func (l Lifecycle) Settle(context.Context, string) error { return nil }

// BoxVolumes lists the restore volumes of box when cold is set; the fake has no anchored replicas.
func (d *Driver) BoxVolumes(ctx context.Context, box sandbox.Key, cold bool) ([]sandbox.Object, error) {
	var out []sandbox.Object
	for o, err := range d.List(ctx, sandbox.KindVolume) {
		if err != nil {
			return nil, err
		}
		if o.Box != box || !cold {
			continue
		}
		d.mu.Lock()
		v := d.volumes[o.Volume.Ref()]
		restored := v != nil && !v.from.IsZero()
		if restored {
			o.Source = v.from
		}
		d.mu.Unlock()
		if restored {
			out = append(out, o)
		}
	}
	return out, nil
}

// CheckHarnessReachable dials ProbePort of the sandbox of boxID and closes the connection.
func (d *Driver) CheckHarnessReachable(ctx context.Context, boxID string) error {
	conn, err := d.Dial(ctx, sandbox.Key(boxID), d.ProbePort)
	if err != nil {
		return err
	}
	return conn.Close()
}

func (l Lifecycle) RevokeSandboxFences(ctx context.Context, boxID string, f sandbox.Fence) (bool, error) {
	return l.Driver.RaiseFence(ctx, sandbox.Key(boxID), f)
}
