package kube

import (
	"context"
	"errors"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/sandbox"
)

// Volumes is the volume view of one site: the driver, and its snapshot
// capability as methods. A driver without snapshots answers errors.ErrUnsupported.
type Volumes struct{ *Driver }

func (v Volumes) Snapshot(ctx context.Context, vol sandbox.Volume, f sandbox.Fence) (sandbox.Snapshot, sandbox.Pin, error) {
	snaps := v.Caps().Snapshots
	if snaps == nil {
		return sandbox.Snapshot{}, sandbox.Pin{}, errors.ErrUnsupported
	}
	return snaps.Snapshot(ctx, vol, f)
}

func (v Volumes) SnapshotSize(ctx context.Context, s sandbox.Snapshot) (int64, error) {
	snaps := v.Caps().Snapshots
	if snaps == nil {
		return 0, errors.ErrUnsupported
	}
	return snaps.SnapshotSize(ctx, s)
}

// BoxVolumes lists the anchored replica volumes of box and, with cold, its restore volumes.
func (v Volumes) BoxVolumes(ctx context.Context, box sandbox.Key, cold bool) ([]sandbox.Object, error) {
	claims, err := v.Client.ListDiskClaims(ctx)
	if err != nil {
		return nil, err
	}
	var out []sandbox.Object
	for _, c := range claims {
		if c.BoxID == string(box) && c.Anchored {
			out = append(out, sandbox.Object{Kind: sandbox.KindVolume, Box: box, Volume: sandbox.NewVolume(v.Site, c.Name), Fence: c.Fence, Adopted: true})
		}
	}
	if !cold {
		return out, nil
	}
	disks, err := v.Client.ListColdDisks(ctx, string(box))
	if err != nil {
		if !errors.Is(err, cluster.ErrComputeNotConfigured) {
			v.logger().WarnContext(ctx, "list restore volumes", "box_id", string(box), "error", err.Error())
		}
		return out, nil
	}
	for _, d := range disks {
		o := sandbox.Object{Kind: sandbox.KindVolume, Box: box, Volume: sandbox.NewVolume(v.Site, d.Name), Since: d.Created}
		if d.Snapshot != "" {
			o.Source = sandbox.NewSnapshot(v.Site, d.Snapshot)
		}
		out = append(out, o)
	}
	return out, nil
}
