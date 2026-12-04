package kube

import (
	"context"
	"errors"
	"fmt"
	"iter"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/sandbox"
)

type driverSnapshots struct{ d *Driver }

func (s driverSnapshots) snapshotRef(sn sandbox.Snapshot) (string, error) {
	if sn.Site() != s.d.Site {
		return "", fmt.Errorf("kube: snapshot %s/%s belongs to another site than %q", sn.Site(), sn.Ref(), s.d.Site)
	}
	return sn.Ref(), nil
}

// Snapshot needs the box to have no sandbox, with no Create in flight (the
// Gone answer of Inspect proves both) and no node holding the disk, then
// snapshots it under the name that f.Token derives, so a retry of the token
// reuses the snapshot. The caller waits for the detach.
func (s driverSnapshots) Snapshot(ctx context.Context, v sandbox.Volume, f sandbox.Fence) (sandbox.Snapshot, sandbox.Pin, error) {
	d := s.d
	d.logWrite(ctx, "Snapshot", v.Ref())
	ref, err := d.volumeRef(v)
	if err != nil {
		return sandbox.Snapshot{}, sandbox.Pin{}, err
	}
	if f.Token == "" {
		return sandbox.Snapshot{}, sandbox.Pin{}, fmt.Errorf("%w: the fence has no token", sandbox.ErrFenced)
	}
	boxID, uid, version, err := d.Client.DiskBox(ctx, ref)
	if apierrors.IsNotFound(err) {
		return sandbox.Snapshot{}, sandbox.Pin{}, fmt.Errorf("%w: %s", sandbox.ErrVolumeMissing, ref)
	}
	if err != nil {
		return sandbox.Snapshot{}, sandbox.Pin{}, err
	}
	if st, err := d.Inspect(ctx, sandbox.Key(boxID)); err != nil {
		return sandbox.Snapshot{}, sandbox.Pin{}, err
	} else if st.Phase != sandbox.PhaseGone {
		return sandbox.Snapshot{}, sandbox.Pin{}, fmt.Errorf("%w: %s still has a sandbox, or one is being created", sandbox.ErrInUse, boxID)
	}
	if err := d.detached(ctx, ref); err != nil {
		return sandbox.Snapshot{}, sandbox.Pin{}, err
	}
	name, pin, err := d.Client.SnapshotBoxDiskFenced(ctx, boxID, ref, uid, version, f, sandbox.DiskSnapshotTimeout)
	if errors.Is(err, cluster.ErrExistingMismatch) {
		return sandbox.Snapshot{}, sandbox.Pin{}, fmt.Errorf("%w: %w", sandbox.ErrInUse, err)
	}
	if errors.Is(err, cluster.ErrColdRestoreUnsupported) {
		return sandbox.Snapshot{}, sandbox.Pin{}, fmt.Errorf("%w: %w", errors.ErrUnsupported, err)
	}
	if err != nil {
		return sandbox.Snapshot{}, sandbox.Pin{}, err
	}
	return sandbox.NewSnapshot(d.Site, name), pin, nil
}

func (s driverSnapshots) DeleteSnapshot(ctx context.Context, sn sandbox.Snapshot, f sandbox.Fence) error {
	s.d.logWrite(ctx, "DeleteSnapshot", sn.Ref())
	name, err := s.snapshotRef(sn)
	if err != nil {
		return err
	}
	have, site, err := s.d.Client.ColdSnapshotFence(ctx, name)
	if errors.Is(err, cluster.ErrComputeNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if site != "" && site != s.d.Site {
		return fmt.Errorf("kube: snapshot %s was taken at site %q, not %q", name, site, s.d.Site)
	}
	f.Token = cluster.SnapshotToken(f.Token)
	if !sandbox.Acts(have, f, sandbox.ForDelete) {
		return fmt.Errorf("%w: snapshot %s belongs to a later or unprovable holder", sandbox.ErrFenced, name)
	}
	return s.d.Client.DeleteColdSnapshot(ctx, name)
}

func (s driverSnapshots) SnapshotSize(ctx context.Context, sn sandbox.Snapshot) (int64, error) {
	name, err := s.snapshotRef(sn)
	if err != nil {
		return 0, err
	}
	if cluster.IsGoldenSnapshotName(name) {
		return s.d.Client.GoldenSnapshotBytes(ctx, name)
	}
	return s.d.Client.SnapshotBytes(ctx, name)
}

// detached fails ErrInUse while a node holds ref.
func (d *Driver) detached(ctx context.Context, ref string) error {
	node, err := d.Client.DiskAttachmentNode(ctx, ref)
	if err != nil {
		return err
	}
	if node != "" {
		return fmt.Errorf("%w: %s is still attached to node %s", sandbox.ErrInUse, ref, node)
	}
	return nil
}

func (d *Driver) listSnapshots(ctx context.Context) iter.Seq2[sandbox.Object, error] {
	return func(yield func(sandbox.Object, error) bool) {
		snaps, err := d.Client.ListColdSnapshots(ctx)
		if errors.Is(err, cluster.ErrComputeNotConfigured) {
			return
		}
		if err != nil {
			yield(sandbox.Object{}, err)
			return
		}
		for _, sn := range snaps {
			if sn.Site != "" && sn.Site != d.Site {
				continue
			}
			id, _ := d.boxIDFromColdName(sn.Name)
			o := sandbox.Object{Kind: sandbox.KindSnapshot, Box: sandbox.Key(id), Snapshot: sandbox.NewSnapshot(d.Site, sn.Name), Fence: sn.Fence, Since: sn.Created, Ready: sn.Ready, Bytes: sn.Bytes}
			if sn.Source != "" {
				o.Volume = sandbox.NewVolume(d.Site, sn.Source)
			}
			if !yield(o, nil) {
				return
			}
		}
	}
}
