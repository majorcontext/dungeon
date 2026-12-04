package kube

import (
	"context"
	"errors"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/vocab"
)

// restoreVolume rebuilds the PVC of the box from spec.From. A volume in
// spec.Existing under another name is a leftover that the restore replaces. A
// PVC of the restored name that terminates fails ErrVolumeTerminating, so the
// caller retries. A PVC that stands must be the restore of this snapshot,
// else ErrExistingMismatch.
func (d *Driver) restoreVolume(ctx context.Context, spec sandbox.VolumeSpec) (sandbox.Ensured, error) {
	if v := spec.From; v.Site() != d.Site {
		return sandbox.Ensured{}, fmt.Errorf("kube: snapshot %s/%s belongs to another site than %q", v.Site(), v.Ref(), d.Site)
	}
	name, err := d.name(spec.Box)
	if err != nil {
		return sandbox.Ensured{}, err
	}
	if !spec.Existing.IsZero() {
		if _, err := d.volumeRef(spec.Existing); err != nil {
			return sandbox.Ensured{}, err
		}
	}
	replace := !spec.Existing.IsZero() && spec.Existing.Ref() != name
	terminating, err := d.Client.DiskTerminating(ctx, name)
	switch {
	case err == nil && terminating:
		return sandbox.Ensured{}, fmt.Errorf("%w: pvc %q", sandbox.ErrVolumeTerminating, name)
	case err != nil && !apierrors.IsNotFound(err):
		return sandbox.Ensured{}, err
	}
	var avoid []string
	if z := spec.Hints["avoid_zones"]; z != "" {
		avoid = strings.Split(z, ",")
	}
	var place *cluster.NodePlacement
	if spec.Hints["region_move"] == "true" {
		place = &cluster.NodePlacement{MachineFamily: spec.Hints["machine_family"], ComputeClass: spec.Hints["compute_class"]}
	}
	_, err = d.Client.RestoreBoxDisk(ctx, cluster.ColdRestoreSpec{
		BoxID: string(spec.Box), Snapshot: spec.From.Ref(), PVCName: name, SizeGiB: int(max((spec.Size+gib-1)/gib, 1)),
		StorageClass: spec.StorageClass, SizeClass: vocab.SizeClass(spec.Hints["size_class"]), Timeout: diskRestoreTimeout,
		ReplaceStalePVC: replace, Fence: spec.Fence, AvoidZones: avoid, Placement: place,
	})
	if errors.Is(err, cluster.ErrExistingMismatch) {
		err = fmt.Errorf("%w: %w", sandbox.ErrExistingMismatch, err)
	}
	if err != nil {
		return sandbox.Ensured{}, err
	}
	pin, err := d.Client.RestorePin(ctx, name, spec.Fence)
	if err != nil {
		return sandbox.Ensured{}, err
	}
	zones, err := d.Client.PVCZones(ctx, name)
	if err != nil {
		d.logger().WarnContext(ctx, "kube: read the zones of the restored volume failed (non-fatal)", "site", d.Site, "volume", name, "error", err.Error())
	}
	return sandbox.Ensured{Volume: sandbox.NewVolume(d.Site, name), Pin: (*sandbox.CreationPin)(pin), Zones: zones}, nil
}

// confirmVolume confirms spec.Existing and reads its state in one read. A
// volume that terminates is missing and takes no stamp.
func (d *Driver) confirmVolume(ctx context.Context, spec sandbox.VolumeSpec) (sandbox.Ensured, error) {
	ref, err := d.volumeRef(spec.Existing)
	if err != nil {
		return sandbox.Ensured{}, err
	}
	st, err := d.Client.ConfirmDisk(ctx, ref, spec.Fence)
	switch {
	case errors.Is(err, cluster.ErrNotFound):
		return sandbox.Ensured{}, fmt.Errorf("%w: %s", sandbox.ErrVolumeMissing, ref)
	case err != nil:
		return sandbox.Ensured{}, err
	case st.Terminating && spec.Hints["confirm_absent"] == "true":
		return sandbox.Ensured{}, fmt.Errorf("%w: %s", sandbox.ErrVolumeTerminating, ref)
	case st.Terminating:
		return sandbox.Ensured{}, fmt.Errorf("%w: %s", sandbox.ErrVolumeMissing, ref)
	}
	return sandbox.Ensured{Volume: spec.Existing, Bound: st.Bound, Pin: st.Pin, Outcome: st.Outcome, Created: st.Created}, nil
}

// goldenRestore creates the PVC of the box as a restore of the golden VolumeSnapshot spec.From and confirms its data source by reading it back.
func (d *Driver) goldenRestore(ctx context.Context, spec sandbox.VolumeSpec) (sandbox.Ensured, error) {
	if v := spec.From; v.Site() != d.Site {
		return sandbox.Ensured{}, fmt.Errorf("kube: snapshot %s/%s belongs to another site than %q", v.Site(), v.Ref(), d.Site)
	}
	if !cluster.IsGoldenSnapshotName(spec.From.Ref()) {
		return sandbox.Ensured{}, fmt.Errorf("kube: snapshot %s is not a golden snapshot", spec.From.Ref())
	}
	name, err := d.name(spec.Box)
	if err != nil {
		return sandbox.Ensured{}, err
	}
	if _, err := d.Client.EnsureDiskFromSnapshot(ctx, name, int(max((spec.Size+gib-1)/gib, 1)), spec.From.Ref(), spec.StorageClass, spec.Fence); err != nil {
		return sandbox.Ensured{}, err
	}
	st, err := d.Client.ConfirmDisk(ctx, name, sandbox.Fence{})
	if err != nil {
		return sandbox.Ensured{}, err
	}
	return sandbox.Ensured{Volume: sandbox.NewVolume(d.Site, name), Pin: st.Pin, Outcome: "used"}, nil
}

// recordOutcome records the hint golden_outcome on the new volume and returns it. A failure is logged and not fatal.
func (d *Driver) recordOutcome(ctx context.Context, spec sandbox.VolumeSpec, name string) string {
	out := spec.Hints["golden_outcome"]
	if out == "" {
		return ""
	}
	if err := d.Client.AnnotateDiskGoldenVolumeOutcome(ctx, name, out); err != nil {
		d.logger().WarnContext(ctx, "kube: record the golden outcome failed (non-fatal)", "site", d.Site, "volume", name, "error", err.Error())
	}
	return out
}

// relocatableVolume proves that spec.Existing is a never-attached restore that another zone can take, and returns its relocation pin, its snapshot and the zones to avoid.
func (d *Driver) relocatableVolume(ctx context.Context, spec sandbox.VolumeSpec) (sandbox.Ensured, error) {
	ref, err := d.volumeRef(spec.Existing)
	if err != nil {
		return sandbox.Ensured{}, err
	}
	var hints []string
	if z := spec.Hints["avoid_zones"]; z != "" {
		hints = strings.Split(z, ",")
	}
	if spec.Hints["relocate"] == "detached" {
		avoid, exhausted, err := d.Client.ZoneWithRoom(ctx, ref, spec.StorageClass, vocab.SizeClass(spec.Hints["size_class"]), hints)
		var noRoom *cluster.NoRoomError
		if errors.As(err, &noRoom) && spec.Hints["scale_up"] == "true" {
			return sandbox.Ensured{Volume: spec.Existing, Avoid: noRoom.Avoid}, nil
		}
		if err != nil {
			return sandbox.Ensured{}, relocateError(err)
		}
		return sandbox.Ensured{Volume: spec.Existing, Avoid: avoid, Exhausted: exhausted}, nil
	}
	if spec.Hints["relocate"] == "source" {
		snap, err := d.Client.UnattachedSource(ctx, ref)
		if err != nil {
			return sandbox.Ensured{}, relocateError(err)
		}
		pin, err := d.Client.RelocatePin(ctx, ref)
		if err != nil {
			return sandbox.Ensured{}, err
		}
		return sandbox.Ensured{Volume: spec.Existing, Pin: pin, Source: sandbox.NewSnapshot(d.Site, snap)}, nil
	}
	r, err := d.Client.UnattachedRestore(ctx, ref, spec.StorageClass, hints)
	if err != nil {
		return sandbox.Ensured{}, relocateError(err)
	}
	pin, err := d.Client.RelocatePin(ctx, ref)
	if err != nil {
		return sandbox.Ensured{}, err
	}
	return sandbox.Ensured{Volume: spec.Existing, Pin: pin, Source: sandbox.NewSnapshot(d.Site, r.Snapshot), Avoid: r.Avoid, Exhausted: r.Exhausted}, nil
}

func relocateError(err error) error {
	switch {
	case errors.Is(err, cluster.ErrNoZone):
		return fmt.Errorf("%w: %w", sandbox.ErrNoZone, err)
	case errors.Is(err, cluster.ErrNotRelocatable):
		return fmt.Errorf("%w: %w", sandbox.ErrNotRelocatable, err)
	}
	return err
}
