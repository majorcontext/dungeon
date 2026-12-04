package kube

import (
	"context"
	"errors"
	"time"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/clock"
	"github.com/majorcontext/dungeon/sandbox/vocab"
)

// WarmDiskObserver counts the warm-disk work of a Driver. A nil observer counts nothing.
type WarmDiskObserver interface {
	Claimed(hit bool)
	Bound(d time.Duration)
}

const warmDiskClaimTimeout = 5 * time.Second

// warmDiskPlaceholderLease is how long a confirmed claim may keep its placeholder before Repair releases it.
const warmDiskPlaceholderLease = 15 * time.Minute

func (d *Driver) warmDisk() (cluster.WarmDiskClaimer, bool) {
	c, ok := d.Client.(cluster.WarmDiskClaimer)
	return c, ok && d.warmDiskOn()
}

func (d *Driver) warmDiskOn() bool { return d.WarmDiskEnabled && !d.Client.PlainProfile() }

// claimWarmDisk reserves the pre-attached disk of a warm pool placeholder for spec.Box. A miss or an error leaves the
// box to an ordinary disk.
func (d *Driver) claimWarmDisk(ctx context.Context, spec sandbox.VolumeSpec, name string, sizeGiB int) (hit bool) {
	claimer, ok := d.warmDisk()
	if !ok {
		return false
	}
	class := vocab.SizeClass(spec.Hints["size_class"])
	if _, ok := vocab.ShapeByClass[class]; !ok {
		class = vocab.FleetDefaultSizeClass
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer clock.Or(d.Clock).AfterFunc(warmDiskClaimTimeout, cancel).Stop()
	defer func() {
		if d.WarmDiskObserver != nil {
			d.WarmDiskObserver.Claimed(hit)
		}
		d.logger().Info("warm disk: claim", "site", d.Site, "box_id", string(spec.Box), "warm_disk_hit", hit)
	}()
	candidates, err := claimer.ListWarmDiskCandidates(ctx, d.Client.Naming().WarmPoolName(class))
	if err != nil {
		d.logger().Warn("warm disk: list candidates failed (non-fatal)", "site", d.Site, "box_id", string(spec.Box), "error", err.Error())
		return false
	}
	for _, c := range candidates {
		if ctx.Err() != nil {
			return false
		}
		ok, err := claimer.ClaimWarmDisk(ctx, c, string(spec.Box), name, d.WarmDiskStorageClass, sizeGiB)
		if err != nil {
			d.logger().Warn("warm disk: claim failed (non-fatal)", "site", d.Site, "box_id", string(spec.Box), "node", c.NodeName, "error", err.Error())
			return false
		}
		if ok {
			return true
		}
	}
	return false
}

// confirmWarmDisk waits for an adopted disk to bind. A disk that never binds is recreated as an ordinary disk.
func (d *Driver) confirmWarmDisk(ctx context.Context, spec sandbox.VolumeSpec, name string, sizeGiB int) error {
	claimer, ok := d.warmDisk()
	if !ok {
		return nil
	}
	_, _, dur, err := claimer.ConfirmWarmDiskClaimBound(ctx, name)
	switch {
	case err == nil:
		if dur > 0 && d.WarmDiskObserver != nil {
			d.WarmDiskObserver.Bound(dur)
		}
		return nil
	case errors.Is(err, cluster.ErrWarmDiskBindFailed):
		_, rerr := d.Client.EnsureDiskPinned(ctx, name, sizeGiB, spec.StorageClass, spec.Fence)
		return rerr
	}
	return err
}

// teardownWarmDisk deletes the placeholder PVC once the box pod exists.
func (d *Driver) teardownWarmDisk(ctx context.Context, name string) {
	if claimer, ok := d.warmDisk(); ok {
		if err := claimer.TeardownWarmDiskPlaceholder(ctx, name); err != nil {
			d.logger().Warn("warm disk: teardown placeholder failed (non-fatal)", "site", d.Site, "name", name, "error", err.Error())
		}
	}
}

// releaseWarmDisk deletes the placeholder pod of an adopted disk. It is idempotent.
func (d *Driver) releaseWarmDisk(ctx context.Context, name string) {
	if claimer, ok := d.warmDisk(); ok {
		if err := claimer.ReleaseWarmDiskPlaceholder(ctx, name); err != nil {
			d.logger().Warn("warm disk: release placeholder failed (non-fatal)", "site", d.Site, "name", name, "error", err.Error())
		}
	}
}

// ReleaseWarmDisk releases the placeholder of b after the box pod is ready.
func (d *Driver) ReleaseWarmDisk(ctx context.Context, b sandbox.Key) {
	if name, err := d.name(b); err == nil {
		d.releaseWarmDisk(ctx, name)
	}
}

type driverSettle struct{ d *Driver }

// Settle releases the placement reservation of an adopted warm disk once b runs.
func (s driverSettle) Settle(ctx context.Context, b sandbox.Key) error {
	s.d.ReleaseWarmDisk(ctx, b)
	return nil
}

// releaseStrandedPlaceholders releases the placeholder of a confirmed claim that outlived the spawn lease.
func (r driverRepair) releaseStrandedPlaceholders(ctx context.Context) error {
	claimer, ok := r.d.warmDisk()
	if !ok {
		return nil
	}
	markers, err := claimer.ListWarmDiskPlaceholderMarkers(ctx)
	if err != nil {
		return err
	}
	now := clock.Or(r.d.Clock).Now()
	var errs []error
	for _, m := range markers {
		if m.ClaimedAt.IsZero() || now.Sub(m.ClaimedAt) < warmDiskPlaceholderLease {
			continue
		}
		if err := claimer.ReleaseWarmDiskPlaceholder(ctx, m.BoxPVCName); err != nil {
			r.d.logger().Warn("warm disk: release stranded placeholder failed", "site", r.d.Site, "name", m.BoxPVCName, "error", err.Error())
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ownerlessWarmDiskGrace keeps a fresh PVC out of the sweep.
const ownerlessWarmDiskGrace = time.Hour

// sweepOwnerlessWarmDisks deletes blank placeholder PVCs that an abandoned claim left without an owner.
// It does not depend on WarmDiskEnabled: the proofs of a blank disk do not.
func (r driverRepair) sweepOwnerlessWarmDisks(ctx context.Context) error {
	claimer, ok := r.d.Client.(cluster.WarmDiskClaimer)
	if !ok {
		return nil
	}
	reaped, kept, err := claimer.SweepOwnerlessWarmDiskPVCs(ctx, ownerlessWarmDiskGrace, clock.Or(r.d.Clock).Now())
	for _, d := range reaped {
		r.d.logger().Info("warm disk: deleted an ownerless blank placeholder pvc", "site", r.d.Site, "pvc", d.PVC, "pv", d.PV)
	}
	for _, d := range kept {
		r.d.logger().Info("warm disk: kept an ownerless placeholder pvc", "site", r.d.Site, "pvc", d.PVC, "pv", d.PV, "reason", d.Reason)
	}
	return err
}
