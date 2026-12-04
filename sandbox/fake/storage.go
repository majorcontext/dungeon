package fake

import (
	"context"
	"errors"
	"fmt"

	"github.com/majorcontext/dungeon/sandbox"
)

func (d *Driver) EnsureVolume(_ context.Context, spec sandbox.VolumeSpec) (sandbox.Ensured, error) {
	if spec.Workspace != nil {
		return d.ensureWorkspace(spec)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if spec.Hints["export"] == "true" || spec.Hints["import"] != "" {
		return sandbox.Ensured{}, errors.ErrUnsupported
	}
	if !spec.Existing.IsZero() && spec.From.IsZero() {
		ref, err := volumeOf(spec.Existing.Site(), spec.Existing.Ref())
		if err != nil {
			return sandbox.Ensured{}, err
		}
		cur := d.volumes[ref]
		if cur != nil && cur.terminating && spec.Hints["confirm_absent"] == "true" {
			return sandbox.Ensured{}, sandbox.ErrVolumeTerminating
		}
		if cur == nil || cur.terminating {
			return sandbox.Ensured{}, sandbox.ErrVolumeMissing
		}
		if err := raise(cur, spec.Fence); err != nil {
			return sandbox.Ensured{}, err
		}
		return sandbox.Ensured{Volume: spec.Existing, Bound: cur.bound || cur.attach > 0}, nil
	}
	ref := "vol-" + string(spec.Box)
	cur := d.volumes[ref]
	if !spec.From.IsZero() {
		src, err := volumeOf(spec.From.Site(), spec.From.Ref())
		if err != nil || d.snapshots[src] == nil {
			return sandbox.Ensured{}, fmt.Errorf("fake: restore source %v is missing: %v", spec.From, err)
		}
		if cur != nil && cur.terminating {
			return sandbox.Ensured{}, fmt.Errorf("%w: %s", sandbox.ErrVolumeTerminating, ref)
		}
		if cur != nil && cur.from != spec.From {
			return sandbox.Ensured{}, sandbox.ErrExistingMismatch
		}
	}
	if cur != nil {
		if err := raise(cur, spec.Fence); err != nil {
			return sandbox.Ensured{}, err
		}
	}
	if cur == nil {
		d.gen++
		cur = &volume{box: spec.Box, fence: spec.Fence, gen: d.gen, from: spec.From}
		d.volumes[ref] = cur
	}
	v := sandbox.NewVolume(Site, ref)
	pin := sandbox.NewPin(v, fmt.Sprintf("c%d", cur.gen))
	return sandbox.Ensured{Volume: v, Pin: &pin}, nil
}

// Bind marks v as bound to provider storage.
func (d *Driver) Bind(v sandbox.Volume) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if cur := d.volumes[v.Ref()]; cur != nil {
		cur.bound = true
	}
}

// Terminate marks v as terminating: it exists, and EnsureVolume reads it as missing.
func (d *Driver) Terminate(v sandbox.Volume) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if cur := d.volumes[v.Ref()]; cur != nil {
		cur.terminating = true
	}
}

// raise stamps f on a volume with no stamp or a lower epoch. A later holder
// fails ErrFenced; the same epoch under another token changes nothing.
func raise(v *volume, f sandbox.Fence) error { return raiseStamp(&v.fence, f) }

func raiseStamp(stamp *sandbox.Fence, f sandbox.Fence) error {
	if f.Token == "" {
		return nil
	}
	switch sandbox.Classify(*stamp, f, sandbox.ForDelete) {
	case sandbox.OwnedLater, sandbox.OwnedUnprovable:
		return sandbox.ErrFenced
	case sandbox.OwnedEarlier:
		if stamp.Token == "" || stamp.Epoch < f.Epoch {
			*stamp = f
		}
	}
	return nil
}

func (d *Driver) DeleteVolume(_ context.Context, v sandbox.Volume, f sandbox.Fence) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	ref, err := volumeOf(v.Site(), v.Ref())
	if err != nil {
		return err
	}
	cur := d.volumes[ref]
	switch {
	case v.IsWorkspace(), cur == nil:
		return nil
	case !sandbox.Acts(cur.fence, f, sandbox.ForDelete):
		return sandbox.ErrFenced
	case cur.holder != "":
		return sandbox.ErrInUse
	}
	delete(d.volumes, ref)
	delete(d.checkouts, ref)
	return nil
}

func (d *Driver) DeletePinned(_ context.Context, p sandbox.Pin, _ sandbox.Fence) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	ref, err := volumeOf(p.Volume.Site(), p.Volume.Ref())
	if err != nil {
		return err
	}
	cur := d.volumes[ref]
	if cur == nil || !pinHolds(cur, p.Condition()) {
		return sandbox.ErrFenced
	}
	delete(d.volumes, ref)
	return nil
}

// pinHolds reads a creation pin "c<gen>" (same volume, never attached) or a
// snapshot pin "s<gen>/<attaches>" (same volume, not attached since).
func pinHolds(v *volume, cond string) bool {
	var gen, attaches int
	if _, err := fmt.Sscanf(cond, "c%d", &gen); err == nil {
		return v.gen == gen && v.attach == 0 && !v.bound
	}
	if _, err := fmt.Sscanf(cond, "s%d/%d", &gen, &attaches); err == nil {
		return v.gen == gen && v.attach == attaches && v.holder == ""
	}
	return false
}

func (d *Driver) Snapshot(_ context.Context, v sandbox.Volume, f sandbox.Fence) (sandbox.Snapshot, sandbox.Pin, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	ref, err := volumeOf(v.Site(), v.Ref())
	if err != nil {
		return sandbox.Snapshot{}, sandbox.Pin{}, err
	}
	cur := d.volumes[ref]
	switch {
	case cur == nil:
		return sandbox.Snapshot{}, sandbox.Pin{}, sandbox.ErrVolumeMissing
	case cur.holder != "":
		return sandbox.Snapshot{}, sandbox.Pin{}, sandbox.ErrInUse
	}
	name := fmt.Sprintf("snap-%s-%s", ref, f.Token)
	if d.snapshots[name] == nil {
		d.snapshots[name] = &snapshot{box: cur.box, fence: f, source: ref}
	}
	return sandbox.NewSnapshot(Site, name), sandbox.NewPin(v, fmt.Sprintf("s%d/%d", cur.gen, cur.attach)), nil
}

func (d *Driver) DeleteSnapshot(_ context.Context, s sandbox.Snapshot, f sandbox.Fence) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	ref, err := volumeOf(s.Site(), s.Ref())
	if err != nil {
		return err
	}
	cur := d.snapshots[ref]
	if cur == nil {
		return nil
	}
	if !sandbox.Acts(cur.fence, f, sandbox.ForDelete) {
		return sandbox.ErrFenced
	}
	delete(d.snapshots, ref)
	return nil
}

func (d *Driver) SnapshotSize(_ context.Context, s sandbox.Snapshot) (int64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	ref, err := volumeOf(s.Site(), s.Ref())
	if err != nil || d.snapshots[ref] == nil {
		return 0, fmt.Errorf("fake: snapshot %v is missing: %v", s, err)
	}
	return 1, nil
}
