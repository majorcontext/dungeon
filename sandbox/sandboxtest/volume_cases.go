package sandboxtest

import (
	"testing"

	"github.com/majorcontext/dungeon/sandbox"
)

var volumeCases = []testCase{
	{name: "a restore from a snapshot that does not exist fails and creates nothing", run: func(t *testing.T, s Subject) {
		missing := sandbox.NewSnapshot(site, "missing")
		if _, err := s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box1(), Fence: fence(1, "a"), From: missing}); err == nil {
			t.Fatal("EnsureVolume restored a snapshot that does not exist")
		}
		if got := objects(t, s.Driver, sandbox.KindVolume, s.box1()); len(got) != 0 {
			t.Fatalf("a refused restore created %d volumes", len(got))
		}
	}},
	{name: "Existing volume that is missing fails ErrVolumeMissing and creates nothing", run: func(t *testing.T, s Subject) {
		_, err := s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box1(), Fence: fence(1, "a"), Existing: sandbox.NewVolume(site, "gone")})
		wantErr(t, "EnsureVolume(Existing)", err, sandbox.ErrVolumeMissing)
		if got := objects(t, s.Driver, sandbox.KindVolume, s.box1()); len(got) != 0 {
			t.Fatalf("a refused EnsureVolume created %d volumes", len(got))
		}
	}},
	{name: "Existing volume reports Bound once the provider binds it", needs: func(s Subject) bool { return s.Bind != nil }, run: func(t *testing.T, s Subject) {
		v, _ := volume(t, s.Driver, s.box1(), fence(1, "a"))
		before, err := s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box1(), Fence: fence(1, "a"), Existing: v})
		if err != nil || before.Bound {
			t.Fatalf("EnsureVolume(Existing) of an unbound volume = %+v, %v; want Bound false", before, err)
		}
		s.Bind(v)
		after, err := s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box1(), Fence: fence(1, "a"), Existing: v})
		if err != nil || !after.Bound || after.Volume != v {
			t.Fatalf("EnsureVolume(Existing) of a bound volume = %+v, %v; want Bound true", after, err)
		}
	}},
	{name: "Existing volume that is terminating is missing", needs: func(s Subject) bool { return s.Terminate != nil }, run: func(t *testing.T, s Subject) {
		v, _ := volume(t, s.Driver, s.box1(), fence(1, "a"))
		s.Terminate(v)
		_, err := s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box1(), Fence: fence(1, "a"), Existing: v})
		wantErr(t, "EnsureVolume(Existing) of a terminating volume", err, sandbox.ErrVolumeMissing)
	}},
	{name: "confirm_absent refuses a terminating volume", needs: func(s Subject) bool { return s.Terminate != nil }, run: func(t *testing.T, s Subject) {
		v, _ := volume(t, s.Driver, s.box1(), fence(1, "a"))
		s.Terminate(v)
		_, err := s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box1(), Existing: v, Hints: map[string]string{"confirm_absent": "true"}})
		wantErr(t, "EnsureVolume(Existing) with confirm_absent", err, sandbox.ErrVolumeTerminating)
	}},
	{name: "restore refuses while the volume of that name is terminating", needs: func(s Subject) bool { return s.Terminate != nil && snapshots(s) }, run: func(t *testing.T, s Subject) {
		v := boundVolume(t, s, s.box1(), fence(1, "a"))
		snap, _, err := s.Driver.Caps().Snapshots.Snapshot(t.Context(), v, fence(1, "a"))
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		s.Terminate(v)
		_, err = s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box1(), Fence: fence(1, "a"), From: snap})
		wantErr(t, "EnsureVolume(From) over a terminating volume", err, sandbox.ErrVolumeTerminating)
	}},
	{name: "a creation pin refuses a volume that was bound", needs: func(s Subject) bool { return s.Bind != nil }, run: func(t *testing.T, s Subject) {
		v, pin := volume(t, s.Driver, s.box1(), fence(1, "a"))
		s.Bind(v)
		wantErr(t, "DeletePinned(creation pin) of a bound volume", s.Driver.DeletePinned(t.Context(), *pin, fence(1, "a")), sandbox.ErrFenced)
		if got := objects(t, s.Driver, sandbox.KindVolume, s.box1()); len(got) != 1 {
			t.Fatalf("%d volumes remain, want the bound one", len(got))
		}
	}},
	{name: "restore with Existing equal to the restored volume replaces nothing", needs: snapshots, run: func(t *testing.T, s Subject) {
		v := boundVolume(t, s, s.box1(), fence(1, "a"))
		snap, _, err := s.Driver.Caps().Snapshots.Snapshot(t.Context(), v, fence(1, "a"))
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		_, err = s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box1(), Fence: fence(1, "a"), Existing: v, From: snap})
		wantErr(t, "EnsureVolume(Existing, From) over the box's own standing volume", err, sandbox.ErrExistingMismatch)
		if _, err := s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box1(), Fence: fence(1, "a"), Existing: v}); err != nil {
			t.Fatalf("the standing volume was replaced: %v", err)
		}
	}},
	{name: "EnsureVolume raises a lower stamp and fails ErrFenced below it", run: func(t *testing.T, s Subject) {
		v, _ := volume(t, s.Driver, s.box1(), fence(2, "a"))
		below := sandbox.VolumeSpec{Box: s.box1(), Fence: fence(1, "b"), Existing: v}
		_, err := s.Driver.EnsureVolume(t.Context(), below)
		wantErr(t, "EnsureVolume below the stamp", err, sandbox.ErrFenced)
		if _, err := s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box1(), Fence: fence(4, "c"), Existing: v}); err != nil {
			t.Fatalf("EnsureVolume above the stamp: %v", err)
		}
		wantErr(t, "DeleteVolume by a stale actor", s.Driver.DeleteVolume(t.Context(), v, fence(3, "d")), sandbox.ErrFenced)
	}},
	{name: "a volume of another site is refused", run: func(t *testing.T, s Subject) {
		v, _ := volume(t, s.Driver, s.box1(), fence(1, "a"))
		foreign := sandbox.NewVolume("other-"+site, v.Ref())
		if _, err := s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box1(), Fence: fence(1, "a"), Existing: foreign}); err == nil {
			t.Fatal("EnsureVolume accepted another site's volume")
		}
		if err := s.Driver.DeleteVolume(t.Context(), foreign, fence(1, "a")); err == nil {
			t.Fatal("DeleteVolume accepted another site's volume")
		}
	}},
	{name: "DeleteVolume fails ErrInUse while attached", run: func(t *testing.T, s Subject) {
		v, _ := volume(t, s.Driver, s.box1(), fence(1, "a"))
		create(t, s.Driver, s.box1(), fence(1, "a"), v)
		wantErr(t, "DeleteVolume", s.Driver.DeleteVolume(t.Context(), v, fence(1, "a")), sandbox.ErrInUse)
		if err := s.Driver.Delete(t.Context(), s.box1(), fence(1, "a")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if err := s.Driver.DeleteVolume(t.Context(), v, fence(1, "a")); err != nil {
			t.Fatalf("DeleteVolume after detach: %v", err)
		}
	}},
	{name: "a creation pin deletes a volume that was never attached", run: func(t *testing.T, s Subject) {
		v, pin := volume(t, s.Driver, s.box1(), fence(1, "a"))
		if pin == nil || pin.Volume != v {
			t.Fatalf("create-time EnsureVolume pin = %+v, want one for %v", pin, v)
		}
		if err := s.Driver.DeletePinned(t.Context(), *pin, fence(1, "a")); err != nil {
			t.Fatalf("DeletePinned: %v", err)
		}
		if got := objects(t, s.Driver, sandbox.KindVolume, s.box1()); len(got) != 0 {
			t.Fatalf("%d volumes remain", len(got))
		}
	}},
	{name: "a creation pin refuses a volume that was ever attached", run: func(t *testing.T, s Subject) {
		v, pin := volume(t, s.Driver, s.box1(), fence(1, "a"))
		create(t, s.Driver, s.box1(), fence(1, "a"), v)
		if err := s.Driver.Delete(t.Context(), s.box1(), fence(1, "a")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		wantErr(t, "DeletePinned", s.Driver.DeletePinned(t.Context(), *pin, fence(1, "a")), sandbox.ErrFenced)
		if got := objects(t, s.Driver, sandbox.KindVolume, s.box1()); len(got) != 1 {
			t.Fatalf("%d volumes remain, want 1", len(got))
		}
	}},
	{name: "a pin refuses a volume that was replaced", run: func(t *testing.T, s Subject) {
		v, pin := volume(t, s.Driver, s.box1(), fence(1, "a"))
		if err := s.Driver.DeleteVolume(t.Context(), v, fence(1, "a")); err != nil {
			t.Fatalf("DeleteVolume: %v", err)
		}
		volume(t, s.Driver, s.box1(), fence(1, "a"))
		wantErr(t, "DeletePinned", s.Driver.DeletePinned(t.Context(), *pin, fence(1, "a")), sandbox.ErrFenced)
		if got := objects(t, s.Driver, sandbox.KindVolume, s.box1()); len(got) != 1 {
			t.Fatalf("%d volumes remain, want the replacement", len(got))
		}
	}},
	{name: "Snapshot is idempotent on the token", needs: snapshots, run: func(t *testing.T, s Subject) {
		v := boundVolume(t, s, s.box1(), fence(1, "a"))
		snap := s.Driver.Caps().Snapshots
		first, _, err := snap.Snapshot(t.Context(), v, fence(2, "x"))
		again, _, err2 := snap.Snapshot(t.Context(), v, fence(2, "x"))
		other, _, err3 := snap.Snapshot(t.Context(), v, fence(3, "y"))
		if err != nil || err2 != nil || err3 != nil {
			t.Fatalf("Snapshot errors: %v %v %v", err, err2, err3)
		}
		if first != again || first == other {
			t.Fatalf("snapshots %v, %v, %v: one token must give one snapshot and another token another", first, again, other)
		}
	}},
	{name: "a listed snapshot is ready and names the volume it was taken from", needs: snapshots, run: func(t *testing.T, s Subject) {
		v := boundVolume(t, s, s.box1(), fence(1, "a"))
		snap, _, err := s.Driver.Caps().Snapshots.Snapshot(t.Context(), v, fence(2, "x"))
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		for _, o := range objects(t, s.Driver, sandbox.KindSnapshot, s.box1()) {
			if o.Snapshot != snap {
				continue
			}
			if !o.Ready || o.Volume != v {
				t.Fatalf("listed snapshot %+v, want ready and taken from %v", o, v)
			}
			return
		}
		t.Fatalf("snapshot %v is not listed", snap)
	}},
	{name: "a snapshot pin refuses a volume that was reattached", needs: snapshots, run: func(t *testing.T, s Subject) {
		v := boundVolume(t, s, s.box1(), fence(1, "a"))
		_, pin, err := s.Driver.Caps().Snapshots.Snapshot(t.Context(), v, fence(1, "a"))
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		create(t, s.Driver, s.box1(), fence(1, "a"), v)
		if err := s.Driver.Delete(t.Context(), s.box1(), fence(1, "a")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		wantErr(t, "DeletePinned", s.Driver.DeletePinned(t.Context(), pin, fence(1, "a")), sandbox.ErrFenced)
	}},
	{name: "a snapshot pin deletes the volume it snapshotted", needs: snapshots, run: func(t *testing.T, s Subject) {
		v := boundVolume(t, s, s.box1(), fence(1, "a"))
		_, pin, err := s.Driver.Caps().Snapshots.Snapshot(t.Context(), v, fence(1, "a"))
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		if err := s.Driver.DeletePinned(t.Context(), pin, fence(1, "a")); err != nil {
			t.Fatalf("DeletePinned: %v", err)
		}
	}},
	{name: "restore into an existing volume that is not the restore fails ErrExistingMismatch", needs: snapshots, run: func(t *testing.T, s Subject) {
		v := boundVolume(t, s, s.box1(), fence(1, "a"))
		snap, _, err := s.Driver.Caps().Snapshots.Snapshot(t.Context(), v, fence(1, "a"))
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		other := boundVolume(t, s, s.box2(), fence(1, "a"))
		if other == v {
			t.Fatal("two sandboxes share a create-time volume")
		}
		_, err = s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box2(), Fence: fence(1, "a"), From: snap})
		wantErr(t, "EnsureVolume(From) over a create-time volume", err, sandbox.ErrExistingMismatch)
	}},
	{name: "a snapshot pin refuses a volume that was replaced", needs: snapshots, run: func(t *testing.T, s Subject) {
		v := boundVolume(t, s, s.box1(), fence(1, "a"))
		_, pin, err := s.Driver.Caps().Snapshots.Snapshot(t.Context(), v, fence(1, "a"))
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		if err := s.Driver.DeleteVolume(t.Context(), v, fence(1, "a")); err != nil {
			t.Fatalf("DeleteVolume: %v", err)
		}
		volume(t, s.Driver, s.box1(), fence(1, "a"))
		wantErr(t, "DeletePinned", s.Driver.DeletePinned(t.Context(), pin, fence(1, "a")), sandbox.ErrFenced)
	}},
	{name: "a snapshot of another site is refused", needs: snapshots, run: func(t *testing.T, s Subject) {
		v := boundVolume(t, s, s.box1(), fence(1, "a"))
		snap, _, err := s.Driver.Caps().Snapshots.Snapshot(t.Context(), v, fence(1, "a"))
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		foreign := sandbox.NewSnapshot("other-"+site, snap.Ref())
		if err := s.Driver.Caps().Snapshots.DeleteSnapshot(t.Context(), foreign, fence(1, "a")); err == nil {
			t.Fatal("DeleteSnapshot accepted another site's snapshot")
		}
		if _, err := s.Driver.Caps().Snapshots.SnapshotSize(t.Context(), foreign); err == nil {
			t.Fatal("SnapshotSize accepted another site's snapshot")
		}
		if _, err := s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box2(), Fence: fence(1, "a"), From: foreign}); err == nil {
			t.Fatal("EnsureVolume restored another site's snapshot")
		}
		if got := objects(t, s.Driver, sandbox.KindSnapshot, s.box1()); len(got) != 1 {
			t.Fatalf("%d snapshots remain, want 1", len(got))
		}
	}},
	{name: "a restore returns a creation pin that deletes the restored volume", needs: snapshots, run: func(t *testing.T, s Subject) {
		v := boundVolume(t, s, s.box1(), fence(1, "a"))
		snap, _, err := s.Driver.Caps().Snapshots.Snapshot(t.Context(), v, fence(1, "a"))
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		restored, err := s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box2(), Fence: fence(1, "a"), From: snap})
		if err != nil {
			t.Fatalf("EnsureVolume(From): %v", err)
		}
		if restored.Pin == nil || restored.Pin.Volume != restored.Volume {
			t.Fatalf("restoring EnsureVolume pin = %+v, want one for %v", restored.Pin, restored.Volume)
		}
		if err := s.Driver.DeletePinned(t.Context(), *restored.Pin, fence(1, "a")); err != nil {
			t.Fatalf("DeletePinned: %v", err)
		}
		if got := objects(t, s.Driver, sandbox.KindVolume, s.box2()); len(got) != 0 {
			t.Fatalf("%d restored volumes remain", len(got))
		}
	}},
	{name: "restore twice returns the same restored volume", needs: snapshots, run: func(t *testing.T, s Subject) {
		v := boundVolume(t, s, s.box1(), fence(1, "a"))
		snap, _, err := s.Driver.Caps().Snapshots.Snapshot(t.Context(), v, fence(1, "a"))
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		sp := sandbox.VolumeSpec{Box: s.box2(), Fence: fence(1, "a"), From: snap}
		first, err := s.Driver.EnsureVolume(t.Context(), sp)
		again, err2 := s.Driver.EnsureVolume(t.Context(), sp)
		if err != nil || err2 != nil || first.Volume != again.Volume || first.Volume == v {
			t.Fatalf("restore = %v, %v then %v, %v; want one new volume", first, err, again, err2)
		}
	}},
}
