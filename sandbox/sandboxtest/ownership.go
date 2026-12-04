package sandboxtest

import (
	"testing"
	"time"

	"github.com/majorcontext/dungeon/sandbox"
)

const (
	box1        sandbox.Key = "box_00000000000000000000000001"
	taskName                = "archive-export"
	legacyEpoch             = 1_000_000_000_000_000
)

// ownershipRows are the Classify table. Each row names the distinction that a
// wrong implementation would lose.
type ownershipRow struct {
	name           string
	object, caller sandbox.Fence
	want           sandbox.Ownership
}

// deleteWant lists the rows where a delete differs from Create: an object
// epoch at or below the caller's epoch is actable.
var deleteWant = map[string]sandbox.Ownership{
	"equal epochs are later for Create, actable for a delete": sandbox.OwnedEarlier,
	"no epochs: higher token is later":                        sandbox.OwnedEarlier,
}

var ownershipRows = []ownershipRow{
	{"empty caller token is unprovable", fence(1, "a"), fence(5, ""), sandbox.OwnedUnprovable},
	{"empty caller token beats token equality", fence(0, ""), fence(0, ""), sandbox.OwnedUnprovable},
	{"equal token is self whatever the epochs", fence(1, "a"), fence(2, "a"), sandbox.OwnedSelf},
	{"object without token is earlier", fence(0, ""), fence(1, "b"), sandbox.OwnedEarlier},
	{"lower object epoch is earlier", fence(1, "a"), fence(2, "b"), sandbox.OwnedEarlier},
	{"equal epochs are later for Create, actable for a delete", fence(2, "a"), fence(2, "b"), sandbox.OwnedLater},
	{"higher object epoch is later", fence(3, "a"), fence(2, "b"), sandbox.OwnedLater},
	{"epoch on the caller only is earlier", fence(0, "z"), fence(2, "a"), sandbox.OwnedEarlier},
	{"epoch on the object only is later", fence(2, "a"), fence(0, "z"), sandbox.OwnedLater},
	{"no epochs: lower token is earlier", fence(0, "a"), fence(0, "b"), sandbox.OwnedEarlier},
	{"no epochs: higher token is later", fence(0, "c"), fence(0, "b"), sandbox.OwnedLater},
	{"object epoch at 1e15 reads as none", fence(legacyEpoch, "a"), fence(2, "b"), sandbox.OwnedEarlier},
	{"caller epoch at 1e15 reads as none", fence(1, "a"), fence(legacyEpoch, "b"), sandbox.OwnedLater},
}

func genFence(epoch uint64, token string, gen uint64) sandbox.Fence {
	return sandbox.Fence{Epoch: epoch, Token: token, Gen: gen}
}

var genRows = []struct {
	name                   string
	object, caller         sandbox.Fence
	wantCreate, wantDelete sandbox.Ownership
}{
	{"a lower generation in the same epoch cannot delete", genFence(2, "a", 1), genFence(2, "b", 0), sandbox.OwnedLater, sandbox.OwnedLater},
	{"an equal generation in the same epoch deletes", genFence(2, "a", 1), genFence(2, "b", 1), sandbox.OwnedLater, sandbox.OwnedEarlier},
	{"a higher generation in the same epoch deletes", genFence(2, "a", 1), genFence(2, "b", 2), sandbox.OwnedLater, sandbox.OwnedEarlier},
	{"the same token at a lower generation cannot delete", genFence(2, "a", 1), genFence(2, "a", 0), sandbox.OwnedSelf, sandbox.OwnedLater},
	{"the operator ignores the generation", genFence(2, "a", 1), genFence(2, sandbox.OperatorToken, 0), sandbox.OwnedLater, sandbox.OwnedEarlier},
	{"a higher caller epoch ignores the generation", genFence(2, "a", 5), genFence(3, "b", 0), sandbox.OwnedEarlier, sandbox.OwnedEarlier},
	{"a generation does not pass a higher object epoch", genFence(3, "a", 0), genFence(2, "b", 9), sandbox.OwnedLater, sandbox.OwnedLater},
}

func genCases() []testCase {
	var out []testCase
	for _, row := range genRows {
		out = append(out, testCase{name: "Classify " + row.name, run: func(t *testing.T, _ Subject) {
			if got := sandbox.Classify(row.object, row.caller, sandbox.ForCreate); got != row.wantCreate {
				t.Errorf("Classify(%v, %v, ForCreate) = %d, want %d", row.object, row.caller, got, row.wantCreate)
			}
			if got := sandbox.Classify(row.object, row.caller, sandbox.ForDelete); got != row.wantDelete {
				t.Errorf("Classify(%v, %v, ForDelete) = %d, want %d", row.object, row.caller, got, row.wantDelete)
			}
		}})
	}
	return out
}

// op is one operation that follows Classify.
type op struct {
	name string
	// create is true for Create: earlier is replaced and later fails ErrSuperseded.
	create bool
	needs  func(Subject) bool
	put    func(t *testing.T, s Subject, f sandbox.Fence)
	act    func(t *testing.T, s Subject, f sandbox.Fence) error
	kind   sandbox.Kind
}

var ops = []op{
	{
		name: "Create", create: true, kind: sandbox.KindSandbox,
		put: func(t *testing.T, s Subject, f sandbox.Fence) { putSandbox(t, s, f) },
		act: func(t *testing.T, s Subject, f sandbox.Fence) error {
			_, err := s.Driver.Create(t.Context(), spec(box1, f, sandbox.Volume{}))
			return err
		},
	},
	{
		name: "Delete", kind: sandbox.KindSandbox,
		put: func(t *testing.T, s Subject, f sandbox.Fence) { putSandbox(t, s, f) },
		act: func(t *testing.T, s Subject, f sandbox.Fence) error { return s.Driver.Delete(t.Context(), box1, f) },
	},
	{
		name: "DeleteTask", kind: sandbox.KindTask,
		put: func(t *testing.T, s Subject, f sandbox.Fence) {
			if err := s.Driver.RunTask(t.Context(), taskSpec(f, taskName)); err != nil {
				t.Fatalf("RunTask: %v", err)
			}
		},
		act: func(t *testing.T, s Subject, f sandbox.Fence) error {
			return s.Driver.DeleteTask(t.Context(), box1, taskName, f)
		},
	},
	{
		name: "DeleteEgress", kind: sandbox.KindEgress,
		put: func(t *testing.T, s Subject, f sandbox.Fence) {
			if _, err := s.Driver.EnsureEgress(t.Context(), box1, f, sandbox.EgressSpec{}); err != nil {
				t.Fatalf("EnsureEgress: %v", err)
			}
		},
		act: func(t *testing.T, s Subject, f sandbox.Fence) error {
			return s.Driver.DeleteEgress(t.Context(), box1, f)
		},
	},
	{
		name: "DeleteVolume", kind: sandbox.KindVolume,
		put: func(t *testing.T, s Subject, f sandbox.Fence) { volume(t, s.Driver, box1, f) },
		act: func(t *testing.T, s Subject, f sandbox.Fence) error {
			return s.Driver.DeleteVolume(t.Context(), objects(t, s.Driver, sandbox.KindVolume, box1)[0].Volume, f)
		},
	},
	{
		name: "DeleteSnapshot", kind: sandbox.KindSnapshot, needs: snapshots,
		put: func(t *testing.T, s Subject, f sandbox.Fence) {
			v := boundVolume(t, s, box1, fence(1, "volume"))
			if _, _, err := s.Driver.Caps().Snapshots.Snapshot(t.Context(), v, f); err != nil {
				t.Fatalf("Snapshot: %v", err)
			}
		},
		act: func(t *testing.T, s Subject, f sandbox.Fence) error {
			return s.Driver.Caps().Snapshots.DeleteSnapshot(t.Context(), objects(t, s.Driver, sandbox.KindSnapshot, box1)[0].Snapshot, f)
		},
	},
}

func putSandbox(t *testing.T, s Subject, f sandbox.Fence) {
	t.Helper()
	create(t, s.Driver, box1, f, sandbox.Volume{})
}

func taskSpec(f sandbox.Fence, name string) sandbox.TaskSpec {
	return sandbox.TaskSpec{Box: box1, Name: name, Fence: f, Image: image, Command: []string{"run"}}
}

func (r ownershipRow) forOp(o op) sandbox.Ownership {
	if want, ok := deleteWant[r.name]; ok && !o.create {
		return want
	}
	return r.want
}

func ownershipCases() []testCase {
	var out []testCase
	for _, row := range ownershipRows {
		out = append(out, testCase{
			name: "Classify " + row.name,
			run: func(t *testing.T, _ Subject) {
				for _, mode := range []sandbox.Mode{sandbox.ForCreate, sandbox.ForDelete} {
					want := row.want
					if w, ok := deleteWant[row.name]; ok && mode == sandbox.ForDelete {
						want = w
					}
					if got := sandbox.Classify(row.object, row.caller, mode); got != want {
						t.Fatalf("Classify(%v, %v, %d) = %d, want %d", row.object, row.caller, mode, got, want)
					}
				}
			},
		})
		for _, o := range ops {
			out = append(out, testCase{
				name: o.name + " " + row.name,
				needs: func(s Subject) bool {
					return (o.needs == nil || o.needs(s)) && (row.object.Token != "" || s.Plant != nil)
				},
				run: func(t *testing.T, s Subject) { checkOwned(t, s, o, row.object, row.caller, row.forOp(o)) },
			})
		}
	}
	return out
}

func checkOwned(t *testing.T, s Subject, o op, object, caller sandbox.Fence, want sandbox.Ownership) {
	t.Helper()
	if object.Token == "" {
		s.Plant(sandbox.Object{Kind: o.kind, Box: box1, Name: taskName, Fence: object})
	} else {
		o.put(t, s, object)
	}
	since := phase(t, s.Driver, box1).Since
	if s.Advance != nil {
		s.Advance(time.Second)
	}
	err := o.act(t, s, caller)
	live := objects(t, s.Driver, o.kind, box1)
	acts := want == sandbox.OwnedSelf || want == sandbox.OwnedEarlier
	switch {
	case acts && err != nil:
		t.Fatalf("%s: err = %v, want success", o.name, err)
	case !acts && o.create:
		wantErr(t, o.name, err, sandbox.ErrSuperseded)
	case !acts:
		wantErr(t, o.name, err, sandbox.ErrFenced)
	}
	switch {
	case acts && !o.create:
		if len(live) != 0 {
			t.Fatalf("%s removed nothing: %d objects remain", o.name, len(live))
		}
	case len(live) != 1:
		t.Fatalf("%s: %d live objects, want 1", o.name, len(live))
	case want == sandbox.OwnedEarlier && o.create && live[0].Fence != caller:
		t.Fatalf("Create did not replace the earlier holder: fence %v, want %v", live[0].Fence, caller)
	case (want != sandbox.OwnedEarlier || !o.create) && live[0].Fence != object:
		t.Fatalf("%s changed the object: fence %v, want %v", o.name, live[0].Fence, object)
	case o.kind == sandbox.KindSandbox && want != sandbox.OwnedEarlier && !phase(t, s.Driver, box1).Since.Equal(since):
		t.Fatalf("%s recreated the sandbox it should have left alone", o.name)
	}
}
