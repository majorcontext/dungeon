package sandboxtest

import (
	"testing"

	"github.com/majorcontext/dungeon/sandbox"
)

func raise(t *testing.T, s Subject, f sandbox.Fence) bool {
	t.Helper()
	gone, err := s.Driver.RaiseFence(t.Context(), s.box1(), f)
	if err != nil {
		t.Fatalf("RaiseFence(%v): %v", f, err)
	}
	return gone
}

var generationCases = []testCase{
	{name: "Delete refuses a fence below the raised generation and takes one at it", run: func(t *testing.T, s Subject) {
		create(t, s.Driver, s.box1(), fence(1, "spawn"), sandbox.Volume{})
		if raise(t, s, genFence(1, "recovery", 1)) {
			t.Fatal("RaiseFence reported a live sandbox gone")
		}
		wantErr(t, "Delete with the old generation", s.Driver.Delete(t.Context(), s.box1(), fence(1, "stalled")), sandbox.ErrFenced)
		if got := objects(t, s.Driver, sandbox.KindSandbox, s.box1()); len(got) != 1 {
			t.Fatalf("a refused Delete left %d sandboxes, want 1", len(got))
		}
		if err := s.Driver.Delete(t.Context(), s.box1(), genFence(1, "hibernate", 1)); err != nil {
			t.Fatalf("Delete with the raised generation: %v", err)
		}
		if got := objects(t, s.Driver, sandbox.KindSandbox, s.box1()); len(got) != 0 {
			t.Fatalf("Delete with the raised generation left %d sandboxes", len(got))
		}
	}},
	{name: "RaiseFence never lowers the generation", run: func(t *testing.T, s Subject) {
		create(t, s.Driver, s.box1(), fence(1, "spawn"), sandbox.Volume{})
		raise(t, s, genFence(1, "second", 2))
		raise(t, s, genFence(1, "first", 1))
		wantErr(t, "Delete below the higher generation", s.Driver.Delete(t.Context(), s.box1(), genFence(1, "first", 1)), sandbox.ErrFenced)
	}},
	{name: "RaiseFence reports an absent sandbox gone", run: func(t *testing.T, s Subject) {
		if !raise(t, s, genFence(1, "recovery", 1)) {
			t.Fatal("RaiseFence reported an absent sandbox alive")
		}
	}},
	{name: "RaiseFence reports a terminating sandbox gone", needs: func(s Subject) bool { return s.TerminateSandbox != nil }, run: func(t *testing.T, s Subject) {
		create(t, s.Driver, s.box1(), fence(1, "spawn"), sandbox.Volume{})
		s.TerminateSandbox(s.box1())
		if !raise(t, s, genFence(1, "recovery", 1)) {
			t.Fatal("RaiseFence reported a terminating sandbox alive")
		}
	}},
	{name: "RaiseFence fails on a sandbox of a later epoch", run: func(t *testing.T, s Subject) {
		create(t, s.Driver, s.box1(), fence(2, "later"), sandbox.Volume{})
		_, err := s.Driver.RaiseFence(t.Context(), s.box1(), genFence(1, "recovery", 1))
		wantErr(t, "RaiseFence below the epoch", err, sandbox.ErrFenced)
	}},
}
