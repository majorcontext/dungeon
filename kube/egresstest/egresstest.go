// Package egresstest is the conformance suite of kube.EgressProvider.
package egresstest

import (
	"errors"
	"testing"

	"github.com/majorcontext/dungeon/kube"
	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/sandbox"
)

// Subject is a fresh provider with no companion.
type Subject struct{ Provider kube.EgressProvider }

const (
	boxA = "box_01h455vb4pex5vsknk084sn02q"
	boxB = "box_01h455vb4pex5vsknk084sn02r"
)

func fence(epoch uint64, token string) sandbox.Fence {
	return sandbox.Fence{Epoch: epoch, Token: token}
}

// Run runs the suite; newSubject returns a fresh Subject for each case.
func Run(t *testing.T, newSubject func(t *testing.T) Subject) {
	cases := map[string]func(*testing.T, kube.EgressProvider){
		"ensure":  ensure,
		"delete":  deleteCompanion,
		"fenced":  fenced,
		"list":    list,
		"env":     envIgnored,
		"missing": missing,
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) { c(t, newSubject(t).Provider) })
	}
}

func ensure(t *testing.T, p kube.EgressProvider) {
	ctx := t.Context()
	if ready, err := p.GatekeeperReady(ctx, boxA, sandbox.CompanionDefault); err != nil || ready {
		t.Fatalf("ready before ensure = %v, %v; want false", ready, err)
	}
	a, err := p.EnsureGatekeeper(ctx, boxA, nil, fence(1, "a"))
	if err != nil || a == "" {
		t.Fatalf("ensure = %q, %v; want an address", a, err)
	}
	if again, err := p.EnsureGatekeeper(ctx, boxA, nil, fence(1, "a")); err != nil || again != a {
		t.Fatalf("second ensure = %q, %v; want %q", again, err, a)
	}
	if ready, err := p.GatekeeperReady(ctx, boxA, sandbox.CompanionDefault); err != nil || !ready {
		t.Fatalf("ready after ensure = %v, %v; want true", ready, err)
	}
	if ready, err := p.GatekeeperReady(ctx, boxB, sandbox.CompanionDefault); err != nil || ready {
		t.Fatalf("ready of another box = %v, %v; want false", ready, err)
	}
}

func deleteCompanion(t *testing.T, p kube.EgressProvider) {
	ctx := t.Context()
	if _, err := p.EnsureGatekeeper(ctx, boxA, nil, fence(1, "a")); err != nil {
		t.Fatal(err)
	}
	if err := p.DeleteGatekeeper(ctx, boxA, fence(1, "a")); err != nil {
		t.Fatalf("delete = %v", err)
	}
	if ready, err := p.GatekeeperReady(ctx, boxA, sandbox.CompanionDefault); err != nil || ready {
		t.Fatalf("ready after delete = %v, %v; want false", ready, err)
	}
}

func missing(t *testing.T, p kube.EgressProvider) {
	if err := p.DeleteGatekeeper(t.Context(), boxA, fence(1, "a")); err != nil {
		t.Fatalf("delete of a missing companion = %v; want nil", err)
	}
}

func fenced(t *testing.T, p kube.EgressProvider) {
	ctx := t.Context()
	if _, err := p.EnsureGatekeeper(ctx, boxA, nil, fence(2, "b")); err != nil {
		t.Fatal(err)
	}
	if _, err := p.EnsureGatekeeper(ctx, boxA, nil, fence(1, "a")); !errors.Is(err, sandbox.ErrFenced) {
		t.Fatalf("ensure of an earlier claim = %v; want ErrFenced", err)
	}
	if err := p.DeleteGatekeeper(ctx, boxA, fence(1, "a")); !errors.Is(err, sandbox.ErrFenced) {
		t.Fatalf("delete of an earlier claim = %v; want ErrFenced", err)
	}
	if err := p.DeleteGatekeeper(ctx, boxA, fence(3, "c")); err != nil {
		t.Fatalf("delete of a later claim = %v; want nil", err)
	}
}

func list(t *testing.T, p kube.EgressProvider) {
	ctx := t.Context()
	for _, in := range []struct {
		box string
		f   sandbox.Fence
	}{{boxB, fence(5, "x")}, {boxA, fence(4, "y")}} {
		if _, err := p.EnsureGatekeeper(ctx, in.box, nil, in.f); err != nil {
			t.Fatal(err)
		}
	}
	got, err := p.ListGatekeeperClaims(ctx)
	want := []cluster.GatekeeperClaim{{BoxID: boxA, Fence: fence(4, "y")}, {BoxID: boxB, Fence: fence(5, "x")}}
	if err != nil || len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("list = %+v, %v; want %+v sorted by box", got, err, want)
	}
}

func envIgnored(t *testing.T, p kube.EgressProvider) {
	if _, err := p.EnsureGatekeeper(t.Context(), boxA, map[string]string{"UNKNOWN_SETTING": "x"}, fence(1, "a")); err != nil {
		t.Fatalf("ensure with an env key that no template names = %v; want nil", err)
	}
}
