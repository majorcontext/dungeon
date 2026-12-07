package kube

import (
	"context"
	"log/slog"
	"testing"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/kube/kubetest"
	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/vocab"
)

func TestClaimedReentryKeepsTheReplicaImage(t *testing.T) {
	d := &Driver{}
	replica := cluster.GoldenPoolReplica{SandboxName: "pool-sb", Image: "example-dev@sha256:abc"}
	created, err := d.claimed(context.Background(), sandbox.Spec{}, "pool", replica, false, cluster.ErrGoldenPoolOwnReentry)
	if err == nil || created.Image != replica.Image {
		t.Fatalf("created.Image = %q, err = %v; want %q with the re-entry error", created.Image, err, replica.Image)
	}
}

func TestCreate_ACompanionOnlySpecNeverAdoptsAPooledReplica(t *testing.T) {
	var reasons []string
	pool := func(context.Context, string, vocab.SizeClass) (string, bool, error) {
		t.Error("the adoption resolved a pool")
		return "pool", true, nil
	}
	d := &Driver{Client: kubetest.New(t).Client, Site: "s", GoldenPoolTemplateFor: pool, JJPoolFor: pool,
		GoldenFallback: func(_ context.Context, _ *slog.Logger, f sandbox.GoldenFallback) { reasons = append(reasons, f.Reason) }}

	created, err := d.Create(t.Context(), sandbox.Spec{Box: "box_01h455vb4pex5vsknk084sn02q", Adopt: true, CompanionOnly: "model-only"})

	if err != nil || created.Adopted || len(reasons) != 1 || reasons[0] != goldenMissCompanionOnly {
		t.Fatalf("Create = %+v, %v, misses %v; want a %q miss", created, err, reasons, goldenMissCompanionOnly)
	}
}
