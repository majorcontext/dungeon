package kube

import (
	"context"
	"testing"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/sandbox"
)

func TestClaimedReentryKeepsTheReplicaImage(t *testing.T) {
	d := &Driver{}
	replica := cluster.GoldenPoolReplica{SandboxName: "pool-sb", Image: "boxes-dev@sha256:abc"}
	created, err := d.claimed(context.Background(), sandbox.Spec{}, "pool", replica, false, cluster.ErrGoldenPoolOwnReentry)
	if err == nil || created.Image != replica.Image {
		t.Fatalf("created.Image = %q, err = %v; want %q with the re-entry error", created.Image, err, replica.Image)
	}
}
