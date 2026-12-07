package kube

import (
	"strings"
	"testing"

	"github.com/majorcontext/dungeon/kube/kubetest"
	"github.com/majorcontext/dungeon/sandbox"
)

type stubPoolWorkspaces struct{ sandbox.PoolWorkspaces }

func TestDisklessDataCSIDriverReachesOnlyDisklessSpecs(t *testing.T) {
	c := kubetest.New(t)
	c.Client.Plain = true
	d := &Driver{Client: c.Client, Site: "s", DisklessDataCSIDriver: "scratch.example.test",
		Workspace: &WorkspaceConfig{CSIDriver: "csi.example.test"}, PoolWorkspaces: stubPoolWorkspaces{}}
	shape := c.Client.ClassShape("")
	for diskless, want := range map[bool]string{true: "scratch.example.test", false: ""} {
		bs := d.boxSpec(sandbox.Spec{Diskless: diskless}, "bx-a", "", shape, d.PoolPlacement)
		if bs.DataCSIDriver != want || (bs.DataSizeLimitMiB == DisklessDataLimitMiB) != diskless {
			t.Errorf("diskless %v: driver %q, limit %d; want %q", diskless, bs.DataCSIDriver, bs.DataSizeLimitMiB, want)
		}
	}
	gs, err := driverPools{d}.goldenSpecOf(sandbox.GoldenTarget{Name: "p", Replicas: 1, JJ: &sandbox.JJPool{Repo: "forge:a/b", Commit: strings.Repeat("a", 40)}})
	if err != nil || gs.DataCSIDriver != "scratch.example.test" || gs.DataSizeLimitMiB != DisklessDataLimitMiB {
		t.Errorf("jj pool spec: driver %q, limit %d, %v; want the scratch driver at %d MiB", gs.DataCSIDriver, gs.DataSizeLimitMiB, err, DisklessDataLimitMiB)
	}
}
