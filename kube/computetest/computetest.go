// Package computetest is the conformance suite of cluster.ComputeClient.
package computetest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/sandbox/clock"
)

// Subject is a client under test and the disk it can snapshot.
type Subject struct {
	Client cluster.ComputeClient
	// SourceDisk is the handle of an existing disk in Zones[0].
	SourceDisk string
	Region     string
	// Zones lie in Region.
	Zones []string
}

// Run runs the suite; newSubject returns a fresh Subject for each case.
func Run(t *testing.T, newSubject func(t *testing.T) Subject) {
	cases := map[string]func(*testing.T, Subject){
		"names":    names,
		"snapshot": snapshot,
		"disk":     disk,
		"absent":   absent,
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) { c(t, newSubject(t)) })
	}
}

func names(t *testing.T, s Subject) {
	if s.Client.CSIDriver() == "" || s.Client.ZoneTopologyKey() == "" || s.Client.ZoneDiskHandle("z", "d") == "" {
		t.Errorf("driver %q, topology key %q, handle %q; want all non-empty", s.Client.CSIDriver(), s.Client.ZoneTopologyKey(), s.Client.ZoneDiskHandle("z", "d"))
	}
}

func snapshot(t *testing.T, s Subject) {
	ctx := context.Background()
	c := s.Client
	labels := map[string]string{"fence": "7"}
	op, err := c.InsertSnapshot(ctx, "cold-a", s.SourceDisk, s.Region, labels)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.WaitOperation(ctx, op); err != nil {
		t.Fatalf("wait = %v, want the insert operation to complete", err)
	}
	if _, err := c.InsertSnapshot(ctx, "other-b", s.SourceDisk, "", nil); err != nil {
		t.Fatal(err)
	}
	got, err := c.GetSnapshot(ctx, "cold-a")
	if err != nil || got.Name != "cold-a" || got.SourceDisk != s.SourceDisk || got.Status != "READY" || got.Labels["fence"] != "7" {
		t.Errorf("snapshot = %+v, %v; want name, source disk, READY and the fence label", got, err)
	}
	if got.StorageLocation != s.Region {
		t.Errorf("storage location = %q, want the requested location %q", got.StorageLocation, s.Region)
	}
	list, err := c.ListSnapshots(ctx, "cold-")
	if err != nil || len(list) != 1 || list[0].Name != "cold-a" {
		t.Errorf("list = %+v, %v; want only the cold- snapshot", list, err)
	}
	if err := c.DeleteSnapshot(ctx, "cold-a"); err != nil {
		t.Fatal(err)
	}
	gone(t, "deleted snapshot", func() error { _, err := c.GetSnapshot(ctx, "cold-a"); return err })
}

func disk(t *testing.T, s Subject) {
	ctx := context.Background()
	c := s.Client
	zone := s.Zones[0]
	op, err := c.InsertSnapshot(ctx, "cold-a", s.SourceDisk, "us", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.WaitOperation(ctx, op); err != nil {
		t.Fatal(err)
	}
	if err := c.InsertZoneDisk(ctx, "cold-d", cluster.ColdRestoreSpec{Region: s.Region, Snapshot: "cold-a", DiskType: "pd-ssd", SizeGiB: 20, Zones: []string{zone}}); err != nil {
		t.Fatal(err)
	}
	got, err := c.GetDisk(ctx, c.ZoneDiskHandle(zone, "cold-d"))
	if err != nil || got.Name != "cold-d" || got.Zone != zone || got.SourceSnapshot != "cold-a" || got.SizeGiB != 20 {
		t.Errorf("disk = %+v, %v; want name, zone, source snapshot and size", got, err)
	}
	list, err := c.ListZoneDisks(ctx, s.Region, "cold-")
	if err != nil || len(list) != 1 || list[0].Name != "cold-d" {
		t.Fatalf("list = %+v, %v; want only the cold- restore disk", list, err)
	}
	if again, err := c.GetDisk(ctx, list[0].Handle); err != nil || again.Name != "cold-d" {
		t.Errorf("listed handle read %+v, %v; want the same disk", again, err)
	}
	if other, err := c.ListZoneDisks(ctx, "elsewhere", "cold-"); err != nil || len(other) != 0 {
		t.Errorf("other region list = %+v, %v; want none", other, err)
	}
	if err := c.DeleteZoneDisk(ctx, zone, "cold-d"); err != nil {
		t.Fatal(err)
	}
	gone(t, "deleted disk", func() error { _, err := c.GetDisk(ctx, c.ZoneDiskHandle(zone, "cold-d")); return err })
}

func absent(t *testing.T, s Subject) {
	ctx := context.Background()
	c := s.Client
	if _, err := c.GetSnapshot(ctx, "cold-gone"); !errors.Is(err, cluster.ErrComputeNotFound) {
		t.Errorf("absent snapshot error = %v, want ErrComputeNotFound", err)
	}
	if _, err := c.GetDisk(ctx, c.ZoneDiskHandle(s.Zones[0], "cold-gone")); !errors.Is(err, cluster.ErrComputeNotFound) {
		t.Errorf("absent disk error = %v, want ErrComputeNotFound", err)
	}
	if err := c.DeleteZoneDisk(ctx, s.Zones[0], "cold-gone"); !errors.Is(err, cluster.ErrComputeNotFound) {
		t.Errorf("absent disk delete error = %v, want ErrComputeNotFound", err)
	}
}

// gone waits for read to report ErrComputeNotFound; a provider may finish a delete after it returns.
func gone(t *testing.T, what string, read func() error) {
	t.Helper()
	var err error
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		if err = read(); errors.Is(err, cluster.ErrComputeNotFound) {
			return
		}
		if clock.Wait(ctx, clock.Real(), 10*time.Millisecond) != nil {
			break
		}
	}
	t.Errorf("%s read error = %v after 5s, want ErrComputeNotFound", what, err)
}
