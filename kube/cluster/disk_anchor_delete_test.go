package cluster

import (
	"context"
	"testing"
)

func TestListColdSnapshots_NamesTheBoundPVCThatTheSnapshotWasTakenFrom(t *testing.T) {
	for _, tc := range []struct {
		name       string
		snap       ComputeSnapshot
		wantSource string
	}{
		{"snapshot of the bound volume", ComputeSnapshot{Status: "READY", StorageBytes: 1, SourceDisk: coldSourceDisk}, "bx"},
		{"snapshot of another volume", ComputeSnapshot{Status: "READY", StorageBytes: 1, SourceDisk: "other"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc := newFakeCompute()
			fc.snaps[coldPrefix+"snap"] = tc.snap
			c, _ := coldFixture(t, fc)
			got, err := c.ListColdSnapshots(context.Background())
			if err != nil || len(got) != 1 || got[0].Source != tc.wantSource || !got[0].Ready || got[0].Bytes != 1 {
				t.Fatalf("ListColdSnapshots = %+v, %v; want a ready one-byte snapshot of %q", got, err, tc.wantSource)
			}
		})
	}
}
