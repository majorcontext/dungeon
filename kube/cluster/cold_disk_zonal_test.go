package cluster

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/majorcontext/dungeon/sandbox"
)

const zonalHandlePrefix = "projects/p/zones/us-east4-c/disks/"

func zonalFixture(t *testing.T) (*Client, *fakeCompute) {
	t.Helper()
	c, fc := coldFixture(t, newFakeCompute())
	class := &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "zonal"}, Parameters: map[string]string{"type": "hyperdisk-balanced"}}
	if _, err := c.kubeClient.StorageV1().StorageClasses().Create(context.Background(), class, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	c.DiskStorageClass, c.DiskZones, c.Region = "zonal", []string{"us-east4-a", "us-east4-b", "us-east4-c"}, "us-east4"
	fc.snaps[coldSnapName] = ComputeSnapshot{ID: 7, Name: coldSnapName, Status: "READY", StorageBytes: 1, Created: time.Now()}
	return c, fc
}

func zonalRestoreSpec() ColdRestoreSpec {
	return ColdRestoreSpec{BoxID: coldBox, Snapshot: coldSnapName, PVCName: "box-1", SizeGiB: 20, Timeout: time.Minute,
		Fence: sandbox.Fence{Epoch: 3, Token: "restore-token"}}
}

func TestRestoreBoxDisk_ZonalClassBuildsOneZoneDiskPVAndBoundPVC(t *testing.T) {
	c, fc := zonalFixture(t)
	if _, err := c.RestoreBoxDisk(context.Background(), zonalRestoreSpec()); err != nil {
		t.Fatal(err)
	}
	disk := fc.disks[coldDiskName]
	pv, err := c.kubeClient.CoreV1().PersistentVolumes().Get(context.Background(), coldDiskName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	terms := pv.Spec.NodeAffinity.Required.NodeSelectorTerms
	if !slices.Contains(c.DiskZones, disk.Zone) || len(terms) != 1 ||
		!slices.Equal(terms[0].MatchExpressions[0].Values, []string{disk.Zone}) ||
		pv.Spec.CSI.VolumeHandle != "projects/p/zones/"+disk.Zone+"/disks/"+coldDiskName {
		t.Errorf("disk = %+v, pv = %+v; want one zonal disk in a configured zone and a PV pinned to it", disk, pv.Spec)
	}
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "box-1", metav1.GetOptions{})
	if err != nil || pvc.Spec.VolumeName != coldDiskName || pvc.Spec.Resources.Requests.Storage().Value() != 20<<30 {
		t.Errorf("pvc = %+v, err = %v", pvc, err)
	}
}

func TestRestoreBoxDisk_ZonalRetryReusesTheExistingDisksZone(t *testing.T) {
	c, fc := zonalFixture(t)
	fc.disks[coldDiskName] = ComputeDisk{Status: "READY", SourceSnapshot: coldSnapName, Zone: "us-east4-c", Handle: zonalHandlePrefix + coldDiskName}
	if _, err := c.RestoreBoxDisk(context.Background(), zonalRestoreSpec()); err != nil {
		t.Fatal(err)
	}
	pv, _ := c.kubeClient.CoreV1().PersistentVolumes().Get(context.Background(), coldDiskName, metav1.GetOptions{})
	if len(fc.inserted) != 0 || pv.Spec.NodeAffinity.Required.NodeSelectorTerms[0].MatchExpressions[0].Values[0] != "us-east4-c" {
		t.Errorf("inserts = %v, pv = %+v; want no insert and a PV pinned to us-east4-c", fc.inserted, pv.Spec)
	}
}

func TestSnapshotBoxDisk_ZonalClassNeedsConfiguredZones(t *testing.T) {
	for name, zones := range map[string][]string{"zones configured": {"us-east4-a"}, "no zones": nil} {
		c, fc := zonalFixture(t)
		c.DiskZones = zones
		_, _, err := c.SnapshotBoxDiskFenced(context.Background(), coldBox, "bx", "live", "", sandbox.Fence{Token: "tok"}, time.Minute)
		if (zones == nil) != errors.Is(err, ErrColdRestoreUnsupported) || (zones != nil && err != nil) || (len(fc.inserted) == 1) != (zones != nil) {
			t.Errorf("%s: err = %v, inserts = %v", name, err, fc.inserted)
		}
	}
}

func TestColdDisks_ZonalDiskIsListedAndReclaimed(t *testing.T) {
	c, fc := zonalFixture(t)
	fc.disks[coldDiskName] = ComputeDisk{SourceSnapshot: coldSnapName, Zone: "us-east4-c", Handle: zonalHandlePrefix + coldDiskName}
	fc.disks["cold-box-other-1"] = ComputeDisk{Handle: "projects/p/zones/us-east1-b/disks/cold-box-other-1"}
	got, err := c.ListColdDisks(context.Background(), "")
	if err != nil || len(got) != 1 || got[0].Name != coldDiskName {
		t.Fatalf("ListColdDisks = %+v, %v; want only this region's zonal disk", got, err)
	}
	if err := c.DeleteColdDisk(context.Background(), coldDiskName); err != nil || !slices.Equal(fc.deleted, []string{"us-east4-c/" + coldDiskName}) {
		t.Errorf("err = %v, deleted = %v; want the zonal disk deleted in us-east4-c", err, fc.deleted)
	}
}

func TestFillRestoreFromClass_AvoidsZones(t *testing.T) {
	c, _ := zonalFixture(t)
	got, err := c.fillRestoreFromClass(context.Background(), c.Compute, ColdRestoreSpec{BoxID: coldBox, AvoidZones: []string{"us-east4-a", "us-east4-b"}})
	if err != nil || !slices.Equal(got.Zones, []string{"us-east4-c"}) {
		t.Errorf("zones = %v, %v; want only us-east4-c", got.Zones, err)
	}
	if _, err := c.fillRestoreFromClass(context.Background(), c.Compute, ColdRestoreSpec{BoxID: coldBox, AvoidZones: c.DiskZones}); !errors.Is(err, ErrColdRestoreUnsupported) {
		t.Errorf("err = %v, want ErrColdRestoreUnsupported when every zone is avoided", err)
	}
}

func relocationFixture(t *testing.T, lastAttach time.Time) (*Client, *fakeCompute) {
	t.Helper()
	c, fc := zonalFixture(t)
	if _, err := c.RestoreBoxDisk(context.Background(), zonalRestoreSpec()); err != nil {
		t.Fatal(err)
	}
	disk := fc.disks[coldDiskName]
	disk.Status, disk.LastAttach = "READY", lastAttach
	fc.disks[coldDiskName] = disk
	return c, fc
}

func TestUnattachedRestore_AcceptsOnlyAnUnattachedColdDiskWithAnotherZone(t *testing.T) {
	for name, tc := range map[string]struct {
		attached time.Time
		zones    []string
		held     bool
		inUse    bool
		old      bool
		want     bool
	}{
		"never attached":                   {zones: []string{"us-east4-a", "us-east4-b", "us-east4-c"}, want: true},
		"attached once":                    {attached: time.Now(), zones: []string{"us-east4-a", "us-east4-b", "us-east4-c"}},
		"a node holds the pvc":             {held: true, zones: []string{"us-east4-a", "us-east4-b", "us-east4-c"}},
		"no other zone remains":            {zones: []string{"us-east4-a"}},
		"a user is attached":               {zones: []string{"us-east4-a", "us-east4-b", "us-east4-c"}, inUse: true},
		"snapshot near the cold retention": {zones: []string{"us-east4-a", "us-east4-b", "us-east4-c"}, old: true},
	} {
		c, fc := relocationFixture(t, tc.attached)
		old := fc.disks[coldDiskName].Zone
		c.DiskZones = tc.zones
		if tc.inUse {
			d := fc.disks[coldDiskName]
			d.InUse = true
			fc.disks[coldDiskName] = d
		}
		if tc.old {
			s := fc.snaps[coldSnapName]
			s.Created = time.Now().Add(-30 * 24 * time.Hour)
			fc.snaps[coldSnapName] = s
		}
		if tc.zones[0] != old && len(tc.zones) == 1 {
			c.DiskZones = []string{old}
		}
		if tc.held {
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: testNamespace}, Spec: corev1.PodSpec{NodeName: "n1",
				Volumes: []corev1.Volume{{VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "box-1"}}}}}}
			if _, err := c.kubeClient.CoreV1().Pods(testNamespace).Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		got, err := c.UnattachedRestore(context.Background(), "box-1", "", []string{"us-east4-b"})
		if tc.want != (err == nil) || (!tc.want && !errors.Is(err, ErrNotRelocatable)) || (tc.want && (got.Snapshot != coldSnapName || !slices.Contains(got.Avoid, old))) {
			t.Errorf("%s: got %+v, %v", name, got, err)
		}
	}
}

func TestUnattachedSource_NeedsNoOtherZoneButTheSameProofs(t *testing.T) {
	for name, tc := range map[string]struct {
		attached time.Time
		want     bool
	}{"never attached on a one-zone class": {want: true}, "attached once": {attached: time.Now()}} {
		c, fc := relocationFixture(t, tc.attached)
		c.DiskZones = []string{fc.disks[coldDiskName].Zone}
		got, err := c.UnattachedSource(context.Background(), "box-1")
		if tc.want != (err == nil) || (tc.want && got != coldSnapName) || (!tc.want && !errors.Is(err, ErrNotRelocatable)) {
			t.Errorf("%s: got %q, %v", name, got, err)
		}
	}
}

func TestZoneWithRoom_NoZoneOnlyWhenEveryZoneIsExcluded(t *testing.T) {
	for name, tc := range map[string]struct {
		extra                         int
		hints                         bool
		roomIn                        int
		wantNoZone, wantOK, exhausted bool
	}{
		"an unexcluded zone with no node can still scale up": {extra: 1, roomIn: -1},
		"every other zone is a hint":                         {extra: 1, hints: true, roomIn: -1, wantNoZone: true},
		"a hinted zone with room is the last resort":         {extra: 1, hints: true, roomIn: 0, wantOK: true, exhausted: true},
		"an empty unexcluded zone keeps the hinted fallback": {extra: 2, hints: true, roomIn: 0, wantOK: true},
	} {
		c, fc := relocationFixture(t, time.Time{})
		old := fc.disks[coldDiskName].Zone
		zones, hints := []string{old}, []string(nil)
		for _, z := range []string{"us-east4-a", "us-east4-b", "us-east4-c"} {
			if z != old && len(zones) <= tc.extra {
				zones = append(zones, z)
			}
		}
		c.DiskZones = zones
		if tc.hints {
			hints = zones[1:2]
		}
		if tc.roomIn >= 0 {
			labels := map[string]string{archNodeSelectorKey: ArchAmd64}
			labels[corev1.LabelTopologyZone] = zones[1]
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n", Labels: labels},
				Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}}
			if _, err := c.kubeClient.CoreV1().Nodes().Create(context.Background(), node, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		avoid, exhausted, err := c.ZoneWithRoom(context.Background(), "box-1", "", "small", hints)
		if (err == nil) != tc.wantOK || errors.Is(err, ErrNoZone) != tc.wantNoZone || (err != nil && !errors.Is(err, ErrNotRelocatable)) || exhausted != tc.exhausted || (tc.wantOK && !slices.Contains(avoid, old)) {
			t.Errorf("%s: avoid = %v, exhausted = %v, err = %v", name, avoid, exhausted, err)
		}
	}
}

func TestDeleteUnattachedRestore_DeletesTheVolumeAndTheDisk(t *testing.T) {
	c, fc := relocationFixture(t, time.Time{})
	kube := c.kubeClient.(*kubefake.Clientset)
	kube.PrependReactor("delete", "persistentvolumeclaims", func(ktesting.Action) (bool, runtime.Object, error) {
		_ = kube.Tracker().Delete(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), testNamespace, "box-1")
		_ = kube.Tracker().Delete(corev1.SchemeGroupVersion.WithResource("persistentvolumes"), "", coldDiskName)
		delete(fc.disks, coldDiskName)
		return true, nil, nil
	})
	if err := c.DeleteUnattachedRestore(context.Background(), "box-1", sandbox.Fence{Epoch: 3, Token: "restore-token"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.kubeClient.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "box-1", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("pvc err = %v, want not found", err)
	}
}

func TestClaimWarmDisk_SkipsAPlaceholderOnAnotherClass(t *testing.T) {
	const podName, pvName = "example-warmpool-default-a", "pv-a"
	candidate := WarmDiskCandidate{PodName: podName, NodeName: "node-a", PVCName: podName + "-warmdisk", PVName: pvName}
	pv := claimedBy(newAttachedPV(pvName), candidate.PVCName)
	pv.Spec.StorageClassName = "example-other-class"
	c, _, kube := newTestClient(t, nil, []runtime.Object{newCandidatePVC(candidate.PVCName, pvName, nil), pv})
	ok, err := c.ClaimWarmDisk(context.Background(), candidate, "box_b", "bx-b", "example-hyperdisk-balanced", 50)
	updates := 0
	for _, a := range kube.Actions() {
		if a.Matches("update", "persistentvolumes") {
			updates++
		}
	}
	if err != nil || ok || updates != 0 {
		t.Errorf("ClaimWarmDisk = %v, %v with %d pv updates; want false, nil and none", ok, err, updates)
	}
}
