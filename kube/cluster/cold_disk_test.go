package cluster

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/vocab"
)

const (
	coldSourceDisk = "projects/p/regions/us-central1/disks/pvc-abc"
	coldBox        = "box_01h455vb4pex5vsknk084sn02q"
	coldSnapPath   = "projects/p/global/snapshots/"
	coldSnapName   = "cold-box-01h455vb4pex5vsknk084sn02q-42"
	coldDiskName   = "cold-box-01h455vb4pex5vsknk084sn02q-7"
)

func stampPVCUIDs(kube *kubefake.Clientset) {
	kube.PrependReactor("create", "persistentvolumeclaims", func(a ktesting.Action) (bool, runtime.Object, error) {
		pvc := a.(ktesting.CreateAction).GetObject().(*corev1.PersistentVolumeClaim)
		pvc.UID = types.UID("uid-" + pvc.Name)
		return false, nil, nil
	})
}

func coldFixture(t *testing.T, fc *fakeCompute) (*Client, *fakeCompute) {
	t.Helper()
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "bx", Namespace: testNamespace, UID: "live", ResourceVersion: "5"},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-bx"},
	}
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-bx"},
		Spec: corev1.PersistentVolumeSpec{PersistentVolumeSource: corev1.PersistentVolumeSource{
			CSI: &corev1.CSIPersistentVolumeSource{Driver: "pd.csi.storage.gke.io", VolumeHandle: coldSourceDisk}}},
	}
	class := &storagev1.StorageClass{
		TypeMeta:   metav1.TypeMeta{Kind: "StorageClass"},
		ObjectMeta: metav1.ObjectMeta{Name: "box"},
		Parameters: map[string]string{"type": "hyperdisk-balanced"},
		AllowedTopologies: []corev1.TopologySelectorTerm{{MatchLabelExpressions: []corev1.TopologySelectorLabelRequirement{
			{Key: "topology.gke.io/zone", Values: []string{"us-central1-a", "us-central1-b"}}}}},
	}
	c, _, kube := newTestClient(t, nil, []runtime.Object{pvc, pv, class, &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "untyped"}}})
	stampPVCUIDs(kube)
	c.Compute, c.DiskStorageClass = fc, "box"
	return c, fc
}

func TestSnapshotBoxDisk_ResolvesHandleAndReturnsRef(t *testing.T) {
	c, fc := coldFixture(t, newFakeCompute())
	c.ComputeRegion = "us-east4"
	ref, pin, err := c.SnapshotBoxDiskFenced(context.Background(), coldBox, "bx", "live", "", sandbox.Fence{Token: "tok"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if s := fc.snaps[tokSnapName(t, "tok")]; s.SourceDisk != coldSourceDisk {
		t.Errorf("sourceDisk = %q, want %q", s.SourceDisk, coldSourceDisk)
	}
	if s := fc.snaps[tokSnapName(t, "tok")]; s.StorageLocation != "us-east4" {
		t.Errorf("storage location = %q, want the compute region us-east4", s.StorageLocation)
	}
	if ref != tokSnapName(t, "tok") || pin.Condition() != "s:live/5" {
		t.Errorf("result = %q pinned at %q, want %q pinned at uid live and resourceVersion 5", ref, pin.Condition(), tokSnapName(t, "tok"))
	}
}

func TestSnapshotBoxDisk_ZeroByteSnapshotRelocates(t *testing.T) {
	c, fc := coldFixture(t, newFakeCompute())
	fc.bytes = 0
	ctx := context.Background()
	ref, pin, err := c.SnapshotBoxDiskFenced(ctx, coldBox, "bx", "live", "5", sandbox.Fence{Token: "tok"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.DeletePinned(ctx, pin, sandbox.Fence{}); err != nil {
		t.Fatal(err)
	}
	spec := restoreSpec()
	spec.Snapshot, spec.PVCName = ref, "bx"
	if _, err := c.RestoreBoxDisk(ctx, spec); err != nil {
		t.Fatal(err)
	}
	if disk := fc.disks[coldDiskName]; disk.SourceSnapshot != ref {
		t.Fatalf("restored disk source = %q, want %q", disk.SourceSnapshot, ref)
	}
}

func TestSnapshotBoxDisk_NeverReadyStopsAtDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fc := newFakeCompute()
		fc.status = "CREATING"
		c, _ := coldFixture(t, fc)
		start := time.Now()
		_, _, err := c.SnapshotBoxDiskFenced(context.Background(), coldBox, "bx", "live", "", sandbox.Fence{Token: "tok"}, 5*time.Second)
		if !errors.Is(err, ErrSnapshotNotReady) {
			t.Fatalf("error = %v, want ErrSnapshotNotReady", err)
		}
		if elapsed := time.Since(start); elapsed != 5*time.Second {
			t.Errorf("wait took %v, want exactly 5s", elapsed)
		}
	})
}

func TestSnapshotBoxDisk_Outcomes(t *testing.T) {
	existing := func(source string) func(*fakeCompute) {
		return func(f *fakeCompute) {
			name := tokSnapName(t, "tok")
			f.snaps[name] = ComputeSnapshot{Name: name, SourceDisk: source, Status: "READY", StorageBytes: 1}
		}
	}
	for name, tc := range map[string]struct {
		uid         types.UID
		setup       func(*fakeCompute)
		wantErr     error
		anyErr      bool
		wantInserts int
	}{
		"same source reused":       {uid: "live", setup: existing(coldSourceDisk)},
		"other source":             {uid: "live", setup: existing("projects/p/regions/r/disks/other"), wantErr: ErrExistingMismatch},
		"failed snapshot":          {uid: "live", setup: func(f *fakeCompute) { f.status = "FAILED" }, wantInserts: 1, anyErr: true},
		"source pvc was recreated": {uid: "old", wantErr: ErrExistingMismatch},
	} {
		c, fc := coldFixture(t, newFakeCompute())
		if tc.setup != nil {
			tc.setup(fc)
		}
		_, _, err := c.SnapshotBoxDiskFenced(context.Background(), coldBox, "bx", tc.uid, "", sandbox.Fence{Token: "tok"}, time.Minute)
		if (tc.wantErr != nil && !errors.Is(err, tc.wantErr)) || (tc.wantErr == nil && (err != nil) != tc.anyErr) {
			t.Errorf("%s: error = %v", name, err)
		}
		if len(fc.inserted) != tc.wantInserts {
			t.Errorf("%s: inserts = %v, want %d", name, fc.inserted, tc.wantInserts)
		}
	}
}

func TestSnapshotBoxDisk_NewHibernateOfSurvivingDiskMakesNewSnapshot(t *testing.T) {
	c, fc := coldFixture(t, newFakeCompute())
	old := tokSnapName(t, "earlier")
	fc.snaps[old] = ComputeSnapshot{Name: old, SourceDisk: coldSourceDisk, Status: "READY", StorageBytes: 1}
	ref, _, err := c.SnapshotBoxDiskFenced(context.Background(), coldBox, "bx", "live", "", sandbox.Fence{Token: "later"}, time.Minute)
	if err != nil || ref == old || len(fc.inserted) != 1 || fc.inserted[0] != ref {
		t.Fatalf("ref = %q, err = %v, inserts = %v; want a new snapshot, not %q", ref, err, fc.inserted, old)
	}
}

func TestSnapshotBoxDisk_ClassWithoutZonePairIsUnrestorable(t *testing.T) {
	c, fc := coldFixture(t, newFakeCompute())
	class, _ := c.kubeClient.StorageV1().StorageClasses().Get(context.Background(), c.DiskStorageClass, metav1.GetOptions{})
	class.AllowedTopologies = nil
	if _, err := c.kubeClient.StorageV1().StorageClasses().Update(context.Background(), class, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	_, _, err := c.SnapshotBoxDiskFenced(context.Background(), coldBox, "bx", "live", "", sandbox.Fence{Token: "tok"}, time.Minute)
	if !errors.Is(err, ErrColdRestoreUnsupported) || len(fc.inserted) != 0 {
		t.Fatalf("err = %v, inserts = %v; want ErrColdRestoreUnsupported and no snapshot", err, fc.inserted)
	}
}

func tokSnapName(t *testing.T, token string) string {
	t.Helper()
	name, err := coldObjectName(coldBox, tokenSnapshotID(token))
	if err != nil {
		t.Fatal(err)
	}
	return name
}

func restoreSpec() ColdRestoreSpec {
	return ColdRestoreSpec{BoxID: coldBox, Snapshot: coldSnapName, PVCName: "box-1", Region: "us-east4",
		Zones: []string{"us-east4-a"}, SizeGiB: 20, DiskType: "hyperdisk-balanced",
		StorageClass: "box", Timeout: time.Minute, Fence: sandbox.Fence{Epoch: 3, Token: "restore-token"}}
}

func TestRestoreBoxDisk_BuildsDiskPVAndBoundPVC(t *testing.T) {
	c, fc := coldFixture(t, newFakeCompute())
	fc.snaps[coldSnapName] = ComputeSnapshot{ID: 7, Name: coldSnapName, Status: "READY", StorageBytes: 1}
	ctx := context.Background()
	if _, err := c.RestoreBoxDisk(ctx, restoreSpec()); err != nil {
		t.Fatal(err)
	}
	if d := fc.disks[coldDiskName]; d.SourceSnapshot != coldSnapName {
		t.Errorf("disk = %+v", d)
	}
	pv, err := c.kubeClient.CoreV1().PersistentVolumes().Get(ctx, coldDiskName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var pinned []string
	for _, term := range pv.Spec.NodeAffinity.Required.NodeSelectorTerms {
		for _, r := range term.MatchExpressions {
			pinned = append(pinned, r.Key+"="+strings.Join(r.Values, ","))
		}
	}
	if pv.Spec.CSI.VolumeHandle != "projects/p/zones/us-east4-a/disks/"+coldDiskName ||
		!slices.Equal(pinned, []string{"topology.gke.io/zone=us-east4-a"}) ||
		pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete ||
		pv.Spec.ClaimRef.Name != "box-1" || pv.Spec.ClaimRef.Namespace != testNamespace ||
		pv.Spec.StorageClassName != "box" {
		t.Errorf("pv = %+v", pv.Spec)
	}
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "box-1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if testLabels().diskFence(pvc) != restoreSpec().Fence {
		t.Errorf("restored pvc stamped %+v, want %+v", testLabels().diskFence(pvc), restoreSpec().Fence)
	}
	if pvc.Spec.VolumeName != coldDiskName || pvc.Spec.Resources.Requests.Storage().Value() != 20<<30 || len(pvc.OwnerReferences) != 0 {
		t.Errorf("pvc spec = %+v", pvc.Spec)
	}
}

func restoredDisk(source string) *ComputeDisk {
	return &ComputeDisk{Status: "READY", SourceSnapshot: source, Zone: "us-east4-a", Handle: "projects/p/zones/us-east4-a/disks/" + coldDiskName}
}

func TestRestoreBoxDisk_NeverReadyStopsAtDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, fc := coldFixture(t, newFakeCompute())
		fc.snaps[coldSnapName] = ComputeSnapshot{ID: 7, Name: coldSnapName, Status: "READY", StorageBytes: 1}
		fc.status = "CREATING"
		spec := restoreSpec()
		spec.Timeout = 5 * time.Second
		if _, err := c.RestoreBoxDisk(context.Background(), spec); !errors.Is(err, ErrDiskNotReady) {
			t.Fatalf("error = %v, want ErrDiskNotReady", err)
		}
	})
}

func TestRestoreBoxDisk_ObservesReadyDiskWithinTwoSeconds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, fc := coldFixture(t, newFakeCompute())
		fc.snaps[coldSnapName] = ComputeSnapshot{ID: 7, Name: coldSnapName, Status: "READY", StorageBytes: 1}
		fc.readyAt = time.Now().Add(1500 * time.Millisecond)
		start := time.Now()
		if _, err := c.RestoreBoxDisk(context.Background(), restoreSpec()); err != nil {
			t.Fatal(err)
		}
		if got := time.Since(start); got >= 2*time.Second {
			t.Errorf("disk ready at 1.5s observed after %v, want under 2s", got)
		}
	})
}

func TestRestoreBoxDisk_RecordsOneSpanPerPhase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := spanRecorder(t)
		before := len(rec.Ended())
		c, fc := coldFixture(t, newFakeCompute())
		fc.snaps[coldSnapName] = ComputeSnapshot{ID: 7, Name: coldSnapName, Status: "READY", StorageBytes: 1}
		fc.readyAt = time.Now().Add(1500 * time.Millisecond)
		if _, err := c.RestoreBoxDisk(context.Background(), restoreSpec()); err != nil {
			t.Fatal(err)
		}
		var names []string
		polls := 0
		for _, sp := range rec.Ended()[before:] {
			names = append(names, sp.Name())
			if sp.Name() != "sandbox.restore.disk_wait" {
				continue
			}
			for i, ev := range sp.Events() {
				polls++
				if ev.Name != "sandbox.compute_poll" || len(ev.Attributes) != 2 || ev.Attributes[0].Key != "poll" || ev.Attributes[0].Value.AsInt64() != int64(i+1) || ev.Attributes[1].Key != "status" || ev.Attributes[1].Value.AsString() == "" {
					t.Errorf("event %d = %s %v, want sandbox.compute_poll with poll=%d and a status", i, ev.Name, ev.Attributes, i+1)
				}
			}
		}
		slices.Sort(names)
		want := []string{"sandbox.restore.disk_insert", "sandbox.restore.disk_wait", "sandbox.restore.get_snapshot", "sandbox.restore.pv_create", "sandbox.restore.pvc_create"}
		if !slices.Equal(names, want) {
			t.Errorf("spans = %v, want %v", names, want)
		}
		if polls != fc.diskGets-1 || polls < 3 {
			t.Errorf("disk_wait poll events = %d, GetDisk calls = %d, want one more call than polls (the pre-insert lookup) and at least 3 before ready at 1.5s", polls, fc.diskGets)
		}
	})
}

func TestRestoreBoxDisk_PollsAreBoundedWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, fc := coldFixture(t, newFakeCompute())
		fc.snaps[coldSnapName] = ComputeSnapshot{ID: 7, Name: coldSnapName, Status: "READY", StorageBytes: 1}
		fc.status = "CREATING"
		spec := restoreSpec()
		spec.Timeout = 10 * time.Second
		if _, err := c.RestoreBoxDisk(context.Background(), spec); !errors.Is(err, ErrDiskNotReady) {
			t.Fatalf("error = %v, want ErrDiskNotReady", err)
		}
		if fc.diskGets < 3 || fc.diskGets > 12 {
			t.Errorf("GetDisk calls = %d in a 10s wait, want 3 to 12", fc.diskGets)
		}
	})
}

func TestRestoreBoxDisk_ExistingDiskWithoutAZoneFailsClosed(t *testing.T) {
	c, fc := coldFixture(t, newFakeCompute())
	fc.snaps[coldSnapName] = ComputeSnapshot{ID: 7, Name: coldSnapName, Status: "READY", StorageBytes: 1}
	disk := restoredDisk(coldSnapName)
	disk.Zone = ""
	fc.disks[coldDiskName] = *disk
	if _, err := c.RestoreBoxDisk(context.Background(), restoreSpec()); !errors.Is(err, ErrExistingMismatch) {
		t.Errorf("error = %v, want ErrExistingMismatch", err)
	}
}

func TestRestoreBoxDisk_FailedDiskIsDeletedThenRecreated(t *testing.T) {
	failed := ComputeDisk{Status: "FAILED", SourceSnapshot: coldSnapName, Zone: "us-east4-a", Handle: "projects/p/zones/us-east4-a/disks/" + coldDiskName}
	deleted := []string{"us-east4-a/" + coldDiskName}
	for name, tc := range map[string]struct {
		region      string
		held        bool
		lag         int
		slow        bool
		replaced    bool
		terminating int
		deleted     []string
		wantInserts int
		wantErr     error
		anyErr      bool
		within      time.Duration
	}{
		"deleted and recreated in one attempt":   {deleted: deleted, wantInserts: 1},
		"delete still visible for several polls": {lag: 3, deleted: deleted, wantInserts: 1, within: 2 * time.Second},
		"delete never lands before the deadline": {lag: 1 << 20, deleted: deleted, wantErr: ErrDiskNotReady},
		"unheld PV still terminating":            {terminating: 3, deleted: deleted, wantInserts: 1},
		"slow delete call spends the timeout":    {slow: true, lag: 1, deleted: deleted, wantErr: ErrDiskNotReady},
		"replaced by another attempt is kept":    {replaced: true, wantErr: ErrDiskNotReady},
		"failed disk held by a claim":            {held: true, wantErr: ErrColdDiskBound},
		"failed disk of another region is kept":  {region: "us-west1", anyErr: true},
	} {
		synctest.Test(t, func(t *testing.T) {
			c, fc := coldFixture(t, newFakeCompute())
			c.Region = "us-east4"
			fc.deleteLag = tc.lag
			if tc.slow {
				fc.deleteDelay = restoreSpec().Timeout + time.Second
			}
			fc.snaps[coldSnapName] = ComputeSnapshot{ID: 7, Name: coldSnapName, Status: "READY", StorageBytes: 1}
			fc.disks[coldDiskName] = failed
			if tc.replaced {
				fc.replaceAfterGet = &ComputeDisk{ID: 99, Status: "READY", SourceSnapshot: coldSnapName, Handle: failed.Handle}
			}
			spec := restoreSpec()
			if tc.region != "" {
				spec.Region = tc.region
			}
			if tc.held || tc.terminating > 0 {
				pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: coldDiskName},
					Spec: corev1.PersistentVolumeSpec{PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: "pd.csi.storage.gke.io", VolumeHandle: failed.Handle}}}}
				if tc.held {
					pv.Status.Phase = corev1.VolumeBound
				}
				if _, err := c.kubeClient.CoreV1().PersistentVolumes().Create(context.Background(), pv, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
				if tc.terminating > 0 {
					terminatePVAfterLists(c.kubeClient.(*kubefake.Clientset), pv, tc.terminating)
				}
			}
			start := time.Now()
			_, err := c.RestoreBoxDisk(context.Background(), spec)
			if tc.within > 0 && time.Since(start) >= tc.within {
				t.Errorf("%s: took %v, want under %v", name, time.Since(start), tc.within)
			}
			if (tc.wantErr != nil && !errors.Is(err, tc.wantErr)) || (tc.wantErr == nil && (err != nil) != tc.anyErr) ||
				!slices.Equal(fc.deleted, tc.deleted) || len(fc.inserted) != tc.wantInserts {
				t.Errorf("%s: error = %v, deleted = %v, inserts = %v; want %v, %v, %d", name, err, fc.deleted, fc.inserted, tc.wantErr, tc.deleted, tc.wantInserts)
			}
		})
	}
}

// terminatePVAfterLists makes a delete leave pv Terminating, as a finalizer
// does, until the next n PV lists have run (n is the lists argument).
func terminatePVAfterLists(kube *kubefake.Clientset, pv *corev1.PersistentVolume, lists int) {
	gvr := corev1.SchemeGroupVersion.WithResource("persistentvolumes")
	left := -1
	kube.PrependReactor("delete", "persistentvolumes", func(ktesting.Action) (bool, runtime.Object, error) {
		now := metav1.Now()
		pv.DeletionTimestamp = &now
		left = lists
		return true, nil, kube.Tracker().Update(gvr, pv, "")
	})
	kube.PrependReactor("list", "persistentvolumes", func(ktesting.Action) (bool, runtime.Object, error) {
		if left == 0 {
			_ = kube.Tracker().Delete(gvr, "", pv.Name)
		}
		left--
		return false, nil, nil
	})
}

func TestColdObjectName(t *testing.T) {
	for name, tc := range map[string]struct {
		boxID string
		id    uint64
		want  string
	}{
		"typeid box id":   {coldBox, 42, coldSnapName},
		"widest disk id":  {coldBox, 1<<64 - 1, "cold-box-01h455vb4pex5vsknk084sn02q-18446744073709551615"},
		"box id too long": {coldBox + "0123456789012345678901234567890123", 42, ""},
	} {
		if got, err := coldObjectName(tc.boxID, tc.id); got != tc.want || (err != nil) != (tc.want == "") {
			t.Errorf("%s: got %q, %v", name, got, err)
		}
	}
}

func TestRestoreBoxDisk_Outcomes(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate      func(*ColdRestoreSpec)
		setup       func(*fakeCompute)
		disk        *ComputeDisk
		prePV       *corev1.PersistentVolume
		snapGiB     int64
		wantErr     error
		anyErr      bool
		wantInserts int
		staleStamp  sandbox.Fence
		staleMoved  bool
	}{
		"rerun after full success":            {disk: restoredDisk(coldSnapName)},
		"disk from another snapshot":          {disk: restoredDisk("cold-other"), wantErr: ErrExistingMismatch},
		"class without disk type":             {mutate: func(s *ColdRestoreSpec) { s.DiskType, s.StorageClass = "", "untyped" }, wantErr: ErrColdRestoreUnsupported},
		"snapshot of a larger disk":           {snapGiB: 50, wantInserts: 1},
		"stale derived pvc replaced":          {mutate: func(s *ColdRestoreSpec) { s.ReplaceStalePVC = true }, wantInserts: 1},
		"stale pvc of a later holder refused": {mutate: func(s *ColdRestoreSpec) { s.ReplaceStalePVC = true }, staleStamp: sandbox.Fence{Epoch: 9, Token: "later"}, wantInserts: 1, wantErr: sandbox.ErrFenced},
		"stale pvc changed before delete":     {mutate: func(s *ColdRestoreSpec) { s.ReplaceStalePVC = true }, staleMoved: true, wantInserts: 1, wantErr: sandbox.ErrFenced},
		"pv bound to another disk": {prePV: &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: coldDiskName},
			Spec: corev1.PersistentVolumeSpec{ClaimRef: &corev1.ObjectReference{Name: "box-1", Namespace: testNamespace}, PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{VolumeHandle: "other"}}}}, wantErr: ErrExistingMismatch, wantInserts: 1},
		"two zones":       {mutate: func(s *ColdRestoreSpec) { s.Zones = []string{"us-east4-a", "us-east4-b"} }, anyErr: true},
		"snapshot absent": {setup: func(f *fakeCompute) { delete(f.snaps, coldSnapName) }, anyErr: true},
	} {
		c, fc := coldFixture(t, newFakeCompute())
		fc.snaps[coldSnapName] = ComputeSnapshot{ID: 7, Name: coldSnapName, Status: "READY", StorageBytes: 1, DiskSizeGiB: tc.snapGiB}
		spec := restoreSpec()
		if tc.mutate != nil {
			tc.mutate(&spec)
		}
		if tc.setup != nil {
			tc.setup(fc)
		}
		if tc.disk != nil {
			fc.disks[coldDiskName] = *tc.disk
		}
		if tc.prePV != nil {
			if _, err := c.kubeClient.CoreV1().PersistentVolumes().Create(context.Background(), tc.prePV, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		if spec.ReplaceStalePVC {
			stale := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: spec.PVCName, Namespace: testNamespace}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv-stale"}}
			stale.ResourceVersion = "4"
			testLabels().stampDisk(stale, tc.staleStamp)
			if tc.staleMoved {
				c.kubeClient.(*kubefake.Clientset).PrependReactor("delete", "persistentvolumeclaims", func(a ktesting.Action) (bool, runtime.Object, error) {
					if a.(ktesting.DeleteAction).GetDeleteOptions().Preconditions.ResourceVersion == nil {
						return false, nil, nil
					}
					return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"}, spec.PVCName, errors.New("moved"))
				})
			}
			if _, err := c.kubeClient.CoreV1().PersistentVolumeClaims(testNamespace).Create(context.Background(), stale, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := c.RestoreBoxDisk(context.Background(), spec); (tc.wantErr != nil && !errors.Is(err, tc.wantErr)) || (tc.wantErr == nil && (err != nil) != tc.anyErr) {
			t.Errorf("%s: error = %v", name, err)
		}
		if len(fc.deleted) != 0 {
			t.Errorf("%s: deleted %v, want nothing", name, fc.deleted)
		}
		if _, err := c.kubeClient.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), spec.PVCName, metav1.GetOptions{}); errors.Is(tc.wantErr, sandbox.ErrFenced) && err != nil {
			t.Errorf("%s: the stale pvc is gone: %v", name, err)
		}
		if len(fc.inserted) != tc.wantInserts || (tc.snapGiB != 0 && fc.diskGiB != int(tc.snapGiB)) {
			t.Errorf("%s: inserts = %v at %d GiB, want %d at the snapshot's %d GiB", name, fc.inserted, fc.diskGiB, tc.wantInserts, tc.snapGiB)
		}
	}
}

func TestListColdSnapshots_FiltersByColdPrefix(t *testing.T) {
	c, fc := coldFixture(t, newFakeCompute())
	created := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	fc.snaps[coldSnapName] = ComputeSnapshot{Name: coldSnapName, Created: created}
	got, err := c.ListColdSnapshots(context.Background())
	if err != nil || len(got) != 1 || got[0] != (ColdSnapshot{Name: coldSnapName, Created: created}) || fc.prefix != coldPrefix {
		t.Errorf("snapshots = %+v, %v, prefix %q", got, err, fc.prefix)
	}
}

func TestDeleteColdSnapshot_OnlyColdNames(t *testing.T) {
	c, fc := coldFixture(t, newFakeCompute())
	fc.snaps[coldSnapName] = ComputeSnapshot{Name: coldSnapName}
	fc.snaps["golden-1"] = ComputeSnapshot{Name: "golden-1"}
	if err := c.DeleteColdSnapshot(context.Background(), "golden-1"); err == nil {
		t.Error("deleted a snapshot outside the cold prefix")
	}
	if err := c.DeleteColdSnapshot(context.Background(), coldSnapName); err != nil {
		t.Fatal(err)
	}
	if len(fc.snaps) != 1 {
		t.Errorf("snapshots left = %v, want only golden-1", fc.snaps)
	}
}

func TestDeletePinned_SnapshotPin(t *testing.T) {
	livePVC := func() []runtime.Object {
		return []runtime.Object{&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
			Name: "bx", Namespace: testNamespace, UID: "live", ResourceVersion: "7"}}}
	}
	ctx := context.Background()
	for name, tc := range map[string]struct {
		pvcs    []runtime.Object
		uid     types.UID
		rv      string
		wantErr error
		anyErr  bool
	}{
		"live pvc":      {pvcs: livePVC(), uid: "live", rv: "7"},
		"absent pvc":    {uid: "live", rv: "7"},
		"empty uid":     {pvcs: livePVC(), rv: "7", anyErr: true},
		"empty version": {pvcs: livePVC(), uid: "live", anyErr: true},
		"uid mismatch":  {pvcs: livePVC(), uid: "stale", rv: "7", wantErr: sandbox.ErrFenced},
		"stale version": {pvcs: livePVC(), uid: "live", rv: "6", wantErr: sandbox.ErrFenced},
	} {
		c, _, kube := newTestClient(t, nil, tc.pvcs)
		var pre *metav1.Preconditions
		kube.PrependReactor("delete", "persistentvolumeclaims", func(a ktesting.Action) (bool, runtime.Object, error) {
			pre = a.(ktesting.DeleteAction).GetDeleteOptions().Preconditions
			if pre != nil && ((pre.UID != nil && *pre.UID != "live") || (pre.ResourceVersion != nil && *pre.ResourceVersion != "7")) {
				return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), "bx", errors.New("precondition failed"))
			}
			return false, nil, nil
		})
		err := c.DeletePinned(ctx, c.diskPin("bx", "s:"+string(tc.uid)+"/"+tc.rv), sandbox.Fence{})
		if (tc.wantErr != nil && !errors.Is(err, tc.wantErr)) || (tc.wantErr == nil && (err != nil) != tc.anyErr) {
			t.Errorf("%s: error = %v", name, err)
		}
		if name == "live pvc" && (pre == nil || pre.UID == nil || *pre.UID != "live" || pre.ResourceVersion == nil || *pre.ResourceVersion != "7") {
			t.Errorf("preconditions = %+v, want uid live and resourceVersion 7", pre)
		}
	}
}

func TestFillRestoreFromClass_RanksZonesByNodeCapacity(t *testing.T) {
	zones := []string{"us-central1-a", "us-central1-b", "us-central1-c", "us-central1-f"}
	node := func(name, zone string, ready bool) *corev1.Node {
		status := corev1.ConditionFalse
		if ready {
			status = corev1.ConditionTrue
		}
		labels := map[string]string{archNodeSelectorKey: ArchAmd64, corev1.LabelTopologyZone: zone}
		return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
			Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status}}}}
	}
	stocked := []runtime.Object{node("c0", zones[2], true), node("a-down", zones[0], false)}
	for i := range 12 {
		stocked = append(stocked, node(fmt.Sprintf("b%d", i), zones[1], true))
	}
	warmPod := func(name, node, class string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace,
				Labels: map[string]string{testLabels().WarmPoolLabelKey: "p", testLabels().WarmPoolSizeClassLabelKey: class}},
			Spec: corev1.PodSpec{NodeName: node},
			Status: corev1.PodStatus{Phase: corev1.PodRunning,
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
		}
	}
	warmElsewhere := append(slices.Clone(stocked), node("a0", zones[0], true), node("a1", zones[0], true), warmPod("w-small", "c0", "small"), warmPod("w-large", "b0", "large"))
	runscFit := node("runsc-d0", zones[3], true)
	runscFit.Labels = map[string]string{"pool": "runsc", testLabels().RunscReadyLabel: "true", corev1.LabelTopologyZone: zones[3], corev1.LabelArchStable: ArchAmd64}
	gkeFit := node("n2-c0", zones[2], true)
	gkeFit.Labels = map[string]string{corev1.LabelTopologyZone: zones[2], corev1.LabelArchStable: ArchAmd64}
	runscCompeting := []runtime.Object{runscFit, gkeFit, warmPod("w-runsc", "runsc-d0", "small"), warmPod("w-gke-1", "n2-c0", "small"), warmPod("w-gke-2", "n2-c0", "small")}
	h := fnv.New32a()
	h.Write([]byte(coldBox))
	i := int(h.Sum32() % uint32(len(zones)))
	tests := map[string]struct {
		nodes []runtime.Object
		place *NodePlacement
		runsc bool
		want  []string
	}{
		"capacity decides the zone":                  {nodes: stocked, want: []string{zones[1]}},
		"warm placeholder outranks capacity":         {nodes: warmElsewhere, want: []string{zones[2]}},
		"equal capacity keeps the hash zone":         {want: []string{zones[i]}},
		"runsc counts only its ready labelled nodes": {nodes: runscCompeting, place: &NodePlacement{MachineFamily: "n2"}, runsc: true, want: []string{zones[3]}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			c, _, kube := newTestClient(t, nil, tc.nodes)
			class := &storagev1.StorageClass{
				ObjectMeta: metav1.ObjectMeta{Name: "box"},
				Parameters: map[string]string{"type": "hyperdisk-balanced"},
				AllowedTopologies: []corev1.TopologySelectorTerm{{MatchLabelExpressions: []corev1.TopologySelectorLabelRequirement{
					{Key: "topology.gke.io/zone", Values: zones}}}},
			}
			if _, err := kube.StorageV1().StorageClasses().Create(context.Background(), class, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			c.DiskStorageClass = "box"
			c.Plain, c.Runsc, c.RunscNodeLabels = tc.runsc, tc.runsc, map[string]string{"pool": "runsc"}
			got, err := c.fillRestoreFromClass(context.Background(), newFakeCompute(), ColdRestoreSpec{BoxID: coldBox, SizeClass: vocab.SizeClassSmall, Placement: tc.place})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got.Zones, tc.want) {
				t.Errorf("zones = %v, want %v", got.Zones, tc.want)
			}
		})
	}
}

const coldHandlePrefix = "projects/p/zones/us-central1-a/disks/"

func addColdPV(t *testing.T, c *Client, name, handle string, phase corev1.PersistentVolumePhase) {
	t.Helper()
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: "pv-uid", ResourceVersion: "3"},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{Namespace: testNamespace, Name: "claim"},
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{Driver: "pd.csi.storage.gke.io", VolumeHandle: handle}}},
		Status: corev1.PersistentVolumeStatus{Phase: phase},
	}
	if _, err := c.kubeClient.CoreV1().PersistentVolumes().Create(context.Background(), pv, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestListColdDisks_ScopesToRegionAndBoxAndSkipsHeld(t *testing.T) {
	c, fc := coldFixture(t, newFakeCompute())
	c.Region = "us-central1"
	other := "cold-box-01h455vb4pex5vsknk084sn02r-9"
	third := "cold-box-01h455vb4pex5vsknk084sn02s-3"
	for name, region := range map[string]string{coldDiskName: "us-central1", other: "us-central1", third: "us-central1", "cold-box-east-1": "us-east4"} {
		fc.disks[name] = ComputeDisk{SourceSnapshot: "snap", Zone: region + "-a", Handle: "projects/p/zones/" + region + "-a/disks/" + name}
	}
	addColdPV(t, c, "bound", coldHandlePrefix+other, corev1.VolumeBound)
	addColdPV(t, c, "other-project", "projects/other/zones/us-central1-a/disks/"+third, corev1.VolumeBound)
	for boxID, want := range map[string][]string{"": {coldDiskName, third}, coldBox: {coldDiskName}} {
		got, err := c.ListColdDisks(context.Background(), boxID)
		if err != nil {
			t.Fatal(err)
		}
		names := make([]string, len(got))
		for i, d := range got {
			names[i] = d.Name
		}
		slices.Sort(names)
		if !slices.Equal(names, want) || got[0].Snapshot != "snap" {
			t.Errorf("ListColdDisks(%q) = %v, want %v", boxID, got, want)
		}
	}
}

func TestDeleteColdDisk_ReclaimsUnheldPVAndRefusesHeld(t *testing.T) {
	for _, tc := range []struct {
		name        string
		phase       corev1.PersistentVolumePhase
		claimVolume string
		wantErr     bool
	}{
		{"no claim", corev1.VolumeAvailable, "", false},
		{"claim names this pv", corev1.VolumeAvailable, coldDiskName, true},
		{"claim names another volume", corev1.VolumeAvailable, "other-pv", false},
		{"bound", corev1.VolumeBound, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc := newFakeCompute()
			c, _ := coldFixture(t, fc)
			c.Region = "us-central1"
			fc.disks[coldDiskName] = ComputeDisk{Zone: "us-central1-a", Handle: coldHandlePrefix + coldDiskName}
			addColdPV(t, c, coldDiskName, coldHandlePrefix+coldDiskName, tc.phase)
			addColdPV(t, c, "other-project", "projects/other/zones/us-central1-a/disks/"+coldDiskName, corev1.VolumeBound)
			if tc.claimVolume != "" {
				claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "claim", Namespace: testNamespace}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: tc.claimVolume}}
				if _, err := c.kubeClient.CoreV1().PersistentVolumeClaims(testNamespace).Create(context.Background(), claim, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			err := c.DeleteColdDisk(context.Background(), coldDiskName)
			if (err != nil) != tc.wantErr || (err != nil && !errors.Is(err, ErrColdDiskBound)) {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			_, pvErr := c.kubeClient.CoreV1().PersistentVolumes().Get(context.Background(), coldDiskName, metav1.GetOptions{})
			_, otherErr := c.kubeClient.CoreV1().PersistentVolumes().Get(context.Background(), "other-project", metav1.GetOptions{})
			if gone := apierrors.IsNotFound(pvErr); gone == tc.wantErr || otherErr != nil || (len(fc.deleted) == 1) == tc.wantErr {
				t.Errorf("pv gone %v, other-project pv err %v, disk deletes %v; want reclaimed=%v and the other project's pv kept", gone, otherErr, fc.deleted, !tc.wantErr)
			}
		})
	}
}

func TestDeleteColdDisk_FencesPVDeleteOnUIDAndResourceVersion(t *testing.T) {
	fc := newFakeCompute()
	c, _ := coldFixture(t, fc)
	c.Region = "us-central1"
	fc.disks[coldDiskName] = ComputeDisk{Zone: "us-central1-a", Handle: coldHandlePrefix + coldDiskName}
	addColdPV(t, c, coldDiskName, coldHandlePrefix+coldDiskName, corev1.VolumeAvailable)
	var fence *metav1.Preconditions
	c.kubeClient.(*kubefake.Clientset).PrependReactor("delete", "persistentvolumes", func(a ktesting.Action) (bool, runtime.Object, error) {
		fence = a.(ktesting.DeleteAction).GetDeleteOptions().Preconditions
		return true, nil, apierrors.NewConflict(corev1.Resource("persistentvolumes"), coldDiskName, errors.New("changed"))
	})
	if err := c.DeleteColdDisk(context.Background(), coldDiskName); !errors.Is(err, ErrColdDiskBound) || len(fc.deleted) != 0 {
		t.Errorf("err = %v, disk deletes = %v; want ErrColdDiskBound and none", err, fc.deleted)
	}
	if fence == nil || fence.UID == nil || *fence.UID != "pv-uid" || fence.ResourceVersion == nil || *fence.ResourceVersion != "3" {
		t.Errorf("delete preconditions = %+v, want uid pv-uid at resourceVersion 3", fence)
	}
}

func TestDeleteDisk_FencesOnTheStampedClaim(t *testing.T) {
	stamped := func(f sandbox.Fence) []runtime.Object {
		pvc := buildPVC("bx", testNamespace, "", 1)
		testLabels().stampDisk(pvc, f)
		return []runtime.Object{pvc}
	}
	for name, tc := range map[string]struct {
		stamp, caller sandbox.Fence
		wantGone      bool
	}{
		"earlier claim":   {sandbox.Fence{Epoch: 1, Token: "a"}, sandbox.OperatorFence(2), true},
		"same epoch":      {sandbox.Fence{Epoch: 2, Token: "a"}, sandbox.OperatorFence(2), true},
		"never stamped":   {sandbox.Fence{}, sandbox.OperatorFence(2), true},
		"stamped at zero": {sandbox.Fence{Token: "a"}, sandbox.OperatorFence(2), true},
		"later claim":     {sandbox.Fence{Epoch: 3, Token: "a"}, sandbox.OperatorFence(2), false},
		"caller no token": {sandbox.Fence{Epoch: 1, Token: "a"}, sandbox.Fence{Epoch: 2}, false},
		"same token":      {sandbox.Fence{Epoch: 3, Token: "a"}, sandbox.Fence{Epoch: 2, Token: "a"}, true},
	} {
		c, _, kube := newTestClient(t, nil, stamped(tc.stamp))
		err := c.DeleteDisk(context.Background(), "bx", tc.caller)
		_, getErr := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "bx", metav1.GetOptions{})
		if gone := apierrors.IsNotFound(getErr); gone != tc.wantGone || (!tc.wantGone && !errors.Is(err, sandbox.ErrFenced)) || (tc.wantGone && err != nil) {
			t.Errorf("%s: gone=%v err=%v, want gone=%v", name, gone, err, tc.wantGone)
		}
	}
}

func TestEnsureDisk_RaisesTheFenceNeverLowersIt(t *testing.T) {
	for name, tc := range map[string]struct {
		stamp, claim, want sandbox.Fence
		conflicts          int
		wantErr            error
		wantConflict       bool
	}{
		"unstamped":         {sandbox.Fence{}, sandbox.Fence{Epoch: 4, Token: "b"}, sandbox.Fence{Epoch: 4, Token: "b"}, 0, nil, false},
		"higher":            {sandbox.Fence{Epoch: 1, Token: "a"}, sandbox.Fence{Epoch: 4, Token: "b"}, sandbox.Fence{Epoch: 4, Token: "b"}, 0, nil, false},
		"lower":             {sandbox.Fence{Epoch: 5, Token: "a"}, sandbox.Fence{Epoch: 4, Token: "b"}, sandbox.Fence{Epoch: 5, Token: "a"}, 0, sandbox.ErrFenced, false},
		"same epoch":        {sandbox.Fence{Epoch: 5, Token: "a"}, sandbox.Fence{Epoch: 5, Token: "b"}, sandbox.Fence{Epoch: 5, Token: "a"}, 0, nil, false},
		"no claim":          {sandbox.Fence{Epoch: 5, Token: "a"}, sandbox.Fence{}, sandbox.Fence{Epoch: 5, Token: "a"}, 0, nil, false},
		"one conflict":      {sandbox.Fence{Epoch: 1, Token: "a"}, sandbox.Fence{Epoch: 4, Token: "b"}, sandbox.Fence{Epoch: 4, Token: "b"}, 1, nil, false},
		"conflicts persist": {sandbox.Fence{Epoch: 1, Token: "a"}, sandbox.Fence{Epoch: 4, Token: "b"}, sandbox.Fence{Epoch: 1, Token: "a"}, raiseDiskAttempts, nil, true},
	} {
		pvc := buildPVC("bx", testNamespace, "", 1)
		testLabels().stampDisk(pvc, tc.stamp)
		c, _, kube := newTestClient(t, nil, []runtime.Object{pvc})
		conflicts := tc.conflicts
		kube.PrependReactor("patch", "persistentvolumeclaims", func(ktesting.Action) (bool, runtime.Object, error) {
			if conflicts == 0 {
				return false, nil, nil
			}
			conflicts--
			return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"}, "bx", errors.New("stale"))
		})
		_, err := c.EnsureDisk(context.Background(), "bx", 1, "", tc.claim)
		got, getErr := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "bx", metav1.GetOptions{})
		if getErr != nil || testLabels().diskFence(got) != tc.want || (tc.wantErr == nil && !tc.wantConflict) != (err == nil) || (tc.wantErr != nil && !errors.Is(err, tc.wantErr)) || (tc.wantConflict && !apierrors.IsConflict(err)) {
			t.Errorf("%s: stamp %+v err %v (get %v), want stamp %+v err %v conflict %v", name, testLabels().diskFence(got), err, getErr, tc.want, tc.wantErr, tc.wantConflict)
		}
	}
}
