package cluster

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ktesting "k8s.io/client-go/testing"
)

func testWarmDiskPoolSpec() WarmPoolSpec {
	return WarmPoolSpec{
		Name:                        "example-warmpool-default",
		Image:                       validDigestImage,
		CPUMillis:                   4000,
		MemoryMiB:                   16384,
		Replicas:                    1,
		PreAttachedDiskSizeGiB:      50,
		PreAttachedDiskStorageClass: "example-hyperdisk-balanced",
	}
}

func newCandidatePVC(pvcName, pvName string, ownerRef *metav1.OwnerReference) *corev1.PersistentVolumeClaim {
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: pvcName, Namespace: testNamespace},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: pvName},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	if ownerRef != nil {
		pvc.OwnerReferences = []metav1.OwnerReference{*ownerRef}
	}
	return pvc
}

func newAttachedPV(name string) *corev1.PersistentVolume {
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete,
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}
}

func claimedBy(pv *corev1.PersistentVolume, pvcName string) *corev1.PersistentVolume {
	pv.Spec.ClaimRef = &corev1.ObjectReference{Namespace: testNamespace, Name: pvcName}
	return pv
}

func TestListWarmDiskCandidates(t *testing.T) {
	ctx := context.Background()
	poolSpec := testWarmDiskPoolSpec()

	newCandidatePod := func(name, node string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, Labels: map[string]string{testLabels().WarmPoolLabelKey: poolSpec.Name}, OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: name + "-rs"}}},
			Spec:       corev1.PodSpec{NodeName: node},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}
	}

	t.Run("finds a Bound pre-attached disk", func(t *testing.T) {
		pod := newCandidatePod("example-warmpool-default-a", "node-a")
		c, _, kube := newTestClient(t, nil, nil)
		if _, err := kube.CoreV1().Pods(testNamespace).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pod: %v", err)
		}
		pvc := newCandidatePVC(pod.Name+"-"+warmDiskVolumeName, "pv-a", nil)
		if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Create(ctx, pvc, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pvc: %v", err)
		}
		if _, err := kube.CoreV1().PersistentVolumes().Create(ctx, claimedBy(newAttachedPV("pv-a"), pvc.Name), metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pv: %v", err)
		}

		got, err := c.ListWarmDiskCandidates(ctx, poolSpec.Name)
		if err != nil {
			t.Fatalf("ListWarmDiskCandidates: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("candidates = %d, want 1: %+v", len(got), got)
		}
		want := WarmDiskCandidate{PodName: pod.Name, NodeName: "node-a", PVCName: pvc.Name, PVName: "pv-a"}
		if got[0] != want {
			t.Fatalf("candidate = %+v, want %+v", got[0], want)
		}
	})

	t.Run("excludes a pod with no warmdisk PVC", func(t *testing.T) {
		pod := newCandidatePod("example-warmpool-default-b", "node-b")
		c, _, kube := newTestClient(t, nil, nil)
		if _, err := kube.CoreV1().Pods(testNamespace).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pod: %v", err)
		}

		got, err := c.ListWarmDiskCandidates(ctx, poolSpec.Name)
		if err != nil {
			t.Fatalf("ListWarmDiskCandidates: %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("candidates = %d, want 0: %+v", len(got), got)
		}
	})

	t.Run("excludes a not-yet-Bound warmdisk PVC", func(t *testing.T) {
		pod := newCandidatePod("example-warmpool-default-c", "node-c")
		c, _, kube := newTestClient(t, nil, nil)
		if _, err := kube.CoreV1().Pods(testNamespace).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pod: %v", err)
		}
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: pod.Name + "-" + warmDiskVolumeName, Namespace: testNamespace},
			Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
		}
		if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Create(ctx, pvc, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pvc: %v", err)
		}

		got, err := c.ListWarmDiskCandidates(ctx, poolSpec.Name)
		if err != nil {
			t.Fatalf("ListWarmDiskCandidates: %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("candidates = %d, want 0 (Pending, not Bound): %+v", len(got), got)
		}
	})

	t.Run("excludes an already-claimed candidate", func(t *testing.T) {
		pod := newCandidatePod("example-warmpool-default-d", "node-d")
		c, _, kube := newTestClient(t, nil, nil)
		if _, err := kube.CoreV1().Pods(testNamespace).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pod: %v", err)
		}
		pvc := newCandidatePVC(pod.Name+"-"+warmDiskVolumeName, "pv-d", nil)
		if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Create(ctx, pvc, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pvc: %v", err)
		}
		pv := claimedBy(newAttachedPV("pv-d"), pvc.Name)
		pv.Labels = map[string]string{testLabels().WarmDiskClaimedByLabel: "box_other"}
		if _, err := kube.CoreV1().PersistentVolumes().Create(ctx, pv, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pv: %v", err)
		}

		got, err := c.ListWarmDiskCandidates(ctx, poolSpec.Name)
		if err != nil {
			t.Fatalf("ListWarmDiskCandidates: %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("candidates = %d, want 0 (already claimed by another box): %+v", len(got), got)
		}
	})

	for _, tc := range []struct {
		name  string
		claim string
		term  bool
	}{
		{"excludes a PV whose claimRef names another PVC", "bx-adopted", false},
		{"excludes a terminating placeholder PVC", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := newCandidatePod("example-warmpool-default-e", "node-e")
			c, _, kube := newTestClient(t, nil, nil)
			if _, err := kube.CoreV1().Pods(testNamespace).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
				t.Fatalf("create pod: %v", err)
			}
			pvc := newCandidatePVC(pod.Name+"-"+warmDiskVolumeName, "pv-e", nil)
			if tc.term {
				now := metav1.Now()
				pvc.DeletionTimestamp = &now
			}
			if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Create(ctx, pvc, metav1.CreateOptions{}); err != nil {
				t.Fatalf("create pvc: %v", err)
			}
			claim := tc.claim
			if claim == "" {
				claim = pvc.Name
			}
			if _, err := kube.CoreV1().PersistentVolumes().Create(ctx, claimedBy(newAttachedPV("pv-e"), claim), metav1.CreateOptions{}); err != nil {
				t.Fatalf("create pv: %v", err)
			}
			got, err := c.ListWarmDiskCandidates(ctx, poolSpec.Name)
			if err != nil {
				t.Fatalf("ListWarmDiskCandidates: %v", err)
			}
			if len(got) != 0 {
				t.Fatalf("candidates = %d, want 0: %+v", len(got), got)
			}
		})
	}

	t.Run("excludes a confirmed adoption whose placeholder is still running", func(t *testing.T) {
		pod := newCandidatePod("example-warmpool-default-f", "node-f")
		pvcName := pod.Name + "-" + warmDiskVolumeName
		c, _, kube := newTestClient(t, nil, []runtime.Object{
			pod, newCandidatePVC(pvcName, "pv-f", placeholderControllerOwnerRef(pod.Name)), claimedBy(newAttachedPV("pv-f"), pvcName),
		})
		cand := WarmDiskCandidate{PodName: pod.Name, NodeName: "node-f", PVCName: pvcName, PVName: "pv-f"}
		if ok, err := c.ClaimWarmDisk(ctx, cand, "box_f", "bx-f", "example-hyperdisk-balanced", 50); err != nil || !ok {
			t.Fatalf("ClaimWarmDisk = (%v, %v)", ok, err)
		}
		boxPVC, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "bx-f", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get box pvc: %v", err)
		}
		boxPVC.Status.Phase = corev1.ClaimBound
		if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).UpdateStatus(ctx, boxPVC, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("bind box pvc: %v", err)
		}
		if _, _, _, err := c.ConfirmWarmDiskClaimBound(ctx, "bx-f"); err != nil {
			t.Fatalf("ConfirmWarmDiskClaimBound: %v", err)
		}
		if _, err := kube.CoreV1().Pods(testNamespace).Get(ctx, pod.Name, metav1.GetOptions{}); err != nil {
			t.Fatalf("placeholder pod must still run: %v", err)
		}
		got, err := c.ListWarmDiskCandidates(ctx, poolSpec.Name)
		if err != nil {
			t.Fatalf("ListWarmDiskCandidates: %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("candidates = %+v, want none: a second claim would overwrite the first box's claimRef", got)
		}
	})
}

func placeholderControllerOwnerRef(podName string) *metav1.OwnerReference {
	controller := true
	return &metav1.OwnerReference{
		APIVersion: "v1",
		Kind:       "Pod",
		Name:       podName,
		UID:        types.UID(podName + "-uid"),
		Controller: &controller,
	}
}

func TestClaimWarmDisk_WinsAndAdoptsDisk(t *testing.T) {
	ctx := context.Background()
	const podName, pvName, boxID, boxPVC, storageClass = "example-warmpool-default-a", "pv-a", "box_01", "bx-01", "example-hyperdisk-balanced"
	candidate := WarmDiskCandidate{PodName: podName, NodeName: "node-a", PVCName: podName + "-warmdisk", PVName: pvName}
	pvWithZones := newAttachedPV(pvName)
	pvWithZones.Spec.NodeAffinity = &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{
		NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{
			{Key: "topology.gke.io/zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"us-east4-a", "us-east4-c"}},
		}}},
	}}

	c, _, kube := newTestClient(t, nil, []runtime.Object{
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: testNamespace}, Status: corev1.PodStatus{Phase: corev1.PodRunning}},
		newCandidatePVC(candidate.PVCName, pvName, placeholderControllerOwnerRef(podName)),
		claimedBy(pvWithZones, candidate.PVCName),
	})

	ok, err := c.ClaimWarmDisk(ctx, candidate, boxID, boxPVC, storageClass, 50)
	if err != nil {
		t.Fatalf("ClaimWarmDisk: %v", err)
	}
	if !ok {
		t.Fatalf("ClaimWarmDisk ok = false, want true")
	}

	pv, err := kube.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pv: %v", err)
	}
	if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		t.Fatalf("reclaim policy = %v, want Retain", pv.Spec.PersistentVolumeReclaimPolicy)
	}
	if pv.Labels[testLabels().WarmDiskClaimedByLabel] != boxID {
		t.Fatalf("testLabels().WarmDiskClaimedByLabel = %q, want %q", pv.Labels[testLabels().WarmDiskClaimedByLabel], boxID)
	}
	if pv.Annotations[testLabels().WarmDiskNodeAnnotation] != candidate.NodeName {
		t.Fatalf("testLabels().WarmDiskNodeAnnotation = %q, want %q", pv.Annotations[testLabels().WarmDiskNodeAnnotation], candidate.NodeName)
	}
	if pv.Annotations[testLabels().WarmDiskPlaceholderPodAnnotation] != podName {
		t.Fatalf("testLabels().WarmDiskPlaceholderPodAnnotation = %q, want %q", pv.Annotations[testLabels().WarmDiskPlaceholderPodAnnotation], podName)
	}
	if pv.Annotations[testLabels().WarmDiskPlaceholderPVCAnnotation] != candidate.PVCName {
		t.Fatalf("testLabels().WarmDiskPlaceholderPVCAnnotation = %q, want %q", pv.Annotations[testLabels().WarmDiskPlaceholderPVCAnnotation], candidate.PVCName)
	}
	if pv.Annotations[testLabels().WarmDiskClaimedAtAnnotation] == "" {
		t.Fatalf("testLabels().WarmDiskClaimedAtAnnotation not set")
	}
	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Name != boxPVC {
		t.Fatalf("claimRef = %+v, want name %q", pv.Spec.ClaimRef, boxPVC)
	}
	if !reflect.DeepEqual(pv.Spec.NodeAffinity, pvWithZones.Spec.NodeAffinity) {
		t.Fatalf("pv nodeAffinity = %+v, want the placeholder's %+v", pv.Spec.NodeAffinity, pvWithZones.Spec.NodeAffinity)
	}
	retained := false
	for _, a := range kube.Actions() {
		if a.GetVerb() == "update" && a.GetResource().Resource == "persistentvolumes" {
			if u, ok := a.(ktesting.UpdateAction); ok && u.GetObject().(*corev1.PersistentVolume).Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimRetain {
				retained = true
			}
		}
		if a.GetVerb() == "delete" && !retained {
			t.Fatalf("%s %s deleted before the pv was Retain-patched", a.GetVerb(), a.GetResource().Resource)
		}
	}

	if _, err := kube.CoreV1().Pods(testNamespace).Get(ctx, podName, metav1.GetOptions{}); err != nil {
		t.Fatalf("placeholder pod was torn down at claim time (err=%v), want it to survive until confirm", err)
	}
	if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, candidate.PVCName, metav1.GetOptions{}); err != nil {
		t.Fatalf("placeholder pvc was torn down at claim time (err=%v), want it to survive until confirm", err)
	}

	boxPVCObj, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, boxPVC, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get box pvc: %v", err)
	}
	if boxPVCObj.Spec.VolumeName != pvName {
		t.Fatalf("box pvc VolumeName = %q, want %q", boxPVCObj.Spec.VolumeName, pvName)
	}
	if boxPVCObj.Spec.StorageClassName == nil || *boxPVCObj.Spec.StorageClassName != storageClass {
		t.Fatalf("box pvc StorageClassName = %v, want %q", boxPVCObj.Spec.StorageClassName, storageClass)
	}
	if boxPVCObj.Labels[testLabels().WarmDiskAdoptedLabel] != "true" {
		t.Fatalf("box pvc missing testLabels().WarmDiskAdoptedLabel")
	}
}

func TestClaimWarmDisk_LosesRaceWhenAlreadyClaimed(t *testing.T) {
	ctx := context.Background()
	const podName, pvName = "example-warmpool-default-a", "pv-a"
	candidate := WarmDiskCandidate{PodName: podName, NodeName: "node-a", PVCName: podName + "-warmdisk", PVName: pvName}

	pv := newAttachedPV(pvName)
	pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
	pv.Labels = map[string]string{testLabels().WarmDiskClaimedByLabel: "box_other"}

	c, _, kube := newTestClient(t, nil, []runtime.Object{
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: testNamespace}, Status: corev1.PodStatus{Phase: corev1.PodRunning}},
		newCandidatePVC(candidate.PVCName, pvName, placeholderControllerOwnerRef(podName)),
		pv,
	})

	ok, err := c.ClaimWarmDisk(ctx, candidate, "box_this", "bx-this", "example-hyperdisk-balanced", 50)
	if err != nil {
		t.Fatalf("ClaimWarmDisk: %v", err)
	}
	if ok {
		t.Fatalf("ClaimWarmDisk ok = true, want false (already claimed by another box)")
	}
	if _, err := kube.CoreV1().Pods(testNamespace).Get(ctx, podName, metav1.GetOptions{}); err != nil {
		t.Fatalf("placeholder pod was torn down on a lost race: %v", err)
	}
	if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "bx-this", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("a box pvc was created on a lost race (err=%v)", err)
	}
}

func TestClaimWarmDisk_StaleCandidateLeavesPVUntouched(t *testing.T) {
	ctx := context.Background()
	const podName, pvName = "example-warmpool-default-a", "pv-a"
	candidate := WarmDiskCandidate{PodName: podName, NodeName: "node-a", PVCName: podName + "-warmdisk", PVName: pvName}
	for _, tc := range []struct {
		name     string
		claimRef string
		conflict bool
	}{
		{"another box confirmed the pv after the list", "bx-a", false},
		{"pv changed between the read and the update", candidate.PVCName, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pv := claimedBy(newAttachedPV(pvName), tc.claimRef)
			c, _, kube := newTestClient(t, nil, []runtime.Object{
				newCandidatePVC(candidate.PVCName, pvName, nil), pv,
			})
			if tc.conflict {
				kube.PrependReactor("update", "persistentvolumes", func(ktesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewConflict(corev1.Resource("persistentvolumes"), pvName, errors.New("stale"))
				})
			}
			ok, err := c.ClaimWarmDisk(ctx, candidate, "box_b", "bx-b", "example-hyperdisk-balanced", 50)
			if err != nil || ok {
				t.Fatalf("ClaimWarmDisk = %v, %v; want false, nil", ok, err)
			}
			got, err := kube.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get pv: %v", err)
			}
			if !reflect.DeepEqual(got, pv) {
				t.Fatalf("pv changed by a losing claim: %+v", got)
			}
			if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "bx-b", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Fatalf("box pvc created by a losing claim (err=%v)", err)
			}
		})
	}
}

func TestClaimWarmDisk_AbandonsOnLateFailure(t *testing.T) {
	ctx := context.Background()
	const podName, pvName, boxPVC = "example-warmpool-default-a", "pv-a", "bx-collide"
	candidate := WarmDiskCandidate{PodName: podName, NodeName: "node-a", PVCName: podName + "-warmdisk", PVName: pvName}

	c, _, kube := newTestClient(t, nil, []runtime.Object{
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: testNamespace}, Status: corev1.PodStatus{Phase: corev1.PodRunning}},
		newCandidatePVC(candidate.PVCName, pvName, placeholderControllerOwnerRef(podName)),
		claimedBy(newAttachedPV(pvName), candidate.PVCName),
		&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: boxPVC, Namespace: testNamespace},
			Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-unrelated"},
		},
	})

	ok, err := c.ClaimWarmDisk(ctx, candidate, "box_x", boxPVC, "example-hyperdisk-balanced", 50)
	if ok || err == nil {
		t.Fatalf("ClaimWarmDisk = (%v, %v), want (false, non-nil)", ok, err)
	}

	pv, getErr := kube.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
	if getErr != nil {
		t.Fatalf("get pv: %v", getErr)
	}
	if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
		t.Fatalf("reclaim policy after abandon = %v, want Delete (so Kubernetes reclaims the now-Released PV automatically)", pv.Spec.PersistentVolumeReclaimPolicy)
	}
	if _, ok := pv.Labels[testLabels().WarmDiskClaimedByLabel]; ok {
		t.Fatalf("testLabels().WarmDiskClaimedByLabel still set after abandon: %q", pv.Labels[testLabels().WarmDiskClaimedByLabel])
	}
	if _, ok := pv.Annotations[testLabels().WarmDiskNodeAnnotation]; ok {
		t.Fatalf("testLabels().WarmDiskNodeAnnotation still set after abandon")
	}
	if _, err := kube.CoreV1().Pods(testNamespace).Get(ctx, podName, metav1.GetOptions{}); err != nil {
		t.Fatalf("placeholder pod does not survive a failed claim: %v", err)
	}
	if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, candidate.PVCName, metav1.GetOptions{}); err != nil {
		t.Fatalf("placeholder pvc does not survive a failed claim: %v", err)
	}
	if _, ok := pv.Annotations[testLabels().WarmDiskPlaceholderPodAnnotation]; ok {
		t.Fatalf("testLabels().WarmDiskPlaceholderPodAnnotation still set after abandon")
	}
}

func TestClaimWarmDisk_Step5ConflictAbandons(t *testing.T) {
	ctx := context.Background()
	const podName, pvName = "example-warmpool-default-a", "pv-a"
	candidate := WarmDiskCandidate{PodName: podName, NodeName: "node-a", PVCName: podName + "-warmdisk", PVName: pvName}
	c, _, kube := newTestClient(t, nil, []runtime.Object{
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: testNamespace}}, newCandidatePVC(candidate.PVCName, pvName, nil), claimedBy(newAttachedPV(pvName), candidate.PVCName),
	})
	updates := 0
	kube.PrependReactor("update", "persistentvolumes", func(ktesting.Action) (bool, runtime.Object, error) {
		updates++
		if updates == 2 {
			return true, nil, apierrors.NewConflict(corev1.Resource("persistentvolumes"), pvName, errors.New("stale"))
		}
		return false, nil, nil
	})
	ok, err := c.ClaimWarmDisk(ctx, candidate, "box_b", "bx-b", "example-hyperdisk-balanced", 50)
	if err != nil || ok {
		t.Fatalf("ClaimWarmDisk = %v, %v; want false, nil", ok, err)
	}
	got, err := kube.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pv: %v", err)
	}
	if got.Labels[testLabels().WarmDiskClaimedByLabel] != "" || got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
		t.Fatalf("pv left claimed after a step 5 conflict: labels %v reclaim %v", got.Labels, got.Spec.PersistentVolumeReclaimPolicy)
	}
	if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "bx-b", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("box pvc after a step 5 conflict: err = %v, want deleted", err)
	}
}

func TestConfirmWarmDiskClaimBound(t *testing.T) {
	ctx := context.Background()

	t.Run("not a warm claim (no label) is a harmless no-op", func(t *testing.T) {
		c, _, _ := newTestClient(t, nil, []runtime.Object{
			&corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "bx-ordinary", Namespace: testNamespace},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-ordinary"},
				Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
			},
		})
		wasWarm, node, _, err := c.ConfirmWarmDiskClaimBound(ctx, "bx-ordinary")
		if err != nil || wasWarm || node != "" {
			t.Fatalf("ConfirmWarmDiskClaimBound = (%v, %q, _, %v), want (false, \"\", nil)", wasWarm, node, err)
		}
	})

	t.Run("confirms an already-Bound claim, leaves the placeholder alive, and keeps the node pin until the release", func(t *testing.T) {
		const boxPVC, pvName, node, placeholderPod, placeholderPVCName = "bx-warm", "pv-warm", "node-a", "example-warmpool-default-a", "example-warmpool-default-a-warmdisk"
		pv := claimedBy(newAttachedPV(pvName), boxPVC)
		pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
		pv.Labels = map[string]string{testLabels().WarmDiskClaimedByLabel: "box_warm"}
		pv.Annotations = map[string]string{
			testLabels().WarmDiskNodeAnnotation:           node,
			testLabels().WarmDiskPlaceholderPodAnnotation: placeholderPod,
			testLabels().WarmDiskPlaceholderPVCAnnotation: placeholderPVCName,
			testLabels().WarmDiskClaimedAtAnnotation:      time.Now().UTC().Format(time.RFC3339Nano),
		}
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: boxPVC, Namespace: testNamespace, Labels: map[string]string{testLabels().WarmDiskAdoptedLabel: "true"}},
			Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: pvName},
			Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
		}
		c, _, kube := newTestClient(t, nil, []runtime.Object{
			pv, pvc,
			&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: placeholderPod, Namespace: testNamespace}},
			&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: placeholderPVCName, Namespace: testNamespace}},
		})

		wasWarm, gotNode, _, err := c.ConfirmWarmDiskClaimBound(ctx, boxPVC)
		if err != nil {
			t.Fatalf("ConfirmWarmDiskClaimBound: %v", err)
		}
		if !wasWarm || gotNode != node {
			t.Fatalf("ConfirmWarmDiskClaimBound = (%v, %q), want (true, %q)", wasWarm, gotNode, node)
		}
		gotPV, err := kube.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get pv: %v", err)
		}
		if gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
			t.Fatalf("reclaim policy = %v, want Delete (a durable box's disk must reclaim normally on DeleteDisk from here on)", gotPV.Spec.PersistentVolumeReclaimPolicy)
		}
		if gotPV.Annotations[testLabels().WarmDiskNodeAnnotation] != node {
			t.Fatalf("testLabels().WarmDiskNodeAnnotation = %q after a confirmed bind, want %q kept for a replay", gotPV.Annotations[testLabels().WarmDiskNodeAnnotation], node)
		}
		if _, ok := gotPV.Labels[testLabels().WarmDiskClaimedByLabel]; ok {
			t.Fatalf("testLabels().WarmDiskClaimedByLabel still set after a confirmed bind -- the age reconciler would misclassify this as a stuck, never-confirmed claim")
		}
		if _, err := kube.CoreV1().Pods(testNamespace).Get(ctx, placeholderPod, metav1.GetOptions{}); err != nil {
			t.Fatalf("deferred placeholder pod was torn down by Confirm itself (err=%v), want it to survive until TeardownWarmDiskPlaceholder", err)
		}
		if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, placeholderPVCName, metav1.GetOptions{}); err != nil {
			t.Fatalf("deferred placeholder pvc was torn down by Confirm itself (err=%v), want it to survive until TeardownWarmDiskPlaceholder", err)
		}
		if gotPV.Annotations[testLabels().WarmDiskPlaceholderPodAnnotation] != placeholderPod {
			t.Fatalf("testLabels().WarmDiskPlaceholderPodAnnotation = %q after confirm, want it preserved for TeardownWarmDiskPlaceholder", gotPV.Annotations[testLabels().WarmDiskPlaceholderPodAnnotation])
		}

		kube.PrependReactor("update", "persistentvolumes", func(ktesting.Action) (bool, runtime.Object, error) {
			t.Fatalf("a replayed ConfirmWarmDiskClaimBound wrote to the PV")
			return false, nil, nil
		})
		wasWarm2, gotNode2, _, err := c.ConfirmWarmDiskClaimBound(ctx, boxPVC)
		if err != nil || !wasWarm2 || gotNode2 != node {
			t.Fatalf("replayed ConfirmWarmDiskClaimBound = (%v, %q, %v), want (true, %q, nil)", wasWarm2, gotNode2, err, node)
		}
		kube.ReactionChain = kube.ReactionChain[1:]
		if err := c.ReleaseWarmDiskPlaceholder(ctx, boxPVC); err != nil {
			t.Fatalf("ReleaseWarmDiskPlaceholder: %v", err)
		}
		if _, gotNode3, _, err := c.ConfirmWarmDiskClaimBound(ctx, boxPVC); err != nil || gotNode3 != "" {
			t.Fatalf("wake ConfirmWarmDiskClaimBound = (%q, %v), want no node pin after the release", gotNode3, err)
		}
	})

	t.Run("ClaimLost fails loudly instead of silently recreating a blank disk", func(t *testing.T) {
		const boxPVC, pvName = "bx-lost", "pv-lost"
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: boxPVC, Namespace: testNamespace, Labels: map[string]string{testLabels().WarmDiskAdoptedLabel: "true"}},
			Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: pvName},
			Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimLost},
		}
		c, _, _ := newTestClient(t, nil, []runtime.Object{pvc})

		wasWarm, _, _, err := c.ConfirmWarmDiskClaimBound(ctx, boxPVC)
		if !wasWarm || err == nil {
			t.Fatalf("ConfirmWarmDiskClaimBound = (%v, err=%v), want (true, non-nil)", wasWarm, err)
		}
		if errors.Is(err, ErrWarmDiskBindFailed) {
			t.Fatalf("ClaimLost must NOT wrap ErrWarmDiskBindFailed (that would route it into the recreate-a-blank-disk fallback, silently losing data): %v", err)
		}
	})

	t.Run("bind timeout deletes the box pvc and wraps ErrWarmDiskBindFailed", func(t *testing.T) {
		withFastClaimBindTiming(t)
		const boxPVC, pvName = "bx-timeout", "pv-timeout"
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: boxPVC, Namespace: testNamespace, Labels: map[string]string{testLabels().WarmDiskAdoptedLabel: "true"}},
			Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: pvName},
			Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending}, // never simulated to Bound
		}
		c, _, kube := newTestClient(t, nil, []runtime.Object{pvc, newAttachedPV(pvName)})

		wasWarm, _, _, err := c.ConfirmWarmDiskClaimBound(ctx, boxPVC)
		if !wasWarm || err == nil || !errors.Is(err, ErrWarmDiskBindFailed) {
			t.Fatalf("ConfirmWarmDiskClaimBound = (%v, err=%v), want (true, wraps ErrWarmDiskBindFailed)", wasWarm, err)
		}
		if _, getErr := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, boxPVC, metav1.GetOptions{}); !apierrors.IsNotFound(getErr) {
			t.Fatalf("box pvc still exists after a bind-timeout failure (err=%v) -- the caller's EnsureDisk fallback needs a clean name", getErr)
		}
	})
}

func TestTeardownWarmDiskPlaceholder(t *testing.T) {
	ctx := context.Background()

	t.Run("tears down the confirmed claim's placeholder and clears its annotations", func(t *testing.T) {
		const boxPVC, pvName, placeholderPod, placeholderPVCName = "bx-warm", "pv-warm", "example-warmpool-default-a", "example-warmpool-default-a-warmdisk"
		pv := claimedBy(newAttachedPV(pvName), boxPVC)
		pv.Annotations = map[string]string{
			testLabels().WarmDiskPlaceholderPodAnnotation: placeholderPod,
			testLabels().WarmDiskPlaceholderPVCAnnotation: placeholderPVCName,
			testLabels().WarmDiskClaimedAtAnnotation:      time.Now().UTC().Format(time.RFC3339Nano),
		}
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: boxPVC, Namespace: testNamespace, Labels: map[string]string{testLabels().WarmDiskAdoptedLabel: "true"}},
			Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: pvName},
			Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
		}
		c, _, kube := newTestClient(t, nil, []runtime.Object{
			pv, pvc,
			&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: placeholderPod, Namespace: testNamespace}},
			&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: placeholderPVCName, Namespace: testNamespace}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: pvName}},
		})

		if err := c.TeardownWarmDiskPlaceholder(ctx, boxPVC); err != nil {
			t.Fatalf("TeardownWarmDiskPlaceholder: %v", err)
		}
		if _, err := kube.CoreV1().Pods(testNamespace).Get(ctx, placeholderPod, metav1.GetOptions{}); err != nil {
			t.Fatalf("placeholder pod deleted (err=%v), want it left for scheduler preemption so the disk stays attached", err)
		}
		if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, placeholderPVCName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("placeholder pvc still exists (err=%v), want torn down", err)
		}
		gotPV, err := kube.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get pv: %v", err)
		}
		if gotPV.Annotations[testLabels().WarmDiskPlaceholderPodAnnotation] != placeholderPod {
			t.Fatalf("testLabels().WarmDiskPlaceholderPodAnnotation cleared by teardown, want kept for ReleaseWarmDiskPlaceholder")
		}
		if _, ok := gotPV.Annotations[testLabels().WarmDiskPlaceholderPVCAnnotation]; ok {
			t.Fatalf("testLabels().WarmDiskPlaceholderPVCAnnotation still set after teardown")
		}

		if err := c.TeardownWarmDiskPlaceholder(ctx, boxPVC); err != nil {
			t.Fatalf("second TeardownWarmDiskPlaceholder (idempotent replay): %v", err)
		}
	})

	t.Run("no-op for a PVC that never adopted a warm disk", func(t *testing.T) {
		c, _, _ := newTestClient(t, nil, []runtime.Object{
			&corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "bx-ordinary", Namespace: testNamespace},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-ordinary"},
			},
		})
		if err := c.TeardownWarmDiskPlaceholder(ctx, "bx-ordinary"); err != nil {
			t.Fatalf("TeardownWarmDiskPlaceholder on an ordinary box: %v", err)
		}
	})

	t.Run("no-op for a PVC that does not exist", func(t *testing.T) {
		c, _, _ := newTestClient(t, nil, nil)
		if err := c.TeardownWarmDiskPlaceholder(ctx, "bx-gone"); err != nil {
			t.Fatalf("TeardownWarmDiskPlaceholder on a missing pvc: %v", err)
		}
	})
}

func TestReleaseWarmDiskPlaceholder(t *testing.T) {
	ctx := context.Background()
	const boxPVC, pvName, placeholderPod = "bx-warm", "pv-warm", "example-warmpool-default-a"
	pv := claimedBy(newAttachedPV(pvName), boxPVC)
	pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
	pv.Annotations = map[string]string{testLabels().WarmDiskPlaceholderPodAnnotation: placeholderPod, testLabels().WarmDiskPlaceholderPodUIDAnnotation: "uid-a"}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: boxPVC, Namespace: testNamespace, Labels: map[string]string{testLabels().WarmDiskAdoptedLabel: "true"}},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: pvName},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	c, _, kube := newTestClient(t, nil, []runtime.Object{
		pv, pvc, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: placeholderPod, Namespace: testNamespace, UID: "uid-a"}},
	})

	for i := 0; i < 2; i++ {
		if err := c.ReleaseWarmDiskPlaceholder(ctx, boxPVC); err != nil {
			t.Fatalf("ReleaseWarmDiskPlaceholder #%d: %v", i, err)
		}
	}
	if _, err := kube.CoreV1().Pods(testNamespace).Get(ctx, placeholderPod, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("placeholder pod still exists (err=%v), want deleted", err)
	}
	got, err := kube.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pv: %v", err)
	}
	if got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete || got.Annotations[testLabels().WarmDiskPlaceholderPodAnnotation] != "" {
		t.Fatalf("pv = reclaim %v annotations %v, want disk untouched and pod annotation cleared", got.Spec.PersistentVolumeReclaimPolicy, got.Annotations)
	}
	if err := c.ReleaseWarmDiskPlaceholder(ctx, "bx-gone"); err != nil {
		t.Fatalf("missing pvc: %v", err)
	}
}

func TestReleaseWarmDiskPlaceholder_UnconfirmedClaimIsAbandoned(t *testing.T) {
	ctx := context.Background()
	const boxPVC, pvName, placeholderPod = "bx-warm", "pv-warm", "example-warmpool-default-a"
	pv := claimedBy(newAttachedPV(pvName), boxPVC)
	pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
	pv.Labels = map[string]string{testLabels().WarmDiskClaimedByLabel: "box_warm"}
	pv.Annotations = map[string]string{
		testLabels().WarmDiskNodeAnnotation: "node-a", testLabels().WarmDiskPlaceholderPodAnnotation: placeholderPod,
		testLabels().WarmDiskPlaceholderPodUIDAnnotation: "uid-a", testLabels().WarmDiskClaimedAtAnnotation: time.Now().UTC().Format(time.RFC3339Nano),
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: boxPVC, Namespace: testNamespace, Labels: map[string]string{testLabels().WarmDiskAdoptedLabel: "true"}},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: pvName},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	c, _, kube := newTestClient(t, nil, []runtime.Object{
		pv, pvc, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: placeholderPod, Namespace: testNamespace, UID: "uid-a"}},
	})
	if err := c.ReleaseWarmDiskPlaceholder(ctx, boxPVC); err != nil {
		t.Fatalf("ReleaseWarmDiskPlaceholder: %v", err)
	}
	got, err := kube.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pv: %v", err)
	}
	if got.Labels[testLabels().WarmDiskClaimedByLabel] != "" || got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete || len(got.Annotations) != 0 {
		t.Fatalf("pv = labels %v reclaim %v annotations %v, want the claim reverted", got.Labels, got.Spec.PersistentVolumeReclaimPolicy, got.Annotations)
	}
}

func TestReleaseWarmDiskPlaceholder_IdentityFenced(t *testing.T) {
	ctx := context.Background()
	const boxPVC, pvName, podName, placeholderPVC = "bx-warm", "pv-warm", "example-warmpool-default-a", "example-warmpool-default-a-warmdisk"
	for _, tc := range []struct {
		name        string
		podUID      types.UID
		pvcVolume   string
		wantPodGone bool
		wantPVCGone bool
	}{
		{"replacement pod with a new UID survives", "uid-new", pvName, false, true},
		{"placeholder pvc bound to another volume survives", "uid-a", "pv-other", true, false},
		{"claimed pod and pvc are deleted", "uid-a", pvName, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pv := claimedBy(newAttachedPV(pvName), boxPVC)
			pv.Annotations = map[string]string{
				testLabels().WarmDiskPlaceholderPodAnnotation:    podName,
				testLabels().WarmDiskPlaceholderPodUIDAnnotation: "uid-a",
				testLabels().WarmDiskPlaceholderPVCAnnotation:    placeholderPVC,
				testLabels().WarmDiskClaimedAtAnnotation:         time.Now().UTC().Format(time.RFC3339Nano),
			}
			boxClaim := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: boxPVC, Namespace: testNamespace, Labels: map[string]string{testLabels().WarmDiskAdoptedLabel: "true"}},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: pvName},
			}
			c, _, kube := newTestClient(t, nil, []runtime.Object{
				pv, boxClaim,
				&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: testNamespace, UID: tc.podUID}},
				&corev1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{Name: placeholderPVC, Namespace: testNamespace},
					Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: tc.pvcVolume},
				},
			})
			if err := c.ReleaseWarmDiskPlaceholder(ctx, boxPVC); err != nil {
				t.Fatalf("ReleaseWarmDiskPlaceholder: %v", err)
			}
			_, podErr := kube.CoreV1().Pods(testNamespace).Get(ctx, podName, metav1.GetOptions{})
			if gone := apierrors.IsNotFound(podErr); gone != tc.wantPodGone {
				t.Fatalf("placeholder pod gone = %v, want %v", gone, tc.wantPodGone)
			}
			_, pvcErr := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, placeholderPVC, metav1.GetOptions{})
			if gone := apierrors.IsNotFound(pvcErr); gone != tc.wantPVCGone {
				t.Fatalf("placeholder pvc gone = %v, want %v", gone, tc.wantPVCGone)
			}
			got, err := kube.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get pv: %v", err)
			}
			for _, k := range []string{testLabels().WarmDiskPlaceholderPodAnnotation, testLabels().WarmDiskPlaceholderPodUIDAnnotation, testLabels().WarmDiskPlaceholderPVCAnnotation} {
				if v, ok := got.Annotations[k]; ok {
					t.Fatalf("annotation %s = %q, want cleared", k, v)
				}
			}
		})
	}
}

func TestListClaimedWarmDiskPVs(t *testing.T) {
	ctx := context.Background()
	claimedAt := time.Now().Add(-20 * time.Minute).UTC()

	pending := newAttachedPV("pv-pending")
	pending.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
	pending.Labels = map[string]string{testLabels().WarmDiskClaimedByLabel: "box_pending"}
	pending.Annotations = map[string]string{testLabels().WarmDiskClaimedAtAnnotation: claimedAt.Format(time.RFC3339Nano)}

	confirmed := newAttachedPV("pv-confirmed") // label already cleared by a real confirm
	unrelated := newAttachedPV("pv-unrelated") // never claimed at all

	c, _, _ := newTestClient(t, nil, []runtime.Object{pending, confirmed, unrelated})

	got, err := c.ListClaimedWarmDiskPVs(ctx)
	if err != nil {
		t.Fatalf("ListClaimedWarmDiskPVs: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("claimed pvs = %d, want exactly 1: %+v", len(got), got)
	}
	if got[0].PVName != "pv-pending" || got[0].BoxID != "box_pending" {
		t.Fatalf("claimed pv = %+v, want PVName=pv-pending BoxID=box_pending", got[0])
	}
	if !got[0].ClaimedAt.Equal(claimedAt) {
		t.Fatalf("ClaimedAt = %v, want %v", got[0].ClaimedAt, claimedAt)
	}
}

func TestReleaseWarmDiskClaim(t *testing.T) {
	ctx := context.Background()
	const pvName, placeholderPod, placeholderPVCName = "pv-stale", "example-warmpool-default-a", "example-warmpool-default-a-warmdisk"

	pv := newAttachedPV(pvName)
	pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
	pv.Labels = map[string]string{testLabels().WarmDiskClaimedByLabel: "box_stale"}
	pv.Annotations = map[string]string{
		testLabels().WarmDiskNodeAnnotation:              "node-a",
		testLabels().WarmDiskPlaceholderPodAnnotation:    placeholderPod,
		testLabels().WarmDiskPlaceholderPodUIDAnnotation: "uid-a",
		testLabels().WarmDiskPlaceholderPVCAnnotation:    placeholderPVCName,
		testLabels().WarmDiskClaimedAtAnnotation:         time.Now().Add(-30 * time.Minute).UTC().Format(time.RFC3339Nano),
	}

	c, _, kube := newTestClient(t, nil, []runtime.Object{
		pv,
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: placeholderPod, Namespace: testNamespace, UID: "uid-a"}},
		&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: placeholderPVCName, Namespace: testNamespace}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: pvName}},
	})

	if err := c.ReleaseWarmDiskClaim(ctx, pvName); err != nil {
		t.Fatalf("ReleaseWarmDiskClaim: %v", err)
	}

	gotPV, err := kube.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pv: %v", err)
	}
	if gotPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
		t.Fatalf("reclaim policy = %v, want Delete", gotPV.Spec.PersistentVolumeReclaimPolicy)
	}
	if _, ok := gotPV.Labels[testLabels().WarmDiskClaimedByLabel]; ok {
		t.Fatalf("testLabels().WarmDiskClaimedByLabel still set after release")
	}
	if _, err := kube.CoreV1().Pods(testNamespace).Get(ctx, placeholderPod, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("stranded placeholder pod still exists after release (err=%v)", err)
	}
	if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, placeholderPVCName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("stranded placeholder pvc still exists after release (err=%v)", err)
	}

	if err := c.ReleaseWarmDiskClaim(ctx, pvName); err != nil {
		t.Fatalf("second ReleaseWarmDiskClaim (idempotent replay): %v", err)
	}
}

func TestReleaseWarmDiskPlaceholder_PodDeleteConflict(t *testing.T) {
	ctx := context.Background()
	const boxPVC, pvName, podName = "bx-warm", "pv-warm", "example-warmpool-default-a"
	for _, tc := range []struct {
		name         string
		conflicts    int
		wantErr      bool
		wantPodGone  bool
		wantMarkerOn bool
	}{
		{"one status-change conflict is retried", 1, false, true, false},
		{"persistent conflict keeps the markers", 100, true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pv := claimedBy(newAttachedPV(pvName), boxPVC)
			pv.Annotations = map[string]string{testLabels().WarmDiskPlaceholderPodAnnotation: podName, testLabels().WarmDiskPlaceholderPodUIDAnnotation: "uid-a"}
			boxClaim := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: boxPVC, Namespace: testNamespace, Labels: map[string]string{testLabels().WarmDiskAdoptedLabel: "true"}},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: pvName},
			}
			c, _, kube := newTestClient(t, nil, []runtime.Object{
				pv, boxClaim, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: testNamespace, UID: "uid-a"}},
			})
			left := tc.conflicts
			kube.PrependReactor("delete", "pods", func(ktesting.Action) (bool, runtime.Object, error) {
				if left == 0 {
					return false, nil, nil
				}
				left--
				return true, nil, apierrors.NewConflict(corev1.Resource("pods"), podName, errors.New("resourceVersion changed"))
			})
			err := c.ReleaseWarmDiskPlaceholder(ctx, boxPVC)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			_, podErr := kube.CoreV1().Pods(testNamespace).Get(ctx, podName, metav1.GetOptions{})
			if gone := apierrors.IsNotFound(podErr); gone != tc.wantPodGone {
				t.Fatalf("pod gone = %v, want %v", gone, tc.wantPodGone)
			}
			got, _ := kube.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
			if marker := got.Annotations[testLabels().WarmDiskPlaceholderPodAnnotation] != ""; marker != tc.wantMarkerOn {
				t.Fatalf("pod marker present = %v, want %v", marker, tc.wantMarkerOn)
			}
		})
	}
}

func TestListWarmDiskPlaceholderMarkers(t *testing.T) {
	ctx := context.Background()
	claimedAt := time.Date(2026, 10, 2, 12, 0, 0, 0, time.UTC)
	marked := func(name, claimRef string, ann map[string]string) *corev1.PersistentVolume {
		pv := claimedBy(newAttachedPV(name), claimRef)
		pv.Annotations = ann
		return pv
	}
	stamp := claimedAt.Format(time.RFC3339Nano)
	unconfirmed := marked("pv-unconfirmed", "bx-e", map[string]string{testLabels().WarmDiskPlaceholderPodAnnotation: "p", testLabels().WarmDiskPlaceholderPVCAnnotation: "p-warmdisk", testLabels().WarmDiskNodeAnnotation: "node-a"})
	unconfirmed.Labels = map[string]string{testLabels().WarmDiskClaimedByLabel: "box_e"}
	c, _, _ := newTestClient(t, nil, []runtime.Object{
		marked("pv-stranded-pod", "bx-a", map[string]string{testLabels().WarmDiskPlaceholderPodAnnotation: "p", testLabels().WarmDiskClaimedAtAnnotation: stamp}),
		marked("pv-stranded-pvc", "bx-b", map[string]string{testLabels().WarmDiskPlaceholderPVCAnnotation: "p-warmdisk"}),
		unconfirmed,
		marked("pv-released", "bx-c", map[string]string{testLabels().WarmDiskNodeAnnotation: "node-a"}),
		marked("pv-plain", "bx-d", nil),
	})
	got, err := c.ListWarmDiskPlaceholderMarkers(ctx)
	if err != nil {
		t.Fatalf("ListWarmDiskPlaceholderMarkers: %v", err)
	}
	want := map[string]time.Time{"bx-a": claimedAt, "bx-b": {}}
	if len(got) != len(want) {
		t.Fatalf("markers = %+v, want exactly %v", got, want)
	}
	for _, m := range got {
		if at, ok := want[m.BoxPVCName]; !ok || !m.ClaimedAt.Equal(at) {
			t.Fatalf("marker %+v not in %v", m, want)
		}
	}
}

func TestReleaseWarmDiskPlaceholder_SkipsDiskClaimedByAnotherBox(t *testing.T) {
	ctx := context.Background()
	const pvName, podName, placeholderPVC = "pv-x", "example-warmpool-default-a", "example-warmpool-default-a-warmdisk"
	for name, call := range map[string]func(*Client) error{
		"release":  func(c *Client) error { return c.ReleaseWarmDiskPlaceholder(ctx, "bx-a") },
		"teardown": func(c *Client) error { return c.TeardownWarmDiskPlaceholder(ctx, "bx-a") },
	} {
		t.Run(name, func(t *testing.T) {
			pv := claimedBy(newAttachedPV(pvName), "bx-b")
			pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
			pv.Labels = map[string]string{testLabels().WarmDiskClaimedByLabel: "box_b"}
			pv.Annotations = map[string]string{
				testLabels().WarmDiskPlaceholderPodAnnotation:    podName,
				testLabels().WarmDiskPlaceholderPodUIDAnnotation: "uid-a",
				testLabels().WarmDiskPlaceholderPVCAnnotation:    placeholderPVC,
				testLabels().WarmDiskNodeAnnotation:              "node-a",
			}
			staleBoxClaim := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "bx-a", Namespace: testNamespace, Labels: map[string]string{testLabels().WarmDiskAdoptedLabel: "true"}},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: pvName},
			}
			c, _, kube := newTestClient(t, nil, []runtime.Object{
				pv, staleBoxClaim,
				&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: testNamespace, UID: "uid-a"}},
				&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: placeholderPVC, Namespace: testNamespace}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: pvName}},
			})
			if err := call(c); err != nil {
				t.Fatalf("call: %v", err)
			}
			if _, err := kube.CoreV1().Pods(testNamespace).Get(ctx, podName, metav1.GetOptions{}); err != nil {
				t.Fatalf("box B's placeholder pod deleted: %v", err)
			}
			if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, placeholderPVC, metav1.GetOptions{}); err != nil {
				t.Fatalf("box B's placeholder pvc deleted: %v", err)
			}
			got, _ := kube.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
			if got.Labels[testLabels().WarmDiskClaimedByLabel] != "box_b" || got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain || !reflect.DeepEqual(got.Annotations, pv.Annotations) {
				t.Fatalf("box B's claim changed: labels %v reclaim %v annotations %v", got.Labels, got.Spec.PersistentVolumeReclaimPolicy, got.Annotations)
			}
		})
	}
}

func TestClaimWarmDisk_FailureAfterStep4DeletesBoxPVC(t *testing.T) {
	ctx := context.Background()
	const podName, pvName, boxPVC = "example-warmpool-default-a", "pv-a", "bx-a"
	candidate := WarmDiskCandidate{PodName: podName, NodeName: "node-a", PVCName: podName + "-warmdisk", PVName: pvName}
	for _, tc := range []struct {
		name          string
		failPVCDelete bool
		wantPVCGone   bool
		wantReverted  bool
	}{
		{"box pvc deleted and claim reverted", false, true, true},
		{"undeletable box pvc keeps the claim label for the reconciler", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _, kube := newTestClient(t, nil, []runtime.Object{
				&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: testNamespace}}, newCandidatePVC(candidate.PVCName, pvName, nil), claimedBy(newAttachedPV(pvName), candidate.PVCName),
			})
			gets := 0
			kube.PrependReactor("get", "persistentvolumes", func(ktesting.Action) (bool, runtime.Object, error) {
				gets++
				if gets == 2 {
					return true, nil, errors.New("apiserver unavailable")
				}
				return false, nil, nil
			})
			if tc.failPVCDelete {
				kube.PrependReactor("delete", "persistentvolumeclaims", func(ktesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("delete refused")
				})
			}
			if ok, err := c.ClaimWarmDisk(ctx, candidate, "box_a", boxPVC, "example-hyperdisk-balanced", 50); ok || err == nil {
				t.Fatalf("ClaimWarmDisk = %v, %v; want false, error", ok, err)
			}
			kube.ClearActions()
			_, pvcErr := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, boxPVC, metav1.GetOptions{})
			if gone := apierrors.IsNotFound(pvcErr); gone != tc.wantPVCGone {
				t.Fatalf("box pvc gone = %v, want %v", gone, tc.wantPVCGone)
			}
			got, _ := kube.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
			if reverted := got.Labels[testLabels().WarmDiskClaimedByLabel] == ""; reverted != tc.wantReverted {
				t.Fatalf("claim reverted = %v, want %v (labels %v)", reverted, tc.wantReverted, got.Labels)
			}
		})
	}
}

func TestWarmDiskCleanupContext_SurvivesExpiredParent(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	cancel()
	ctx, stop := warmDiskCleanupContext(parent)
	defer stop()
	if err := ctx.Err(); err != nil {
		t.Fatalf("cleanup context err = %v, want live: a revert on the expired claim deadline never lands", err)
	}
	if _, ok := ctx.Deadline(); !ok {
		t.Fatal("cleanup context has no deadline of its own")
	}
}

func TestReleaseWarmDiskClaim_IdentityFenced(t *testing.T) {
	ctx := context.Background()
	const pvName, podName, placeholderPVC = "pv-stale", "example-warmpool-default-a", "example-warmpool-default-a-warmdisk"
	pv := claimedBy(newAttachedPV(pvName), placeholderPVC)
	pv.Labels = map[string]string{testLabels().WarmDiskClaimedByLabel: "box_stale"}
	pv.Annotations = map[string]string{
		testLabels().WarmDiskPlaceholderPodAnnotation:    podName,
		testLabels().WarmDiskPlaceholderPodUIDAnnotation: "uid-a",
		testLabels().WarmDiskPlaceholderPVCAnnotation:    placeholderPVC,
	}
	c, _, kube := newTestClient(t, nil, []runtime.Object{
		pv,
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: testNamespace, UID: "uid-new"}},
		&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: placeholderPVC, Namespace: testNamespace}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv-other"}},
	})
	if err := c.ReleaseWarmDiskClaim(ctx, pvName); err != nil {
		t.Fatalf("ReleaseWarmDiskClaim: %v", err)
	}
	if _, err := kube.CoreV1().Pods(testNamespace).Get(ctx, podName, metav1.GetOptions{}); err != nil {
		t.Fatalf("replacement pod with a new UID deleted: %v", err)
	}
	if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, placeholderPVC, metav1.GetOptions{}); err != nil {
		t.Fatalf("placeholder pvc bound to another volume deleted: %v", err)
	}
}
