package cluster

import (
	"context"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
)

func TestDeleteBoxDiskAnchor_AbsentAnchorIsSuccess(t *testing.T) {
	c, _, _ := newTestClient(t, nil, nil)
	if err := c.DeleteBoxDiskAnchor(context.Background(), "bx-box1"); err != nil {
		t.Fatalf("DeleteBoxDiskAnchor on an absent anchor: err = %v, want nil", err)
	}
}

func TestListOrphanedBoxDiskAnchors_ReportsOnlyAnchorsOwningNothing(t *testing.T) {
	ctx := context.Background()
	c, _, kube := newTestClient(t, nil, nil)

	for _, claim := range []string{"bx-owner", "bx-orphan", "bx-stale"} {
		anchor := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: boxDiskAnchorName(claim), Labels: map[string]string{testLabels().BoxDiskAnchorLabel: claim}}}
		if _, err := kube.CoreV1().ConfigMaps(testNamespace).Create(ctx, anchor, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create anchor %q: %v", claim, err)
		}
	}
	ownerAnchor, err := kube.CoreV1().ConfigMaps(testNamespace).Get(ctx, boxDiskAnchorName("bx-owner"), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get the owning anchor: %v", err)
	}
	seedPVCOwnedBy(t, kube, "owned-pvc", ownerAnchor.Name, ownerAnchor.UID)
	seedPVCOwnedBy(t, kube, "stale-pvc", boxDiskAnchorName("bx-stale"), types.UID("a-deleted-anchors-uid"))
	seedPVCOwnedBy(t, kube, "unowned-pvc", "", "")

	got, err := c.ListOrphanedBoxDiskAnchors(ctx)
	if err != nil {
		t.Fatalf("ListOrphanedBoxDiskAnchors: %v", err)
	}
	slices.Sort(got)
	want := []string{"bx-orphan", "bx-stale"}
	if !slices.Equal(got, want) {
		t.Fatalf("orphaned anchors = %v, want %v -- bx-owner still owns a live pvc, and bx-stale is referenced only under a uid that no longer exists", got, want)
	}
}

func seedPVCOwnedBy(t *testing.T, kube *kubefake.Clientset, pvcName, ownerName string, ownerUID types.UID) {
	t.Helper()
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: testNamespace,
			UID:       types.UID(pvcName + "-uid"),
		},
	}
	if ownerName != "" {
		pvc.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: "v1",
			Kind:       "ConfigMap",
			Name:       ownerName,
			UID:        ownerUID,
			Controller: ptr.To(true),
		}}
	}
	if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Create(context.Background(), pvc, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed pvc %q: %v", pvcName, err)
	}
}
