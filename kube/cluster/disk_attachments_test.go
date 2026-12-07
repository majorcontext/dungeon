package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

func strptr(s string) *string { return &s }

func microTime(t time.Time) *metav1.MicroTime {
	m := metav1.NewMicroTime(t)
	return &m
}

func boxVA(vaName, pvName, pvcName, node string) (*storagev1.VolumeAttachment, *corev1.PersistentVolume) {
	va := &storagev1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: vaName},
		Spec: storagev1.VolumeAttachmentSpec{
			Attacher: "pd.csi.storage.gke.io",
			NodeName: node,
			Source:   storagev1.VolumeAttachmentSource{PersistentVolumeName: strptr(pvName)},
		},
	}
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: pvName},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{Namespace: testNamespace, Name: pvcName},
		},
	}
	return va, pv
}

func nodeObj(name string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
}

func leaseObj(node string, renewed time.Time) *coordinationv1.Lease {
	return &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: node, Namespace: nodeLeaseNamespace},
		Spec:       coordinationv1.LeaseSpec{RenewTime: microTime(renewed)},
	}
}

func TestListDiskAttachments_PresentNodeWithLease(t *testing.T) {
	renewed := time.Date(2026, 8, 11, 17, 30, 0, 0, time.UTC)
	va, pv := boxVA("va-1", "pvc-uuid-1", "bx-alpha", "node-a")
	c, _, _ := newTestClient(t, nil, []runtime.Object{va, pv, nodeObj("node-a"), leaseObj("node-a", renewed)})

	got, err := c.ListDiskAttachments(context.Background())
	if err != nil {
		t.Fatalf("ListDiskAttachments: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("got %d attachments, want 1", len(got))
	}
	d := got[0]
	if d.DiskName != "bx-alpha" || d.NodeName != "node-a" {
		t.Errorf("mapping wrong: %+v", d)
	}
	if !d.NodePresent {
		t.Errorf("NodePresent = false, want true")
	}
	if !d.LeaseRenewedAt.Equal(renewed) {
		t.Errorf("LeaseRenewedAt = %v, want %v", d.LeaseRenewedAt, renewed)
	}
}

func TestListDiskAttachments_NodeAbsent(t *testing.T) {
	va, pv := boxVA("va-2", "pvc-uuid-2", "bx-bravo", "node-gone")
	c, _, _ := newTestClient(t, nil, []runtime.Object{va, pv}) // no Node, no Lease

	got, err := c.ListDiskAttachments(context.Background())
	if err != nil {
		t.Fatalf("ListDiskAttachments: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("got %d attachments, want 1", len(got))
	}
	if got[0].NodePresent {
		t.Errorf("NodePresent = true, want false (node object absent)")
	}
	if !got[0].LeaseRenewedAt.IsZero() {
		t.Errorf("LeaseRenewedAt = %v, want zero", got[0].LeaseRenewedAt)
	}
}

func TestListDiskAttachments_PresentNodeNoLease(t *testing.T) {
	va, pv := boxVA("va-3", "pvc-uuid-3", "bx-charlie", "node-c")
	c, _, _ := newTestClient(t, nil, []runtime.Object{va, pv, nodeObj("node-c")}) // no Lease

	got, err := c.ListDiskAttachments(context.Background())
	if err != nil {
		t.Fatalf("ListDiskAttachments: %v", err)
	}
	if len(got) != 1 || !got[0].NodePresent || !got[0].LeaseRenewedAt.IsZero() {
		t.Fatalf("got %+v, want one present node with zero lease time", got)
	}
}

func TestListDiskAttachments_SkipsNonBoxAndForeignNamespace(t *testing.T) {
	boxV, boxPV := boxVA("va-box", "pv-box", "bx-delta", "node-d")

	nonBoxVA := &storagev1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: "va-other"},
		Spec: storagev1.VolumeAttachmentSpec{
			NodeName: "node-d",
			Source:   storagev1.VolumeAttachmentSource{PersistentVolumeName: strptr("pv-other")},
		},
	}
	nonBoxPV := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-other"},
		Spec:       corev1.PersistentVolumeSpec{ClaimRef: &corev1.ObjectReference{Namespace: testNamespace, Name: "some-other-pvc"}},
	}
	foreignVA := &storagev1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: "va-foreign"},
		Spec: storagev1.VolumeAttachmentSpec{
			NodeName: "node-d",
			Source:   storagev1.VolumeAttachmentSource{PersistentVolumeName: strptr("pv-foreign")},
		},
	}
	foreignPV := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-foreign"},
		Spec:       corev1.PersistentVolumeSpec{ClaimRef: &corev1.ObjectReference{Namespace: "other-ns", Name: "bx-delta"}},
	}

	c, _, _ := newTestClient(t, nil, []runtime.Object{boxV, boxPV, nonBoxVA, nonBoxPV, foreignVA, foreignPV, nodeObj("node-d")})

	got, err := c.ListDiskAttachments(context.Background())
	if err != nil {
		t.Fatalf("ListDiskAttachments: %v", err)
	}
	if len(got) != 1 || got[0].DiskName != "bx-delta" {
		t.Fatalf("got %+v, want only bx-delta", got)
	}
}

// A non-NotFound Node Get error must surface, never read as "node gone", or a
// blip would detach a healthy disk.
func TestNodeLivenessFacts_TransientNodeGetError_Propagates(t *testing.T) {
	va, pv := boxVA("va-4", "pvc-uuid-4", "bx-echo", "node-e")
	c, _, kube := newTestClient(t, nil, []runtime.Object{va, pv, nodeObj("node-e")})

	kube.PrependReactor("get", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver temporarily unavailable")
	})

	_, err := c.ListDiskAttachments(context.Background())
	if err == nil {
		t.Fatal("expected a transient Node Get error to propagate, got nil (a live node could be misread as gone)")
	}
}

func TestNodeLivenessFacts_TransientLeaseGetError_Propagates(t *testing.T) {
	va, pv := boxVA("va-5", "pvc-uuid-5", "bx-foxtrot", "node-f")
	c, _, kube := newTestClient(t, nil, []runtime.Object{va, pv, nodeObj("node-f")})

	kube.PrependReactor("get", "leases", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver temporarily unavailable")
	})

	_, err := c.ListDiskAttachments(context.Background())
	if err == nil {
		t.Fatal("expected a transient Lease Get error to propagate, got nil")
	}
}

func TestListDiskAttachments_ListError_Propagates(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	kube.PrependReactor("list", "volumeattachments", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("boom")
	})
	if _, err := c.ListDiskAttachments(context.Background()); err == nil {
		t.Fatal("expected list error to propagate")
	}
}

func TestDiskAttachmentNode_FollowsAnyClaimToItsVolume(t *testing.T) {
	const golden = "golden-workspace-example-goldenpool-us-east5-large-vrzrd"
	goldenVA, goldenPV := boxVA("va-gold", "pv-gold", golden, "node-a")
	otherVA, otherPV := boxVA("va-other", "pv-other", "bx-other", "node-b")
	pvc := func(name, volume string) *corev1.PersistentVolumeClaim {
		return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: volume}}
	}
	c, _, _ := newTestClient(t, nil, []runtime.Object{goldenVA, goldenPV, otherVA, otherPV,
		pvc(golden, "pv-gold"), pvc("bx-other", "pv-other"), pvc("bx-detached", "pv-detached"), pvc("bx-unbound", "")})
	for pvcName, want := range map[string]string{golden: "node-a", "bx-detached": "", "bx-unbound": "", "bx-missing": ""} {
		if got, err := c.DiskAttachmentNode(context.Background(), pvcName); err != nil || got != want {
			t.Errorf("DiskAttachmentNode(%q) = (%q, %v), want %q", pvcName, got, err, want)
		}
	}
}
