package cluster

import (
	"context"
	"errors"
	"strconv"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

func TestEnsureDisk_CreatesWhenAbsent(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	ref, err := c.EnsureDisk(context.Background(), "box1", 10, "", testFence())
	if err != nil {
		t.Fatalf("EnsureDisk: %v", err)
	}
	if ref != "box1" {
		t.Errorf("diskRef = %q, want box1", ref)
	}
	pvc, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "box1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected PVC to exist: %v", err)
	}
	if pvc.Spec.Resources.Requests.Storage().Value() != 10*1024*1024*1024 {
		t.Errorf("PVC size = %v, want 10Gi", pvc.Spec.Resources.Requests.Storage())
	}
}

func TestEnsureDisk_IdempotentWhenPresent(t *testing.T) {
	existing := buildPVC("box1", testNamespace, "", 10)
	c, _, _ := newTestClient(t, nil, []runtime.Object{existing})
	ref, err := c.EnsureDisk(context.Background(), "box1", 10, "", testFence())
	if err != nil {
		t.Fatalf("EnsureDisk on existing PVC: %v", err)
	}
	if ref != "box1" {
		t.Errorf("diskRef = %q, want box1", ref)
	}
}

func TestEnsureDisk_WakeReusesExistingAdoptedDiskPVCInsteadOfRecreating(t *testing.T) {
	const adoptedName = "golden-workspace-example-goldenpool-web-arm64-us-central1-abcde"
	existing := buildPVC(adoptedName, testNamespace, "", 20)
	existing.UID = "test-adopted-pvc-uid"
	existing.Annotations = map[string]string{"test-marker": "real-box-data"}
	c, _, kube := newTestClient(t, nil, []runtime.Object{existing})
	before, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), adoptedName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get seeded pvc: %v", err)
	}

	ref, err := c.EnsureDisk(context.Background(), adoptedName, 20, "", testFence())
	if err != nil {
		t.Fatalf("EnsureDisk (wake confirm) on an adopted box's existing pvc: %v", err)
	}
	if ref != adoptedName {
		t.Fatalf("diskRef = %q, want %q", ref, adoptedName)
	}

	after, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), adoptedName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pvc after EnsureDisk: %v", err)
	}
	if after.UID != before.UID {
		t.Fatalf("pvc %q was replaced (uid %q -> %q) instead of reused -- wake recreated the adopted box's disk under the same name", adoptedName, before.UID, after.UID)
	}
	if after.Annotations["test-marker"] != "real-box-data" {
		t.Fatalf("pvc %q lost its marker annotation (annotations = %v) -- wake recreated the adopted box's disk instead of reusing it", adoptedName, after.Annotations)
	}
}

func TestEnsureDisk_IdempotentWhenExistingIsLarger(t *testing.T) {
	existing := buildPVC("box1", testNamespace, "", 20)
	c, _, _ := newTestClient(t, nil, []runtime.Object{existing})
	if _, err := c.EnsureDisk(context.Background(), "box1", 10, "", testFence()); err != nil {
		t.Fatalf("EnsureDisk requesting 10Gi against an existing 20Gi disk: %v", err)
	}
}

func TestEnsureDisk_ExistingDiskTooSmall(t *testing.T) {
	existing := buildPVC("box1", testNamespace, "", 5)
	c, _, _ := newTestClient(t, nil, []runtime.Object{existing})
	_, err := c.EnsureDisk(context.Background(), "box1", 10, "", testFence())
	if !errors.Is(err, ErrDiskTooSmall) {
		t.Fatalf("EnsureDisk: err = %v, want ErrDiskTooSmall", err)
	}
}

func TestEnsureDisk_ZeroSizeNeverSubmitsCreate(t *testing.T) {
	existing := buildPVC("box1", testNamespace, "", 10)
	c, _, kube := newTestClient(t, nil, []runtime.Object{existing})

	createCalls := 0
	kube.PrependReactor("create", "persistentvolumeclaims", func(action ktesting.Action) (bool, runtime.Object, error) {
		createCalls++
		return false, nil, nil // let the fake's default reactor chain still handle it
	})

	ref, err := c.EnsureDisk(context.Background(), "box1", 0, "", testFence())
	if err != nil {
		t.Fatalf("EnsureDisk(sizeGiB=0) against an existing disk: %v", err)
	}
	if ref != "box1" {
		t.Errorf("diskRef = %q, want box1", ref)
	}
	if createCalls != 0 {
		t.Fatalf("Create was called %d times for sizeGiB=0 — a zero-quantity storage request must never be submitted (a real apiserver rejects it with 400 Invalid, which this fake cannot reproduce)", createCalls)
	}
}

func TestEnsureDisk_ZeroSizeNoExistingDisk_ReturnsClearError(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)

	createCalls := 0
	kube.PrependReactor("create", "persistentvolumeclaims", func(action ktesting.Action) (bool, runtime.Object, error) {
		createCalls++
		return false, nil, nil
	})

	_, err := c.EnsureDisk(context.Background(), "box1", 0, "", testFence())
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("EnsureDisk(sizeGiB=0, no existing disk): err = %v, want ErrNotFound", err)
	}
	if createCalls != 0 {
		t.Fatalf("Create was called %d times for sizeGiB=0 — must never submit a zero-quantity storage request", createCalls)
	}
}

const (
	earlierToken = "spawn_01aaaaaaaaaaaaaaaaaaaaaaaa"
	myToken      = "spawn_02bbbbbbbbbbbbbbbbbbbbbbbb"
	laterToken   = "spawn_03cccccccccccccccccccccccc"

	contractBoxID = "box_01h455vb4pex5vsknk084sn02q"
)

func TestClient_ResolveServiceClusterIP(t *testing.T) {
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "gatekeeper", Namespace: "example"},
		Spec:       corev1.ServiceSpec{ClusterIP: "10.80.3.4"},
	}
	c, _, _ := newTestClient(t, nil, []runtime.Object{svc})

	got, err := c.ResolveServiceClusterIP(context.Background(), "example", "gatekeeper")
	if err != nil {
		t.Fatalf("ResolveServiceClusterIP: %v", err)
	}
	if got != "10.80.3.4" {
		t.Fatalf("got %q, want %q", got, "10.80.3.4")
	}
}

func TestClient_ResolveServiceClusterIP_NotFound(t *testing.T) {
	c, _, _ := newTestClient(t, nil, nil)

	if _, err := c.ResolveServiceClusterIP(context.Background(), "example", "gatekeeper"); err == nil {
		t.Fatal("ResolveServiceClusterIP: got nil error for a missing Service, want an error")
	}
}

func epochLabels(token string, epoch int64) map[string]string {
	labels := map[string]string{testLabels().SpawnTokenLabel: token}
	if epoch > 0 {
		labels[testLabels().ClaimEpochLabel] = strconv.FormatInt(epoch, 10)
	}
	return labels
}
