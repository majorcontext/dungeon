package cluster

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/majorcontext/dungeon/sandbox"
)

// DeleteSandbox must never delete the PVC: a box disk survives every hibernate.
func TestDeleteSandbox_NeverDeletesDisk(t *testing.T) {
	pod := newPodObject("box1", "uid-1", corev1.PodRunning, "10.0.0.1")
	pvc := buildPVC("box1", testNamespace, "", 10)
	c, _, kube := newTestClient(t, nil, []runtime.Object{pod, pvc})

	if err := c.DeleteSandbox(context.Background(), "box1", testFence()); err != nil {
		t.Fatalf("DeleteSandbox: %v", err)
	}

	if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "box1", metav1.GetOptions{}); err != nil {
		t.Fatalf("PVC missing after DeleteSandbox, want it to survive: %v", err)
	}
}

func TestDiskStorageClass_EmptyOverrideUsesFleetDefault(t *testing.T) {
	c := &Client{DiskStorageClass: "standard-rwo", naming: testNaming(), labels: testLabels()}
	if got := c.diskStorageClass(""); got != "standard-rwo" {
		t.Errorf("diskStorageClass(\"\") = %q, want the fleet default %q", got, "standard-rwo")
	}
}

func TestDiskStorageClass_OverrideWinsOverFleetDefault(t *testing.T) {
	c := &Client{DiskStorageClass: "standard-rwo", naming: testNaming(), labels: testLabels()}
	if got := c.diskStorageClass("example-hyperdisk-balanced"); got != "example-hyperdisk-balanced" {
		t.Errorf("diskStorageClass(override) = %q, want the override %q", got, "example-hyperdisk-balanced")
	}
}

func TestEnsureDisk_StorageClassOverride_CreatesPVCOnTheOverriddenClass(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	c.DiskStorageClass = "standard-rwo"

	if _, err := c.EnsureDisk(context.Background(), "box1", 10, "example-hyperdisk-balanced", testFence()); err != nil {
		t.Fatalf("EnsureDisk: %v", err)
	}
	pvc, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "box1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected PVC to exist: %v", err)
	}
	if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != "example-hyperdisk-balanced" {
		t.Errorf("PVC StorageClassName = %v, want example-hyperdisk-balanced", pvc.Spec.StorageClassName)
	}
}

func TestEnsureDisk_NoOverride_CreatesPVCOnTheFleetClass(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	c.DiskStorageClass = "standard-rwo"

	if _, err := c.EnsureDisk(context.Background(), "box1", 10, "", testFence()); err != nil {
		t.Fatalf("EnsureDisk: %v", err)
	}
	pvc, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "box1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected PVC to exist: %v", err)
	}
	if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != "standard-rwo" {
		t.Errorf("PVC StorageClassName = %v, want standard-rwo (the fleet default)", pvc.Spec.StorageClassName)
	}
}

func TestDeleteDisk_DeletesExisting(t *testing.T) {
	existing := buildPVC("box1", testNamespace, "", 10)
	c, _, kube := newTestClient(t, nil, []runtime.Object{existing})

	if err := c.DeleteDisk(context.Background(), "box1", testFence()); err != nil {
		t.Fatalf("DeleteDisk: %v", err)
	}

	_, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "box1", metav1.GetOptions{})
	if err == nil {
		t.Fatal("expected PVC to be gone after DeleteDisk")
	}
}

func TestDeleteDisk_AbsentIsSuccess(t *testing.T) {
	c, _, _ := newTestClient(t, nil, nil)

	if err := c.DeleteDisk(context.Background(), "box-does-not-exist", testFence()); err != nil {
		t.Fatalf("DeleteDisk on an absent PVC: want nil, got %v", err)
	}
}

func TestDeleteDisk_OtherAPIErrorIsWrapped(t *testing.T) {
	existing := buildPVC("box1", testNamespace, "", 10)
	c, _, kube := newTestClient(t, nil, []runtime.Object{existing})

	wantErr := errors.New("apiserver unavailable")
	kube.PrependReactor("delete", "persistentvolumeclaims", func(action ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, wantErr
	})

	err := c.DeleteDisk(context.Background(), "box1", testFence())
	if err == nil {
		t.Fatal("DeleteDisk: want error, got nil")
	}
}

func TestDeleteUnboundGoldenCreateDisk_DeletesUnboundGoldenSourcedPVC(t *testing.T) {
	pvc := buildGoldenPVC("bx-box1", testNamespace, "", 20, "golden-web-arm64-us-central1-1")
	c, _, kube := newTestClient(t, nil, []runtime.Object{pvc})

	if err := deleteUnboundGoldenCreateDisk(c, "bx-box1"); err != nil {
		t.Fatalf("DeleteUnboundGoldenCreateDisk: %v", err)
	}

	if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "bx-box1", metav1.GetOptions{}); err == nil {
		t.Fatal("expected the unbound golden-sourced PVC to be deleted")
	}
}

func TestDeleteUnboundGoldenCreateDisk_BoundPVCUntouched(t *testing.T) {
	pvc := buildGoldenPVC("bx-box1", testNamespace, "", 20, "golden-web-arm64-us-central1-1")
	pvc.Status.Phase = corev1.ClaimBound
	pvc.Spec.VolumeName = "pv-bx-box1"
	c, _, kube := newTestClient(t, nil, []runtime.Object{pvc})

	if err := deleteUnboundGoldenCreateDisk(c, "bx-box1"); err != nil {
		t.Fatalf("DeleteUnboundGoldenCreateDisk: %v", err)
	}

	if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "bx-box1", metav1.GetOptions{}); err != nil {
		t.Fatalf("Bound PVC deleted, want it to survive untouched: %v", err)
	}
}

func TestDeleteUnboundGoldenCreateDisk_NonGoldenSourcedPVCUntouched(t *testing.T) {
	pvc := buildPVC("bx-box1", testNamespace, "", 20)
	c, _, kube := newTestClient(t, nil, []runtime.Object{pvc})

	if err := deleteUnboundGoldenCreateDisk(c, "bx-box1"); err != nil {
		t.Fatalf("DeleteUnboundGoldenCreateDisk: %v", err)
	}

	if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "bx-box1", metav1.GetOptions{}); err != nil {
		t.Fatalf("non-golden PVC deleted, want it to survive untouched: %v", err)
	}
}

func TestDeleteUnboundGoldenCreateDisk_PodReferencingPVCUntouched(t *testing.T) {
	pvc := buildGoldenPVC("bx-box1", testNamespace, "", 20, "golden-web-arm64-us-central1-1")
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "some-pod", Namespace: testNamespace},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "workspace",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "bx-box1"},
				},
			}},
		},
	}
	c, _, kube := newTestClient(t, nil, []runtime.Object{pvc, pod})

	if err := deleteUnboundGoldenCreateDisk(c, "bx-box1"); err != nil {
		t.Fatalf("DeleteUnboundGoldenCreateDisk: %v", err)
	}

	if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "bx-box1", metav1.GetOptions{}); err != nil {
		t.Fatalf("pod-referenced PVC deleted, want it to survive untouched: %v", err)
	}
}

func TestDeleteUnboundGoldenCreateDisk_AbsentIsSuccess(t *testing.T) {
	c, _, _ := newTestClient(t, nil, nil)

	if err := deleteUnboundGoldenCreateDisk(c, "bx-does-not-exist"); err != nil {
		t.Fatalf("DeleteUnboundGoldenCreateDisk on an absent PVC: want nil, got %v", err)
	}
}

func deleteUnboundGoldenCreateDisk(c *Client, name string) error {
	st, err := c.ConfirmDisk(context.Background(), name, sandbox.Fence{})
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil || st.Pin == nil {
		return err
	}
	if err := c.DeletePinned(context.Background(), *st.Pin, sandbox.Fence{}); err != nil && !errors.Is(err, sandbox.ErrFenced) {
		return err
	}
	return nil
}

func TestDeletePinned_CreationPinNeedsTheAttemptsFenceAndVersion(t *testing.T) {
	older, newer := sandbox.Fence{Epoch: 2, Token: "a"}, sandbox.Fence{Epoch: 3, Token: "b"}
	for _, tc := range []struct {
		name     string
		touch    func(c *Client, kube *kubefake.Clientset)
		wantGone bool
	}{
		{"nothing changed", func(*Client, *kubefake.Clientset) {}, true},
		{"a replacement raised the epoch", func(c *Client, _ *kubefake.Clientset) {
			if _, err := c.EnsureDiskPinned(context.Background(), "bx-box1", 20, "", newer); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"the version moved", func(_ *Client, kube *kubefake.Clientset) {
			pvc, _ := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "bx-box1", metav1.GetOptions{})
			pvc.ResourceVersion = "2"
			if _, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Update(context.Background(), pvc, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := buildGoldenPVC("bx-box1", testNamespace, "", 20, "golden-web-arm64-us-central1-1")
			pvc.ResourceVersion = "1"
			c, _, kube := newTestClient(t, nil, []runtime.Object{pvc})
			pin, err := c.EnsureDiskPinned(context.Background(), "bx-box1", 20, "", older)
			if err != nil || pin == nil {
				t.Fatalf("pin = %v, err = %v; want a pin", pin, err)
			}
			tc.touch(c, kube)
			err = c.DeletePinned(context.Background(), *pin, older)
			_, getErr := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "bx-box1", metav1.GetOptions{})
			if gone := apierrors.IsNotFound(getErr); gone != tc.wantGone || tc.wantGone != (err == nil) || !tc.wantGone && !errors.Is(err, sandbox.ErrFenced) {
				t.Fatalf("err = %v, disk gone = %v; want gone = %v and sandbox.ErrFenced when it stays", err, gone, tc.wantGone)
			}
		})
	}
}
