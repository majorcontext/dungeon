package cluster

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

func withFastClaimBindTiming(t *testing.T) {
	t.Helper()
	origInterval, origNudge, origTimeout := claimBindPollInterval, claimBindNudgeInterval, claimBindTimeout
	claimBindPollInterval = 2 * time.Millisecond
	claimBindNudgeInterval = 5 * time.Millisecond
	claimBindTimeout = 50 * time.Millisecond
	t.Cleanup(func() {
		claimBindPollInterval, claimBindNudgeInterval, claimBindTimeout = origInterval, origNudge, origTimeout
	})
}

func TestPoolPlaceholderRateLimited(t *testing.T) {
	ctx := context.Background()

	t.Run("not found", func(t *testing.T) {
		c, _, _ := newTestClient(t, nil, nil)
		rateLimited, err := c.PoolPlaceholderRateLimited(ctx, "bxdp-missing")
		if err != nil {
			t.Fatalf("PoolPlaceholderRateLimited on a missing placeholder: %v", err)
		}
		if rateLimited {
			t.Fatalf("rateLimited = true on a missing placeholder")
		}
	})

	t.Run("pending with no events", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "bxdp-quiet", Namespace: testNamespace, UID: "uid-quiet"},
			Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
		}
		c, _, _ := newTestClient(t, nil, []runtime.Object{pvc})
		rateLimited, err := c.PoolPlaceholderRateLimited(ctx, "bxdp-quiet")
		if err != nil {
			t.Fatalf("PoolPlaceholderRateLimited: %v", err)
		}
		if rateLimited {
			t.Fatalf("rateLimited = true with no events at all")
		}
	})

	t.Run("rate-limited via error code", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "bxdp-coded", Namespace: testNamespace, UID: "uid-coded"},
			Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
		}
		ev := &corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{Name: "bxdp-coded.evt1", Namespace: testNamespace},
			InvolvedObject: corev1.ObjectReference{UID: "uid-coded"},
			Type:           corev1.EventTypeWarning,
			Message:        `rpc error: code = ResourceExhausted desc = RESOURCE_OPERATION_RATE_EXCEEDED`,
		}
		c, _, _ := newTestClient(t, nil, []runtime.Object{pvc, ev})
		rateLimited, err := c.PoolPlaceholderRateLimited(ctx, "bxdp-coded")
		if err != nil {
			t.Fatalf("PoolPlaceholderRateLimited: %v", err)
		}
		if !rateLimited {
			t.Fatalf("rateLimited = false with a Warning event carrying RESOURCE_OPERATION_RATE_EXCEEDED")
		}
	})

	t.Run("rate-limited via human message", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "bxdp-msg", Namespace: testNamespace, UID: "uid-msg"},
			Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
		}
		ev := &corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{Name: "bxdp-msg.evt1", Namespace: testNamespace},
			InvolvedObject: corev1.ObjectReference{UID: "uid-msg"},
			Type:           corev1.EventTypeWarning,
			Message:        `Too frequent operations from the source resource`,
		}
		c, _, _ := newTestClient(t, nil, []runtime.Object{pvc, ev})
		rateLimited, err := c.PoolPlaceholderRateLimited(ctx, "bxdp-msg")
		if err != nil {
			t.Fatalf("PoolPlaceholderRateLimited: %v", err)
		}
		if !rateLimited {
			t.Fatalf("rateLimited = false with a Warning event carrying \"Too frequent operations from the source resource\"")
		}
	})

	t.Run("normal event with matching text does not count", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "bxdp-normal", Namespace: testNamespace, UID: "uid-normal"},
			Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
		}
		ev := &corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{Name: "bxdp-normal.evt1", Namespace: testNamespace},
			InvolvedObject: corev1.ObjectReference{UID: "uid-normal"},
			Type:           corev1.EventTypeNormal,
			Message:        `RESOURCE_OPERATION_RATE_EXCEEDED`,
		}
		c, _, _ := newTestClient(t, nil, []runtime.Object{pvc, ev})
		rateLimited, err := c.PoolPlaceholderRateLimited(ctx, "bxdp-normal")
		if err != nil {
			t.Fatalf("PoolPlaceholderRateLimited: %v", err)
		}
		if rateLimited {
			t.Fatalf("rateLimited = true for a Normal (not Warning) event -- only Warning events count")
		}
	})

	t.Run("unrelated warning does not count", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "bxdp-other", Namespace: testNamespace, UID: "uid-other"},
			Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
		}
		ev := &corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{Name: "bxdp-other.evt1", Namespace: testNamespace},
			InvolvedObject: corev1.ObjectReference{UID: "uid-other"},
			Type:           corev1.EventTypeWarning,
			Message:        `FailedScheduling: 0/3 nodes are available`,
		}
		c, _, _ := newTestClient(t, nil, []runtime.Object{pvc, ev})
		rateLimited, err := c.PoolPlaceholderRateLimited(ctx, "bxdp-other")
		if err != nil {
			t.Fatalf("PoolPlaceholderRateLimited: %v", err)
		}
		if rateLimited {
			t.Fatalf("rateLimited = true for an unrelated Warning event")
		}
	})
}

func TestConfirmWarmDiskClaimBound_RenudgesWhileWaitingForBind(t *testing.T) {
	const boxPVC, pvName = "bx-renudge", "pv-renudge"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: boxPVC, Namespace: testNamespace, Labels: map[string]string{testLabels().WarmDiskAdoptedLabel: "true"}},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: pvName},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
	}
	synctest.Test(t, func(t *testing.T) {
		c, _, kube := newTestClient(t, nil, []runtime.Object{pvc, newAttachedPV(pvName)})
		ctx := context.Background()

		var nudgeValues []string
		nudged := make(chan string, 64)
		kube.PrependReactor("patch", "persistentvolumeclaims", func(action ktesting.Action) (bool, runtime.Object, error) {
			patch, ok := action.(ktesting.PatchAction)
			if !ok || patch.GetName() != boxPVC {
				return false, nil, nil
			}
			var body struct {
				Metadata struct {
					Annotations map[string]string `json:"annotations"`
				} `json:"metadata"`
			}
			if err := json.Unmarshal(patch.GetPatch(), &body); err == nil {
				if v, ok := body.Metadata.Annotations[testLabels().ClaimPoolBindNudgeAnnotation]; ok {
					nudgeValues = append(nudgeValues, v)
					nudged <- v
				}
			}
			return false, nil, nil
		})

		done := make(chan struct{})
		defer close(done)
		go func() {
			seen := map[string]bool{}
			for len(seen) < 2 {
				select {
				case v := <-nudged:
					seen[v] = true
				case <-done:
					return
				}
			}
			pvcClient := kube.CoreV1().PersistentVolumeClaims(testNamespace)
			got, err := pvcClient.Get(context.Background(), boxPVC, metav1.GetOptions{})
			if err != nil {
				return
			}
			got.Status.Phase = corev1.ClaimBound
			_, _ = pvcClient.UpdateStatus(context.Background(), got, metav1.UpdateOptions{})
		}()

		if _, _, _, err := c.ConfirmWarmDiskClaimBound(ctx, boxPVC); err != nil {
			t.Fatalf("ConfirmWarmDiskClaimBound: %v", err)
		}
		distinct := map[string]bool{}
		for _, v := range nudgeValues {
			distinct[v] = true
		}
		if len(distinct) < 2 {
			t.Fatalf("distinct nudge values = %d (%v), want >= 2", len(distinct), nudgeValues)
		}
	})
}
