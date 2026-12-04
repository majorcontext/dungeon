package cluster

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// WarmDiskSweepDecision is the outcome for one ownerless warm-disk PVC.
type WarmDiskSweepDecision struct {
	PVC string
	PV  string
	// Reason is empty for a reaped PVC and names the failed proof for a kept one.
	Reason string
}

// SweepOwnerlessWarmDiskPVCs deletes placeholder PVCs that no pod owns or
// mounts and whose PV never reached a box. Each deleted PVC passes every proof
// of a blank disk: no owner, no pod of that name, no pod mounting it, its PV
// still bound to it, on Delete reclaim, with no claim label and no placeholder
// markers. Any other ownerless "-warmdisk" PVC is kept and reported.
func (c *Client) SweepOwnerlessWarmDiskPVCs(ctx context.Context, minAge time.Duration, now time.Time) (reaped, kept []WarmDiskSweepDecision, err error) {
	pvcs := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	list, err := pvcs.List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, nil, fmt.Errorf("sandbox: list pvcs for the ownerless warm disk sweep: %w", err)
	}
	var candidates []corev1.PersistentVolumeClaim
	for _, pvc := range list.Items {
		if strings.HasSuffix(pvc.Name, "-"+warmDiskVolumeName) && len(pvc.OwnerReferences) == 0 && pvc.Labels[c.labels.WarmDiskAdoptedLabel] != "true" {
			candidates = append(candidates, pvc)
		}
	}
	if len(candidates) == 0 {
		return nil, nil, nil
	}
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, nil, fmt.Errorf("sandbox: list pods for the ownerless warm disk sweep: %w", err)
	}
	live := map[string]bool{}
	for _, pod := range pods.Items {
		live[pod.Name] = true
		for _, v := range pod.Spec.Volumes {
			if v.PersistentVolumeClaim != nil {
				live[v.PersistentVolumeClaim.ClaimName] = true
			}
		}
	}
	for i := range candidates {
		pvc := &candidates[i]
		d := WarmDiskSweepDecision{PVC: pvc.Name, PV: pvc.Spec.VolumeName}
		d.Reason, err = c.ownerlessWarmDiskKeepReason(ctx, pvc, live, minAge, now)
		if err != nil {
			return reaped, kept, err
		}
		if d.Reason != "" {
			kept = append(kept, d)
			continue
		}
		err = pvcs.Delete(ctx, pvc.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pvc.UID, ResourceVersion: &pvc.ResourceVersion}})
		if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			return reaped, kept, fmt.Errorf("sandbox: delete ownerless warm disk pvc %q: %w", pvc.Name, err)
		}
		if err == nil {
			reaped = append(reaped, d)
		}
	}
	return reaped, kept, nil
}

// ownerlessWarmDiskKeepReason returns the first failed proof of a blank disk, or
// "" when the PVC may be deleted.
func (c *Client) ownerlessWarmDiskKeepReason(ctx context.Context, pvc *corev1.PersistentVolumeClaim, live map[string]bool, minAge time.Duration, now time.Time) (string, error) {
	switch {
	case pvc.DeletionTimestamp != nil:
		return "pvc is deleting", nil
	case now.Sub(pvc.CreationTimestamp.Time) < minAge:
		return "pvc is younger than the sweep grace", nil
	case pvc.Status.Phase != corev1.ClaimBound || pvc.Spec.VolumeName == "":
		return "pvc is not bound", nil
	case live[pvc.Name]:
		return "a pod mounts the pvc", nil
	case live[strings.TrimSuffix(pvc.Name, "-"+warmDiskVolumeName)]:
		return "the placeholder pod exists", nil
	}
	pv, err := c.kubeClient.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "pv is gone", nil
	}
	if err != nil {
		return "", fmt.Errorf("sandbox: get pv %q for the ownerless warm disk sweep: %w", pvc.Spec.VolumeName, err)
	}
	switch {
	case pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete:
		return "pv reclaim policy is not Delete", nil
	case !claimRefNames(pv, c.namespace, pvc.Name) || (pv.Spec.ClaimRef.UID != "" && pv.Spec.ClaimRef.UID != pvc.UID):
		return "pv is bound to another claim", nil
	case pv.Labels[c.labels.WarmDiskClaimedByLabel] != "":
		return "pv carries a claim label", nil
	case pv.Annotations[c.labels.WarmDiskPlaceholderPodAnnotation] != "" || pv.Annotations[c.labels.WarmDiskPlaceholderPVCAnnotation] != "" || pv.Annotations[c.labels.WarmDiskNodeAnnotation] != "" || pv.Annotations[c.labels.WarmDiskClaimedAtAnnotation] != "":
		return "pv carries placeholder markers", nil
	}
	return "", nil
}
