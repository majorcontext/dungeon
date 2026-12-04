// A fresh, default-size box spawn adopts the warm-pool node's attached blank
// hyperdisk (WarmDiskSizeGiB) and skips its own CreateVolume and
// ControllerPublishVolume calls. The disk is node-specific, so a claim hands back
// the node name, and the box pod takes a required node affinity to it
// (BoxSpec.NodeName). The scheduler then preempts the low-priority placeholder on
// that node and the disk never detaches.
// The placeholder disk is an ephemeral volume: its PVC is owned by the placeholder
// pod and its PV reclaims with Delete. A claim escapes both before it touches the
// placeholder. Any failure after the claim reverts it through abandonWarmDiskPV.
package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// ErrWarmDiskBindFailed means the box PVC did not reach Bound in time. That PVC is
// already deleted, so the ordinary EnsureDisk fallback is safe.
var ErrWarmDiskBindFailed = errors.New("sandbox: warm disk claim did not bind within the allotted window")

// WarmDiskCandidate is one live warm-pool pod that ClaimWarmDisk may adopt the disk
// from.
type WarmDiskCandidate struct {
	// PodName is the placeholder pod's name.
	PodName string
	// PodUID fences later deletes against a recreated pod of the same name.
	PodUID types.UID
	// NodeName is the node that holds the placeholder and its attached disk.
	NodeName string
	// PVCName is the placeholder's generic-ephemeral-volume PVC.
	PVCName string
	// PVName is that PVC's Bound PersistentVolume.
	PVName string
}

// WarmDiskClaimer is the surface the create-time and spawn-time callers use.
type WarmDiskClaimer interface {
	// ListWarmDiskCandidates omits pods without a bound warm disk. An empty
	// result is not an error.
	ListWarmDiskCandidates(ctx context.Context, poolName string) ([]WarmDiskCandidate, error)

	// ClaimWarmDisk returns ok=false with a nil error when this candidate is
	// lost; the caller tries the next one. An error means fall back to
	// ordinary provisioning.
	ClaimWarmDisk(ctx context.Context, candidate WarmDiskCandidate, boxID, boxPVCName, storageClass string, sizeGiB int) (ok bool, err error)

	// ConfirmWarmDiskClaimBound returns the node to pin the box pod to. The
	// node name is empty after ReleaseWarmDiskPlaceholder clears the pin.
	ConfirmWarmDiskClaimBound(ctx context.Context, boxPVCName string) (wasWarmClaim bool, nodeName string, dur time.Duration, err error)

	// TeardownWarmDiskPlaceholder deletes the adopted disk's placeholder PVC after the
	// box pod exists. The scheduler preempts the placeholder pod.
	TeardownWarmDiskPlaceholder(ctx context.Context, boxPVCName string) error

	// ReleaseWarmDiskPlaceholder deletes the placeholder pod and any retained
	// placeholder PVC, each only while it matches the identity recorded at claim time.
	// The disk stays bound to the box PVC.
	ReleaseWarmDiskPlaceholder(ctx context.Context, boxPVCName string) error

	// ListClaimedWarmDiskPVs lists every PV that is claimed but not confirmed.
	ListClaimedWarmDiskPVs(ctx context.Context) ([]ClaimedWarmDiskPV, error)

	// ReleaseWarmDiskClaim releases the abandoned claim on pvName.
	ReleaseWarmDiskClaim(ctx context.Context, pvName string) error

	// ListWarmDiskPlaceholderMarkers lists adopted PVs that still carry placeholder
	// release markers.
	ListWarmDiskPlaceholderMarkers(ctx context.Context) ([]WarmDiskPlaceholderMarker, error)

	// SweepOwnerlessWarmDiskPVCs deletes ownerless blank placeholder PVCs and
	// reports each kept one with the failed proof.
	SweepOwnerlessWarmDiskPVCs(ctx context.Context, minAge time.Duration, now time.Time) (reaped, kept []WarmDiskSweepDecision, err error)
}

var _ WarmDiskClaimer = (*Client)(nil)

// ListWarmDiskCandidates lists poolName's Running pods whose warm disk PVC is
// Bound. Every other pod is excluded without an error.
func (c *Client) ListWarmDiskCandidates(ctx context.Context, poolName string) ([]WarmDiskCandidate, error) {
	pods, err := c.placeholderPods(ctx, poolName)
	if err != nil {
		return nil, fmt.Errorf("sandbox: list warm disk candidates: %w", err)
	}
	pvcClient := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	pvClient := c.kubeClient.CoreV1().PersistentVolumes()
	var out []WarmDiskCandidate
	for i := range pods {
		pod := &pods[i]
		if pod.Status.Phase != corev1.PodRunning || pod.Spec.NodeName == "" || pod.DeletionTimestamp != nil {
			continue
		}
		pvcName := pod.Name + "-" + warmDiskVolumeName
		pvc, err := pvcClient.Get(ctx, pvcName, metav1.GetOptions{})
		if err != nil {
			continue
		}
		if pvc.Status.Phase != corev1.ClaimBound || pvc.Spec.VolumeName == "" || pvc.DeletionTimestamp != nil {
			continue
		}
		pv, err := pvClient.Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
		if err != nil {
			continue
		}
		// Skip a PV already reserved by an in-flight claim.
		if pv.Labels[c.labels.WarmDiskClaimedByLabel] != "" {
			continue
		}
		// An adopted disk keeps its placeholder pod until the scheduler
		// preempts it, so only claimRef proves the PV is still the placeholder's.
		if ref := pv.Spec.ClaimRef; ref == nil || ref.Name != pvcName || ref.Namespace != c.namespace {
			continue
		}
		out = append(out, WarmDiskCandidate{
			PodName:  pod.Name,
			PodUID:   pod.UID,
			NodeName: pod.Spec.NodeName,
			PVCName:  pvcName,
			PVName:   pvc.Spec.VolumeName,
		})
	}
	return out, nil
}

// ClaimWarmDisk adopts the placeholder's disk under boxPVCName. One Update that sets
// Retain and the claim label wins the candidate; a stale resourceVersion 409s the
// loser, so no separate lock is needed. Retain protects the disk from any PVC
// cascade delete once claimed.
func (c *Client) ClaimWarmDisk(ctx context.Context, candidate WarmDiskCandidate, boxID, boxPVCName, storageClass string, sizeGiB int) (bool, error) {
	pvClient := c.kubeClient.CoreV1().PersistentVolumes()
	pvcClient := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)

	pv, err := pvClient.Get(ctx, candidate.PVName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("sandbox: get warm disk pv %q: %w", candidate.PVName, err)
	}
	if existing := pv.Labels[c.labels.WarmDiskClaimedByLabel]; existing != "" && existing != boxID {
		return false, nil
	}
	if !claimRefNames(pv, c.namespace, candidate.PVCName, boxPVCName) {
		return false, nil
	}
	if class := pv.Spec.StorageClassName; class != "" && class != storageClass {
		return false, nil
	}
	if pv.Labels[c.labels.WarmDiskClaimedByLabel] != boxID {
		pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
		if pv.Labels == nil {
			pv.Labels = map[string]string{}
		}
		pv.Labels[c.labels.WarmDiskClaimedByLabel] = boxID
		if pv.Annotations == nil {
			pv.Annotations = map[string]string{}
		}
		pv.Annotations[c.labels.WarmDiskNodeAnnotation] = candidate.NodeName
		pv.Annotations[c.labels.WarmDiskPlaceholderPodAnnotation] = candidate.PodName
		pv.Annotations[c.labels.WarmDiskPlaceholderPVCAnnotation] = candidate.PVCName
		pv.Annotations[c.labels.WarmDiskPlaceholderPodUIDAnnotation] = string(candidate.PodUID)
		pv.Annotations[c.labels.WarmDiskClaimedAtAnnotation] = time.Now().UTC().Format(time.RFC3339Nano)
		if _, err := pvClient.Update(ctx, pv, metav1.UpdateOptions{}); err != nil {
			if apierrors.IsConflict(err) {
				return false, nil
			}
			return false, fmt.Errorf("sandbox: reserve warm disk pv %q: %w", candidate.PVName, err)
		}
	}

	// After the claim is won, every failure reverts it. The caller must not retry
	// this candidate.
	var stripped []metav1.OwnerReference
	abandon := func() { c.abandonWarmDiskPV(ctx, candidate, boxID, stripped) }
	fail := func(err error) (bool, error) {
		abandon()
		return false, err
	}
	failAfterBoxPVC := func(err error) (bool, error) {
		if delErr := c.deleteBoxPVCWithRetry(ctx, boxPVCName); delErr != nil {
			return false, fmt.Errorf("%w; box pvc %q left in place and pv %q keeps its claim label for the reconciler: %v", err, boxPVCName, candidate.PVName, delErr)
		}
		return fail(err)
	}

	// A patch of the placeholder pod changes its resourceVersion, so a delete
	// fenced on an earlier read conflicts, and a pod already deleting is lost.
	if lost, err := c.fencePlaceholderPod(ctx, candidate, boxID); err != nil {
		return fail(err)
	} else if lost {
		abandon()
		return false, nil
	}

	// Strip the PVC owner reference so a pod deletion outside this claim
	// cannot cascade-delete the PVC.
	placeholderPVC, err := pvcClient.Get(ctx, candidate.PVCName, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fail(fmt.Errorf("sandbox: get placeholder pvc %q: %w", candidate.PVCName, err))
	}
	if err == nil && len(placeholderPVC.OwnerReferences) > 0 {
		owners := placeholderPVC.OwnerReferences
		placeholderPVC.OwnerReferences = nil
		if _, err := pvcClient.Update(ctx, placeholderPVC, metav1.UpdateOptions{}); err != nil && !apierrors.IsNotFound(err) {
			return fail(fmt.Errorf("sandbox: strip owner reference on placeholder pvc %q: %w", candidate.PVCName, err))
		}
		stripped = owners
	}

	// The placeholder pod and PVC are not deleted here. The box pod comes later,
	// and a disk with no consumer can detach. storageClass must equal the PV's,
	// or the bind fails with VolumeMismatch.
	pvc := buildPVC(boxPVCName, c.namespace, storageClass, sizeGiB)
	pvc.Spec.VolumeName = candidate.PVName
	if pvc.Labels == nil {
		pvc.Labels = map[string]string{}
	}
	pvc.Labels[c.labels.WarmDiskAdoptedLabel] = "true"
	if _, err := pvcClient.Create(ctx, pvc, metav1.CreateOptions{}); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return fail(fmt.Errorf("sandbox: create box pvc %q from warm disk pv %q: %w", boxPVCName, candidate.PVName, err))
		}
		existing, getErr := pvcClient.Get(ctx, boxPVCName, metav1.GetOptions{})
		if getErr != nil {
			return fail(fmt.Errorf("sandbox: get existing box pvc %q: %w", boxPVCName, getErr))
		}
		if existing.Spec.VolumeName != candidate.PVName {
			return fail(fmt.Errorf("sandbox: box pvc %q already exists bound to a different volume %q (want %q)", boxPVCName, existing.Spec.VolumeName, candidate.PVName))
		}
	}

	pv, err = pvClient.Get(ctx, candidate.PVName, metav1.GetOptions{})
	if err != nil {
		return failAfterBoxPVC(fmt.Errorf("sandbox: get warm disk pv %q to reserve: %w", candidate.PVName, err))
	}
	if pv.Labels[c.labels.WarmDiskClaimedByLabel] != boxID || !claimRefNames(pv, c.namespace, candidate.PVCName, boxPVCName) {
		if delErr := c.deleteBoxPVCWithRetry(ctx, boxPVCName); delErr != nil {
			slog.Default().Warn("sandbox: box pvc left bound to a warm disk another claim owns", "pvc", boxPVCName, "pv", candidate.PVName, "error", delErr)
		}
		return false, nil
	}
	pv.Spec.ClaimRef = &corev1.ObjectReference{
		Kind:       "PersistentVolumeClaim",
		Namespace:  c.namespace,
		Name:       boxPVCName,
		APIVersion: "v1",
	}
	if _, err := pvClient.Update(ctx, pv, metav1.UpdateOptions{}); err != nil {
		if apierrors.IsConflict(err) {
			if delErr := c.deleteBoxPVCWithRetry(ctx, boxPVCName); delErr != nil {
				return false, fmt.Errorf("sandbox: box pvc %q left in place after a lost reserve of pv %q; pv keeps its claim label for the reconciler: %w", boxPVCName, candidate.PVName, delErr)
			}
			abandon()
			return false, nil
		}
		return failAfterBoxPVC(fmt.Errorf("sandbox: reserve warm disk pv %q for %q: %w", candidate.PVName, boxPVCName, err))
	}

	c.nudgeBoxPVCBind(ctx, boxPVCName)
	return true, nil
}

// fencePlaceholderPod reports lost when the placeholder is gone, replaced,
// deleting, or changed since it was read.
func (c *Client) fencePlaceholderPod(ctx context.Context, candidate WarmDiskCandidate, boxID string) (lost bool, err error) {
	pods := c.kubeClient.CoreV1().Pods(c.namespace)
	pod, err := pods.Get(ctx, candidate.PodName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("sandbox: get warm disk placeholder pod %q: %w", candidate.PodName, err)
	}
	if pod.DeletionTimestamp != nil || (candidate.PodUID != "" && pod.UID != candidate.PodUID) {
		return true, nil
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"resourceVersion": pod.ResourceVersion,
		"annotations":     map[string]string{c.labels.WarmDiskClaimedByLabel: boxID},
	}})
	if err != nil {
		return false, err
	}
	_, err = pods.Patch(ctx, pod.Name, types.MergePatchType, patch, metav1.PatchOptions{})
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("sandbox: fence warm disk placeholder pod %q: %w", pod.Name, err)
	}
	return false, nil
}

const warmDiskCleanupTimeout = 10 * time.Second

// warmDiskCleanupContext detaches revert work from the caller's deadline. A
// revert on an expired context would fail and leave the PV on Retain.
func warmDiskCleanupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), warmDiskCleanupTimeout)
}

// deleteBoxPVCWithRetry deletes the box PVC once more after a first failure.
func (c *Client) deleteBoxPVCWithRetry(ctx context.Context, name string) error {
	ctx, cancel := warmDiskCleanupContext(ctx)
	defer cancel()
	pvcs := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	err := pvcs.Delete(ctx, name, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		err = pvcs.Delete(ctx, name, metav1.DeleteOptions{})
	}
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// claimRefNames reports whether the PV claimRef names one of names.
func claimRefNames(pv *corev1.PersistentVolume, namespace string, names ...string) bool {
	ref := pv.Spec.ClaimRef
	if ref == nil || ref.Namespace != namespace {
		return false
	}
	for _, n := range names {
		if ref.Name == n {
			return true
		}
	}
	return false
}

// warmDiskClaimPending reports whether a claim won by ClaimWarmDisk is still
// unconfirmed. ConfirmWarmDiskClaimBound clears the label.
func (k LabelKeys) warmDiskClaimPending(pv *corev1.PersistentVolume) bool {
	return pv.Labels[k.WarmDiskClaimedByLabel] != ""
}

// revertWarmDiskClaim restores the PV reclaim policy and labels from before the claim.
func (k LabelKeys) revertWarmDiskClaim(pv *corev1.PersistentVolume) {
	pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
	delete(pv.Labels, k.WarmDiskClaimedByLabel)
	k.clearWarmDiskPlaceholderMarkers(pv)
	delete(pv.Annotations, k.WarmDiskNodeAnnotation)
}

func (k LabelKeys) clearWarmDiskPlaceholderMarkers(pv *corev1.PersistentVolume) {
	delete(pv.Annotations, k.WarmDiskPlaceholderPodAnnotation)
	delete(pv.Annotations, k.WarmDiskPlaceholderPodUIDAnnotation)
	delete(pv.Annotations, k.WarmDiskPlaceholderPVCAnnotation)
	delete(pv.Annotations, k.WarmDiskClaimedAtAnnotation)
}

// abandonWarmDiskPV reverts the claim, best effort: reclaim policy back to Delete,
// claim label and annotations cleared. The disk was never adopted, so it is
// blank. If the revert also fails, the PV keeps Retain and its claim label, and
// ReleaseWarmDiskClaim owns the placeholder pod and PVC. After a revert the
// placeholder PVC gets its owner references back, or is deleted when its pod is
// gone, so no ownerless PVC outlives the claim.
func (c *Client) abandonWarmDiskPV(ctx context.Context, candidate WarmDiskCandidate, boxID string, stripped []metav1.OwnerReference) {
	ctx, cancel := warmDiskCleanupContext(ctx)
	defer cancel()
	pvClient := c.kubeClient.CoreV1().PersistentVolumes()
	pv, err := pvClient.Get(ctx, candidate.PVName, metav1.GetOptions{})
	if err != nil || pv.Labels[c.labels.WarmDiskClaimedByLabel] != boxID {
		return
	}
	c.labels.revertWarmDiskClaim(pv)
	reverted, err := pvClient.Update(ctx, pv, metav1.UpdateOptions{})
	if err != nil || len(stripped) == 0 {
		return
	}
	if err := c.restorePlaceholderPVC(ctx, candidate, reverted, stripped); err != nil {
		slog.Default().Warn("sandbox: abandoned warm disk claim left its placeholder pvc ownerless", "pvc", candidate.PVCName, "pv", candidate.PVName, "error", err.Error())
	}
}

// restorePlaceholderPVC returns the owner references stripped at claim time
// while their pod still exists. A gone or replaced pod means nothing would ever
// collect the PVC, so it is deleted, but only while the PV is still bound to it
// and reverted to Delete: that PV never reached a box PVC, so its disk is blank.
func (c *Client) restorePlaceholderPVC(ctx context.Context, candidate WarmDiskCandidate, pv *corev1.PersistentVolume, stripped []metav1.OwnerReference) error {
	pvcs := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	pvc, err := pvcs.Get(ctx, candidate.PVCName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if pvc.Spec.VolumeName != candidate.PVName || len(pvc.OwnerReferences) > 0 {
		return nil
	}
	pod, err := c.kubeClient.CoreV1().Pods(c.namespace).Get(ctx, candidate.PodName, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if err == nil && ownedByPod(stripped, pod, candidate.PodUID) {
		pvc.OwnerReferences = stripped
		_, err = pvcs.Update(ctx, pvc, metav1.UpdateOptions{})
		return err
	}
	if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete || !claimRefNames(pv, c.namespace, candidate.PVCName) {
		return nil
	}
	err = pvcs.Delete(ctx, pvc.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pvc.UID, ResourceVersion: &pvc.ResourceVersion}})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

func ownedByPod(owners []metav1.OwnerReference, pod *corev1.Pod, uid types.UID) bool {
	for _, o := range owners {
		if o.Kind == "Pod" && o.Name == pod.Name && pod.UID == uid {
			return true
		}
	}
	return false
}

// ConfirmWarmDiskClaimBound runs on every spawn, including each wake. Only the
// first confirm finds the pending label, so only it resets reclaim policy and
// reports a bind duration. A later call must not report the box age as one.
func (c *Client) ConfirmWarmDiskClaimBound(ctx context.Context, boxPVCName string) (bool, string, time.Duration, error) {
	pvcClient := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	pvc, getErr := pvcClient.Get(ctx, boxPVCName, metav1.GetOptions{})
	if getErr != nil {
		if apierrors.IsNotFound(getErr) {
			return false, "", 0, nil
		}
		return false, "", 0, fmt.Errorf("sandbox: get box pvc %q to confirm warm disk bind: %w", boxPVCName, getErr)
	}
	if pvc.Labels[c.labels.WarmDiskAdoptedLabel] != "true" {
		return false, "", 0, nil
	}
	if pvc.Spec.VolumeName == "" {
		return false, "", 0, nil
	}
	pvName := pvc.Spec.VolumeName

	if pvc.Status.Phase == corev1.ClaimLost {
		// A destroyed volume of a durable box must fail loudly, not degrade to a
		// blank disk.
		return true, "", 0, fmt.Errorf("sandbox: box pvc %q's warm disk pv %q reports ClaimLost (the volume was destroyed while bound) -- refusing to silently recreate a blank disk for a durable box; this must fail loudly, not degrade to a plain miss", boxPVCName, pvName)
	}

	if pvc.Status.Phase != corev1.ClaimBound {
		bound, waitErr := c.waitPoolPVCBound(ctx, boxPVCName)
		if !bound {
			switch {
			case waitErr != nil:
				return true, "", 0, c.failClaimWarmDisk(ctx, boxPVCName, fmt.Errorf("could not confirm box pvc %q bound to warm disk pv %q: %v", boxPVCName, pvName, waitErr))
			default:
				return true, "", 0, c.failClaimWarmDisk(ctx, boxPVCName, fmt.Errorf("box pvc %q never bound to warm disk pv %q within %s", boxPVCName, pvName, claimBindTimeout))
			}
		}
		pvc, getErr = pvcClient.Get(ctx, boxPVCName, metav1.GetOptions{})
		if getErr != nil {
			return true, "", 0, fmt.Errorf("sandbox: get box pvc %q after confirmed warm disk bind: %w", boxPVCName, getErr)
		}
	}

	pvClient := c.kubeClient.CoreV1().PersistentVolumes()
	pv, err := pvClient.Get(ctx, pvName, metav1.GetOptions{})
	if err != nil {
		return true, "", 0, fmt.Errorf("sandbox: get warm disk pv %q: %w", pvName, err)
	}
	nodeName := pv.Annotations[c.labels.WarmDiskNodeAnnotation]
	if nodeName == "" {
		return true, "", 0, nil
	}
	if !c.labels.warmDiskClaimPending(pv) {
		return true, nodeName, 0, nil
	}

	// Keep the placeholder annotations: the placeholder is torn down only after
	// the box pod exists, so the disk always has a consumer.
	pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
	delete(pv.Labels, c.labels.WarmDiskClaimedByLabel)
	if _, err := pvClient.Update(ctx, pv, metav1.UpdateOptions{}); err != nil {
		return true, "", 0, fmt.Errorf("sandbox: repatch warm disk pv %q to delete/consume node pin: %w", pvName, err)
	}

	return true, nodeName, time.Since(pvc.CreationTimestamp.Time), nil
}

// TeardownWarmDiskPlaceholder deletes only the placeholder PVC. The box pod's
// node affinity makes the scheduler preempt the placeholder pod, and a manual
// delete before scheduling could detach the disk. It is a no-op for a PVC with
// no placeholder marker.
func (c *Client) TeardownWarmDiskPlaceholder(ctx context.Context, boxPVCName string) error {
	pvcClient := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	pvc, err := pvcClient.Get(ctx, boxPVCName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("sandbox: get box pvc %q to tear down warm disk placeholder: %w", boxPVCName, err)
	}
	if pvc.Labels[c.labels.WarmDiskAdoptedLabel] != "true" || pvc.Spec.VolumeName == "" {
		return nil
	}
	pvClient := c.kubeClient.CoreV1().PersistentVolumes()
	pv, err := pvClient.Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("sandbox: get warm disk pv %q to tear down placeholder: %w", pvc.Spec.VolumeName, err)
	}
	if !claimRefNames(pv, c.namespace, boxPVCName) {
		return nil
	}
	placeholderPVC := pv.Annotations[c.labels.WarmDiskPlaceholderPVCAnnotation]
	if placeholderPVC == "" {
		return nil
	}
	if err := c.deleteClaimedPlaceholderPVC(ctx, placeholderPVC, pv.Name); err != nil {
		return err
	}
	delete(pv.Annotations, c.labels.WarmDiskPlaceholderPVCAnnotation)
	if _, err := pvClient.Update(ctx, pv, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("sandbox: clear warm disk pv %q placeholder annotations: %w", pvc.Spec.VolumeName, err)
	}
	return nil
}

// ReleaseWarmDiskPlaceholder reverts an unconfirmed claim, or clears the node
// pin and markers of a confirmed one. The disk stays bound to the box PVC.
func (c *Client) ReleaseWarmDiskPlaceholder(ctx context.Context, boxPVCName string) error {
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, boxPVCName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("sandbox: get box pvc %q to release warm disk placeholder: %w", boxPVCName, err)
	}
	if pvc.Labels[c.labels.WarmDiskAdoptedLabel] != "true" || pvc.Spec.VolumeName == "" {
		return nil
	}
	pvClient := c.kubeClient.CoreV1().PersistentVolumes()
	pv, err := pvClient.Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("sandbox: get warm disk pv %q to release placeholder: %w", pvc.Spec.VolumeName, err)
	}
	if !claimRefNames(pv, c.namespace, boxPVCName) {
		return nil
	}
	podName := pv.Annotations[c.labels.WarmDiskPlaceholderPodAnnotation]
	placeholderPVC := pv.Annotations[c.labels.WarmDiskPlaceholderPVCAnnotation]
	pending := c.labels.warmDiskClaimPending(pv)
	if podName == "" && placeholderPVC == "" && pv.Annotations[c.labels.WarmDiskNodeAnnotation] == "" && !pending {
		return nil
	}
	if podName != "" {
		if err := c.deleteClaimedPlaceholderPod(ctx, podName, types.UID(pv.Annotations[c.labels.WarmDiskPlaceholderPodUIDAnnotation])); err != nil {
			return err
		}
	}
	if placeholderPVC != "" {
		if err := c.deleteClaimedPlaceholderPVC(ctx, placeholderPVC, pv.Name); err != nil {
			return err
		}
	}
	for attempt := 0; ; attempt++ {
		if pending {
			c.labels.revertWarmDiskClaim(pv)
		} else {
			c.labels.clearWarmDiskPlaceholderMarkers(pv)
			delete(pv.Annotations, c.labels.WarmDiskNodeAnnotation)
		}
		_, err = pvClient.Update(ctx, pv, metav1.UpdateOptions{})
		if !apierrors.IsConflict(err) || attempt == 2 {
			break
		}
		if pv, err = pvClient.Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{}); err != nil {
			break
		}
	}
	if err != nil {
		return fmt.Errorf("sandbox: clear warm disk pv %q placeholder annotations: %w", pvc.Spec.VolumeName, err)
	}
	return nil
}

const placeholderDeleteAttempts = 3

// deleteClaimedPlaceholderPod deletes the pod only if it has the UID recorded at
// claim time; a different UID is a recreated slot and stays. A Conflict means
// the pod changed, so it rereads and retries, then fails to keep the PV markers.
func (c *Client) deleteClaimedPlaceholderPod(ctx context.Context, name string, uid types.UID) error {
	pods := c.kubeClient.CoreV1().Pods(c.namespace)
	for attempt := 0; attempt < placeholderDeleteAttempts; attempt++ {
		pod, err := pods.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return fmt.Errorf("sandbox: get warm disk placeholder pod %q: %w", name, err)
		}
		if uid == "" || pod.UID != uid {
			return nil
		}
		opts := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion}}
		err = pods.Delete(ctx, name, opts)
		if err == nil || apierrors.IsNotFound(err) {
			return nil
		}
		if !apierrors.IsConflict(err) {
			return fmt.Errorf("sandbox: delete warm disk placeholder pod %q: %w", name, err)
		}
	}
	return fmt.Errorf("sandbox: delete warm disk placeholder pod %q: still conflicting after %d attempts", name, placeholderDeleteAttempts)
}

// deleteClaimedPlaceholderPVC deletes the PVC only while it is bound to the
// adopted PV, so a replacement slot's PVC is never touched.
func (c *Client) deleteClaimedPlaceholderPVC(ctx context.Context, name, pvName string) error {
	pvcs := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	pvc, err := pvcs.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("sandbox: get warm disk placeholder pvc %q: %w", name, err)
	}
	if pvc.Spec.VolumeName != pvName {
		return nil
	}
	opts := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pvc.UID}}
	if err := pvcs.Delete(ctx, name, opts); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return fmt.Errorf("sandbox: delete warm disk placeholder pvc %q: %w", name, err)
	}
	return nil
}

// failClaimWarmDisk deletes the box PVC and waits for it to go, so the ordinary
// disk path can reuse the name.
func (c *Client) failClaimWarmDisk(ctx context.Context, boxPVCName string, cause error) error {
	pvcClient := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	delErr := pvcClient.Delete(ctx, boxPVCName, metav1.DeleteOptions{})
	if delErr != nil && !apierrors.IsNotFound(delErr) {
		return fmt.Errorf("%w: %v, AND cleanup delete of box pvc %q failed: %v", ErrWarmDiskBindFailed, cause, boxPVCName, delErr)
	}
	c.waitPoolPVCGone(ctx, boxPVCName, claimBindTimeout)
	return fmt.Errorf("%w: %v", ErrWarmDiskBindFailed, cause)
}

// ClaimedWarmDiskPV is a claimed but unconfirmed PV. A box archived or never
// spawned leaves it on Retain, which leaks a billed disk.
type ClaimedWarmDiskPV struct {
	// PVName is the claimed PersistentVolume's name.
	PVName string
	// BoxID is the box that won the claim.
	BoxID string
	// ClaimedAt is zero when c.labels.WarmDiskClaimedAtAnnotation is missing.
	ClaimedAt time.Time
}

// ListClaimedWarmDiskPVs lists every live PV that carries c.labels.WarmDiskClaimedByLabel.
func (c *Client) ListClaimedWarmDiskPVs(ctx context.Context) ([]ClaimedWarmDiskPV, error) {
	pvs, err := c.kubeClient.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{
		LabelSelector: c.labels.WarmDiskClaimedByLabel,
	})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list claimed warm disk pvs: %w", err)
	}
	out := make([]ClaimedWarmDiskPV, 0, len(pvs.Items))
	for _, pv := range pvs.Items {
		claimedAt, _ := time.Parse(time.RFC3339Nano, pv.Annotations[c.labels.WarmDiskClaimedAtAnnotation])
		out = append(out, ClaimedWarmDiskPV{
			PVName:    pv.Name,
			BoxID:     pv.Labels[c.labels.WarmDiskClaimedByLabel],
			ClaimedAt: claimedAt,
		})
	}
	return out, nil
}

// ReleaseWarmDiskClaim reverts an abandoned claim and tears down its live
// placeholder, so the pool slot is not stranded. It is a no-op once the claim
// is released or confirmed.
func (c *Client) ReleaseWarmDiskClaim(ctx context.Context, pvName string) error {
	pvClient := c.kubeClient.CoreV1().PersistentVolumes()
	pv, err := pvClient.Get(ctx, pvName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("sandbox: get claimed warm disk pv %q to release: %w", pvName, err)
	}
	if !c.labels.warmDiskClaimPending(pv) {
		return nil
	}
	placeholderPod := pv.Annotations[c.labels.WarmDiskPlaceholderPodAnnotation]
	placeholderPodUID := types.UID(pv.Annotations[c.labels.WarmDiskPlaceholderPodUIDAnnotation])
	placeholderPVC := pv.Annotations[c.labels.WarmDiskPlaceholderPVCAnnotation]
	c.labels.revertWarmDiskClaim(pv)
	if _, err := pvClient.Update(ctx, pv, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("sandbox: release claimed warm disk pv %q: %w", pvName, err)
	}
	if placeholderPod != "" {
		if err := c.deleteClaimedPlaceholderPod(ctx, placeholderPod, placeholderPodUID); err != nil {
			return fmt.Errorf("sandbox: release claimed warm disk pv %q: %w", pvName, err)
		}
	}
	if placeholderPVC != "" {
		if err := c.deleteClaimedPlaceholderPVC(ctx, placeholderPVC, pvName); err != nil {
			return fmt.Errorf("sandbox: release claimed warm disk pv %q: %w", pvName, err)
		}
	}
	return nil
}

// WarmDiskPlaceholderMarker is an adopted box PVC whose PV still carries
// placeholder pod or PVC release markers.
type WarmDiskPlaceholderMarker struct {
	BoxPVCName string
	ClaimedAt  time.Time
}

// ListWarmDiskPlaceholderMarkers lists PVs bound to a box PVC that still carry
// placeholder release markers. A PV with an unconfirmed claim is left to
// ListClaimedWarmDiskPVs, because its spawn has not confirmed the bind.
func (c *Client) ListWarmDiskPlaceholderMarkers(ctx context.Context) ([]WarmDiskPlaceholderMarker, error) {
	pvs, err := c.kubeClient.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list warm disk placeholder markers: %w", err)
	}
	var out []WarmDiskPlaceholderMarker
	for i := range pvs.Items {
		pv := &pvs.Items[i]
		pod, pvc := pv.Annotations[c.labels.WarmDiskPlaceholderPodAnnotation], pv.Annotations[c.labels.WarmDiskPlaceholderPVCAnnotation]
		ref := pv.Spec.ClaimRef
		if (pod == "" && pvc == "") || c.labels.warmDiskClaimPending(pv) || ref == nil || ref.Namespace != c.namespace {
			continue
		}
		claimedAt, _ := time.Parse(time.RFC3339Nano, pv.Annotations[c.labels.WarmDiskClaimedAtAnnotation])
		out = append(out, WarmDiskPlaceholderMarker{BoxPVCName: ref.Name, ClaimedAt: claimedAt})
	}
	return out, nil
}

// WarmDiskNode returns the node that holds the warm disk adopted by boxPVCName,
// or "" when the PVC is not a warm adoption or no pin is recorded. It changes nothing.
func (c *Client) WarmDiskNode(ctx context.Context, boxPVCName string) (string, error) {
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, boxPVCName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) || err == nil && (pvc.Labels[c.labels.WarmDiskAdoptedLabel] != "true" || pvc.Spec.VolumeName == "") {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("sandbox: get box pvc %q for the warm disk node: %w", boxPVCName, err)
	}
	pv, err := c.kubeClient.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("sandbox: get warm disk pv %q: %w", pvc.Spec.VolumeName, err)
	}
	return pv.Annotations[c.labels.WarmDiskNodeAnnotation], nil
}
