package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"

	"github.com/majorcontext/dungeon/sandbox"
)

const (
	snapshotPinPrefix = "s:"
	creationPinPrefix = "c:"
)

func (k LabelKeys) labelFence(o metav1.Object) sandbox.Fence {
	labels := o.GetLabels()
	return sandbox.Fence{Epoch: uint64(parseClaimEpoch(labels[k.ClaimEpochLabel])), Token: labels[k.SpawnTokenLabel]}
}

func (k LabelKeys) diskFence(pvc *corev1.PersistentVolumeClaim) sandbox.Fence {
	return k.labelFence(pvc)
}

// fenceLabels returns the labels that stamp the claim f on an object.
func (k LabelKeys) fenceLabels(f sandbox.Fence) map[string]string {
	labels := map[string]string{}
	if f.Token != "" {
		labels[k.SpawnTokenLabel] = f.Token
	}
	if f.Epoch > 0 {
		labels[k.ClaimEpochLabel] = strconv.FormatUint(f.Epoch, 10)
	}
	return labels
}

// stampDisk labels pvc with the claim that creates it.
func (k LabelKeys) stampDisk(pvc *corev1.PersistentVolumeClaim, f sandbox.Fence) {
	if labels := k.fenceLabels(f); len(labels) > 0 {
		pvc.Labels = labels
	}
}

const raiseDiskAttempts = 3

// notLater fails sandbox.ErrFenced when a later or unprovable claim holds obj.
// A call without a claim token is not a claim and never fails.
func (k LabelKeys) notLater(kind string, obj metav1.Object, f sandbox.Fence) error {
	if f.Token == "" {
		return nil
	}
	switch sandbox.Classify(k.labelFence(obj), f, sandbox.ForDelete) {
	case sandbox.OwnedLater, sandbox.OwnedUnprovable:
		return fmt.Errorf("%w: %s %q belongs to a later or unprovable holder", sandbox.ErrFenced, kind, obj.GetName())
	}
	return nil
}

// raiseFence stamps the claim f on obj when the stamp is absent or at a lower
// epoch. It never lowers a stamp: a later or unprovable holder fails
// sandbox.ErrFenced. The same epoch under another token (a retried archive)
// changes nothing, since only a spawn moves the epoch. A stamped object is patched
// only while it still carries the stamp that was read (fencePatch), so a write to
// anything else cannot fail it; a changed stamp causes a re-read. A replaced object
// fails sandbox.ErrFenced, because the caller checked the old object.
func raiseFence[T metav1.Object](ctx context.Context, k LabelKeys, kind string, byStamp bool, obj T, f sandbox.Fence, patch func(ctx context.Context, name string, pt types.PatchType, data []byte) error, get func(ctx context.Context, name string) (T, error)) error {
	if f.Token == "" {
		return nil
	}
	for attempt := 1; ; attempt++ {
		stamp, labels := k.labelFence(obj), obj.GetLabels()
		if err := k.notLater(kind, obj, f); err != nil {
			return err
		}
		if sandbox.Classify(stamp, f, sandbox.ForDelete) == sandbox.OwnedSelf {
			return nil
		}
		if stamp.Token != "" && stamp.Epoch >= f.Epoch {
			return nil
		}
		pt, data, err := k.fencePatch(obj, f, byStamp)
		if err != nil {
			return fmt.Errorf("sandbox: encode %s %q fence: %w", kind, obj.GetName(), err)
		}
		err = patch(ctx, obj.GetName(), pt, data)
		if err == nil {
			return nil
		}
		if attempt == raiseDiskAttempts || !apierrors.IsConflict(err) && pt != types.JSONPatchType {
			return fmt.Errorf("sandbox: raise %s %q fence: %w", kind, obj.GetName(), err)
		}
		name, uid, patchErr := obj.GetName(), obj.GetUID(), err
		if obj, err = get(ctx, name); err != nil {
			return fmt.Errorf("sandbox: get %s %q: %w", kind, name, err)
		}
		if obj.GetUID() != uid {
			return fmt.Errorf("%w: %s %q was replaced while its fence was raised", sandbox.ErrFenced, kind, name)
		}
		if pt == types.JSONPatchType && maps.Equal(obj.GetLabels(), labels) {
			return fmt.Errorf("sandbox: raise %s %q fence: %w", kind, name, patchErr)
		}
	}
}

// fencePatch writes the labels of f. With byStamp it sends a JSON patch that tests the UID and the whole label map it
// read, so the server applies it only to that object while its labels are unchanged and a write to anything else,
// such as the status updates of a rolling Deployment, cannot fail it. Otherwise it sends a merge patch fenced on the
// resourceVersion.
func (k LabelKeys) fencePatch(obj metav1.Object, f sandbox.Fence, byStamp bool) (types.PatchType, []byte, error) {
	if !byStamp || len(obj.GetLabels()) == 0 {
		data, err := json.Marshal(map[string]any{"metadata": map[string]any{"resourceVersion": obj.GetResourceVersion(), "labels": k.fenceLabels(f)}})
		return types.MergePatchType, data, err
	}
	data, err := labelsPatch(obj, k.fenceLabels(f))
	return types.JSONPatchType, data, err
}

func labelsPatch(obj metav1.Object, labels map[string]string) ([]byte, error) {
	type op struct {
		Op    string `json:"op"`
		Path  string `json:"path"`
		Value any    `json:"value"`
	}
	var ops []op
	if uid := obj.GetUID(); uid != "" {
		ops = append(ops, op{"test", "/metadata/uid", string(uid)})
	}
	ops = append(ops, op{"test", "/metadata/labels", obj.GetLabels()})
	for key, v := range labels {
		ops = append(ops, op{"add", "/metadata/labels/" + strings.ReplaceAll(key, "/", "~1"), v})
	}
	return json.Marshal(ops)
}

func (k LabelKeys) raiseDiskFence(ctx context.Context, pvcs corev1client.PersistentVolumeClaimInterface, pvc *corev1.PersistentVolumeClaim, f sandbox.Fence) error {
	return raiseFence(ctx, k, "pvc", false, pvc, f,
		func(ctx context.Context, name string, pt types.PatchType, data []byte) error {
			_, err := pvcs.Patch(ctx, name, pt, data, metav1.PatchOptions{})
			return err
		},
		func(ctx context.Context, name string) (*corev1.PersistentVolumeClaim, error) {
			return pvcs.Get(ctx, name, metav1.GetOptions{})
		})
}

// IsCreationPin reports whether p is a creation pin.
func IsCreationPin(p sandbox.Pin) bool { return strings.HasPrefix(p.Condition(), creationPinPrefix) }

func (c *Client) diskPin(name, cond string) sandbox.Pin {
	return sandbox.NewPin(sandbox.NewVolume(c.Region, name), cond)
}

// deleteDiskFencedBy deletes only the observed UID, and the observed
// resourceVersion when rv is set. A changed disk returns sandbox.ErrFenced.
func deleteDiskFencedBy(ctx context.Context, pvcs corev1client.PersistentVolumeClaimInterface, name string, uid types.UID, rv string) error {
	pre := metav1.Preconditions{UID: &uid}
	if rv != "" {
		pre.ResourceVersion = &rv
	}
	err := pvcs.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &pre})
	switch {
	case apierrors.IsConflict(err):
		return fmt.Errorf("%w: pvc %q changed since it was observed", sandbox.ErrFenced, name)
	case err != nil && !apierrors.IsNotFound(err):
		return fmt.Errorf("sandbox: delete pvc %q: %w", name, err)
	}
	return nil
}

// EnsureDisk creates the PVC backing a box's disk, stamped with f. An existing
// PVC of sizeGiB or larger is success, and f is raised onto it; a smaller one
// returns ErrDiskTooSmall (no in-place growth).
// sizeGiB <= 0 only confirms an existing disk. It must skip Create: the API
// server rejects a zero storage request as Invalid, not AlreadyExists, so the
// Get fallback would never run.
func (c *Client) EnsureDisk(ctx context.Context, name string, sizeGiB int, storageClassOverride string, f sandbox.Fence) (string, error) {
	_, err := c.ensureDisk(ctx, name, sizeGiB, storageClassOverride, f)
	if err != nil {
		return "", err
	}
	return name, nil
}

// DiskState is what a confirm read of a PVC found.
// Pin is the creation pin of an unbound golden restore, else nil.
type DiskState struct {
	Terminating, Bound bool
	Pin                *sandbox.Pin
	Outcome            string
	Created            time.Time
}

// ConfirmDisk reads the PVC name and raises its fence, unless the PVC terminates: a PVC that goes away takes no stamp. A missing PVC is ErrNotFound.
func (c *Client) ConfirmDisk(ctx context.Context, name string, f sandbox.Fence) (DiskState, error) {
	pvcs := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	pvc, err := pvcs.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return DiskState{}, notFoundError(name)
	}
	if err != nil {
		return DiskState{}, fmt.Errorf("sandbox: get existing pvc %q: %w", name, err)
	}
	st := DiskState{Terminating: pvc.DeletionTimestamp != nil, Bound: pvc.Spec.VolumeName != "", Outcome: pvc.Annotations[c.labels.GoldenVolumeOutcomeAnnotationKey], Created: pvc.CreationTimestamp.Time}
	if st.Terminating {
		return st, nil
	}
	st.Pin = c.creationPinOf(pvc)
	return st, c.labels.raiseDiskFence(ctx, pvcs, pvc, f)
}

// EnsureDiskPinned is EnsureDisk that also returns the creation pin of the PVC
// it created or confirmed, or nil when a pod or volume holds that PVC. The pin
// holds the UID and the resourceVersion after the fence of f was raised, so the
// delete that follows needs f and fails when any claim touched the PVC since.
func (c *Client) EnsureDiskPinned(ctx context.Context, name string, sizeGiB int, storageClassOverride string, f sandbox.Fence) (*sandbox.Pin, error) {
	pvc, err := c.ensureDisk(ctx, name, sizeGiB, storageClassOverride, f)
	if err != nil || pvc.Status.Phase == corev1.ClaimBound || pvc.Spec.VolumeName != "" {
		return nil, err
	}
	if inUse, err := c.pvcInUseByAnyPod(ctx, name); err != nil || inUse {
		return nil, err
	}
	cur, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("sandbox: get pvc %q: %w", name, err)
	}
	if cur.UID != pvc.UID || cur.Status.Phase == corev1.ClaimBound || cur.Spec.VolumeName != "" {
		return nil, nil
	}
	pin := c.diskPin(name, creationPinPrefix+string(cur.UID)+"/"+cur.ResourceVersion)
	return &pin, nil
}

func (c *Client) ensureDisk(ctx context.Context, name string, sizeGiB int, storageClassOverride string, f sandbox.Fence) (*corev1.PersistentVolumeClaim, error) {
	pvcClient := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)

	if sizeGiB <= 0 {
		existing, err := pvcClient.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil, notFoundError(name)
			}
			return nil, fmt.Errorf("sandbox: get existing pvc %q: %w", name, err)
		}
		return existing, c.labels.raiseDiskFence(ctx, pvcClient, existing, f)
	}

	pvc := buildPVC(name, c.namespace, c.diskStorageClass(storageClassOverride), sizeGiB)
	c.labels.stampDisk(pvc, f)
	if c.Plain && !c.RunscProfile() {
		pvc.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	}
	created, err := pvcClient.Create(ctx, pvc, metav1.CreateOptions{})
	if err == nil {
		return created, nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return nil, fmt.Errorf("sandbox: create pvc %q: %w", name, err)
	}

	existing, getErr := pvcClient.Get(ctx, name, metav1.GetOptions{})
	if getErr != nil {
		return nil, fmt.Errorf("sandbox: get existing pvc %q: %w", name, getErr)
	}
	haveGiB := existing.Spec.Resources.Requests.Storage().Value() / (1024 * 1024 * 1024)
	if haveGiB < int64(sizeGiB) {
		return nil, diskTooSmallError(name, int64(sizeGiB), haveGiB)
	}
	return existing, c.labels.raiseDiskFence(ctx, pvcClient, existing, f)
}

// DeleteDisk deletes the PVC backing a box's disk when f may act on the claim
// that stamped it. The delete is fenced on the UID and resourceVersion it read,
// so it removes only that object version. A later or unprovable holder returns
// sandbox.ErrFenced. A missing disk is success.
func (c *Client) DeleteDisk(ctx context.Context, name string, f sandbox.Fence) error {
	pvcs := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	pvc, err := pvcs.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("sandbox: get pvc %q: %w", name, err)
	}
	if !sandbox.Acts(c.labels.diskFence(pvc), f, sandbox.ForDelete) {
		return fmt.Errorf("%w: pvc %q belongs to a later or unprovable holder", sandbox.ErrFenced, name)
	}
	if _, boxed := pvc.Labels[c.labels.BoxIDLabel]; pvc.Labels[c.labels.GoldenPoolLabelKey] != "" && !boxed {
		return fmt.Errorf("%w: pvc %q is an unadopted replica of pool %q", sandbox.ErrFenced, name, pvc.Labels[c.labels.GoldenPoolLabelKey])
	}
	return deleteDiskFencedBy(ctx, pvcs, name, pvc.UID, pvc.ResourceVersion)
}

// creationPinOf pins a create-time disk while it is an unbound golden restore. It returns nil for any other disk.
func (c *Client) creationPinOf(pvc *corev1.PersistentVolumeClaim) *sandbox.Pin {
	if pvc.Status.Phase == corev1.ClaimBound || pvc.Spec.VolumeName != "" {
		return nil
	}
	if _, ok := goldenDataSourceSnapshotName(pvc); !ok {
		return nil
	}
	pin := c.diskPin(pvc.Name, creationPinPrefix+string(pvc.UID))
	return &pin
}

// DeletePinned deletes the PVC exactly as pinned. A snapshot pin holds the UID
// and resourceVersion that SnapshotBoxDisk observed. A creation pin holds the
// UID of a disk that must stay unbound and unmounted. Any other state returns
// sandbox.ErrFenced. A missing disk is success.
func (c *Client) DeletePinned(ctx context.Context, p sandbox.Pin, f sandbox.Fence) error {
	name, cond := p.Volume.Ref(), p.Condition()
	pvcs := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	switch {
	case strings.HasPrefix(cond, snapshotPinPrefix):
		uid, rv, ok := strings.Cut(strings.TrimPrefix(cond, snapshotPinPrefix), "/")
		if !ok || uid == "" || rv == "" {
			return fmt.Errorf("sandbox: delete pinned pvc %q: malformed snapshot pin %q", name, cond)
		}
		return deleteDiskFencedBy(ctx, pvcs, name, types.UID(uid), rv)
	case strings.HasPrefix(cond, restorePinPrefix):
		return fmt.Errorf("sandbox: delete pinned pvc %q: a restore pin needs a fence", name)
	case strings.HasPrefix(cond, creationPinPrefix):
		uidText, rv, _ := strings.Cut(strings.TrimPrefix(cond, creationPinPrefix), "/")
		uid := types.UID(uidText)
		pvc, err := pvcs.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("sandbox: get pvc %q: %w", name, err)
		}
		if pvc.UID != uid || pvc.Status.Phase == corev1.ClaimBound || pvc.Spec.VolumeName != "" {
			return fmt.Errorf("%w: pvc %q was replaced or bound since it was pinned", sandbox.ErrFenced, name)
		}
		inUse, err := c.pvcInUseByAnyPod(ctx, name)
		if err != nil {
			return fmt.Errorf("sandbox: check pod usage of pvc %q: %w", name, err)
		}
		if inUse {
			return fmt.Errorf("%w: pvc %q is mounted by a pod", sandbox.ErrFenced, name)
		}
		if rv != "" && (pvc.ResourceVersion != rv || !sandbox.Acts(c.labels.diskFence(pvc), f, sandbox.ForDelete)) {
			return fmt.Errorf("%w: pvc %q was touched by a claim since it was pinned", sandbox.ErrFenced, name)
		}
		return deleteDiskFencedBy(ctx, pvcs, name, pvc.UID, pvc.ResourceVersion)
	}
	return fmt.Errorf("sandbox: delete pinned pvc %q: unknown pin %q", name, cond)
}

// pvcInUseByAnyPod reports whether any pod in the namespace mounts name.
func (c *Client) pvcInUseByAnyPod(ctx context.Context, name string) (bool, error) {
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return false, fmt.Errorf("sandbox: list pods: %w", err)
	}
	for i := range pods.Items {
		for _, v := range pods.Items[i].Spec.Volumes {
			if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == name {
				return true, nil
			}
		}
	}
	return false, nil
}
