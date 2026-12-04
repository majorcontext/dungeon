package cluster

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/majorcontext/dungeon/sandbox/vocab"
)

// PlaceholderRequest selects one generic warm-pool placeholder to free.
type PlaceholderRequest struct {
	// Pools are the generic SandboxWarmPool names to take from, preferred first.
	Pools []string

	// Class is the size class of the replacement. Its shape on this site gives the
	// requests that the placeholder must meet, so its node fits the replacement.
	Class vocab.SizeClass
}

// FreeWarmPlaceholder deletes one placeholder fenced on its UID and
// resourceVersion, and returns its name; "" means none qualified or the fence
// failed.
func (c *Client) FreeWarmPlaceholder(ctx context.Context, req PlaceholderRequest) (string, error) {
	podClient := c.kubeClient.CoreV1().Pods(c.namespace)
	shape := c.ClassShape(req.Class)
	for _, poolName := range req.Pools {
		pods, err := c.placeholderPods(ctx, poolName)
		if err != nil {
			return "", err
		}
		sort.Slice(pods, func(i, j int) bool { return pods[i].Name < pods[j].Name })
		for i := range pods {
			pod := &pods[i]
			if !c.labels.freeablePlaceholder(pod, poolName, shape) {
				continue
			}
			if ok, err := c.safeToFree(ctx, pod, req.Class); err != nil {
				return "", err
			} else if !ok {
				continue
			}
			opts := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion}}
			if err := podClient.Delete(ctx, pod.Name, opts); err != nil {
				if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
					return "", nil
				}
				return "", fmt.Errorf("sandbox: free warm pool placeholder %q: %w", pod.Name, err)
			}
			slog.Default().Info("sandbox: freed a warm pool placeholder for a golden replacement with no node room", "pool", poolName, "pod", pod.Name, "node", pod.Spec.NodeName)
			return pod.Name, nil
		}
	}
	return "", nil
}

func (k LabelKeys) freeablePlaceholder(pod *corev1.Pod, poolName string, shape vocab.Shape) bool {
	if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning || pod.Spec.NodeName == "" {
		return false
	}
	if pod.Labels[k.WarmPoolLabelKey] != poolName {
		return false
	}
	if _, ok := pod.Labels[k.BoxIDLabel]; ok {
		return false
	}
	container := boxContainer(&pod.Spec)
	if container == nil {
		return false
	}
	cpu := container.Resources.Requests.Cpu().MilliValue()
	memMiB := container.Resources.Requests.Memory().Value() / (1024 * 1024)
	ephemeralMiB := container.Resources.Requests.StorageEphemeral().Value() / (1024 * 1024)
	return cpu >= int64(shape.CPUMillis) && memMiB >= int64(shape.MemoryMiB) && ephemeralMiB >= int64(shape.EphemeralStorageMiB)
}

// pendingForCapacity reports a Pending pod that the scheduler could not place
// because no node has room.
func pendingForCapacity(pod *corev1.Pod) bool {
	if pod.Status.Phase != corev1.PodPending || pod.Spec.NodeName != "" {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse && cond.Reason == corev1.PodReasonUnschedulable {
			return strings.Contains(cond.Message, "Insufficient") || strings.Contains(cond.Message, "Too many pods")
		}
	}
	return false
}

// warmDiskUnclaimed is false when a box has reserved or adopted the pod's warm
// disk: the box pod is pinned to this node until it preempts the pod.
func (c *Client) warmDiskUnclaimed(ctx context.Context, pod *corev1.Pod) (bool, error) {
	pvcName := pod.Name + "-" + warmDiskVolumeName
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, pvcName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("sandbox: get warm disk pvc %q: %w", pvcName, err)
	}
	if pvc.Spec.VolumeName == "" {
		return true, nil
	}
	pv, err := c.kubeClient.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if err != nil {
		return false, fmt.Errorf("sandbox: get warm disk pv %q: %w", pvc.Spec.VolumeName, err)
	}
	ref := pv.Spec.ClaimRef
	return pv.Labels[c.labels.WarmDiskClaimedByLabel] == "" && ref != nil && ref.Name == pvcName && ref.Namespace == c.namespace, nil
}

// safeToFree requires a node a golden replica could use and an unclaimed warm
// disk.
func (c *Client) safeToFree(ctx context.Context, pod *corev1.Pod, class vocab.SizeClass) (bool, error) {
	node, err := c.kubeClient.CoreV1().Nodes().Get(ctx, pod.Spec.NodeName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("sandbox: get node %q: %w", pod.Spec.NodeName, err)
	}
	if !c.replicaNode(node.Labels, class) {
		return false, nil
	}
	return c.warmDiskUnclaimed(ctx, pod)
}
