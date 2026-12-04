package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/majorcontext/dungeon/sandbox"
)

func leaseOf(kind, name string, uid types.UID) string {
	return kind + "/" + name + "/" + string(uid)
}

// acquireLease records holder as the holder of the volume pvcName. The holder
// object exists already but is gated, so it cannot mount before it holds the
// lease and a taker never sees it as absent. A volume that does not exist
// fails ErrVolumeMissing: no holder may wait for a volume it cannot lease.
func (c *Client) acquireLease(ctx context.Context, pvcName, holder string) error {
	if pvcName == "" {
		return nil
	}
	pvcs := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	pvc, err := pvcs.Get(ctx, pvcName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return fmt.Errorf("%w: %q has no volume to lease", sandbox.ErrVolumeMissing, pvcName)
	}
	if err != nil {
		return fmt.Errorf("sandbox: get volume %q for the attach lease: %w", pvcName, err)
	}
	cur := pvc.Annotations[c.labels.AttachLeaseAnnotation]
	if cur == holder {
		return nil
	}
	if cur != "" {
		alive, err := c.leaseHolderAlive(ctx, cur)
		if err != nil {
			return err
		}
		if alive {
			return fmt.Errorf("%w: volume %q is leased to %s", sandbox.ErrInUse, pvcName, cur)
		}
	}
	if pvc.Annotations == nil {
		pvc.Annotations = map[string]string{}
	}
	pvc.Annotations[c.labels.AttachLeaseAnnotation] = holder
	if _, err := pvcs.Update(ctx, pvc, metav1.UpdateOptions{}); err != nil {
		if apierrors.IsConflict(err) {
			return fmt.Errorf("%w: volume %q changed hands while the lease was taken", sandbox.ErrInUse, pvcName)
		}
		return fmt.Errorf("sandbox: lease volume %q: %w", pvcName, err)
	}
	return nil
}

func (c *Client) leaseHolderAlive(ctx context.Context, holder string) (bool, error) {
	parts := strings.SplitN(holder, "/", 3)
	if len(parts) != 3 {
		return true, nil
	}
	kind, name, uid := parts[0], parts[1], types.UID(parts[2])
	switch kind {
	case "pod":
		pod, err := c.kubeClient.CoreV1().Pods(c.namespace).Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("sandbox: read the lease holder %q: %w", name, err)
		}
		return pod.UID == uid, nil
	case "job":
		job, err := c.kubeClient.BatchV1().Jobs(c.namespace).Get(ctx, name, metav1.GetOptions{})
		if err == nil && job.UID == uid && !jobDone(job) {
			return true, nil
		}
		if err != nil && !apierrors.IsNotFound(err) {
			return false, fmt.Errorf("sandbox: read the lease holder %q: %w", name, err)
		}
		pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: JobNameLabel + "=" + name})
		if err != nil {
			return false, fmt.Errorf("sandbox: list the pods of lease holder %q: %w", name, err)
		}
		return slices.ContainsFunc(pods.Items, func(p corev1.Pod) bool {
			return p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed
		}), nil
	}
	return true, nil
}

// startPlainPod takes the lease for the gated pod and then lets it schedule. A
// pod that is still gated and cannot hold the lease is deleted by the version it
// was read at; a running pod is never deleted here.
func (c *Client) startPlainPod(ctx context.Context, pod *corev1.Pod, pvcName string) error {
	pods := c.kubeClient.CoreV1().Pods(c.namespace)
	if err := c.acquireLease(ctx, pvcName, leaseOf("pod", pod.Name, pod.UID)); err != nil {
		if len(pod.Spec.SchedulingGates) > 0 && (errors.Is(err, sandbox.ErrInUse) || errors.Is(err, sandbox.ErrVolumeMissing)) {
			if fresh, gerr := pods.Get(ctx, pod.Name, metav1.GetOptions{}); gerr == nil && fresh.UID == pod.UID && len(fresh.Spec.SchedulingGates) > 0 {
				_ = pods.Delete(ctx, pod.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID, ResourceVersion: &fresh.ResourceVersion}})
			}
		}
		return err
	}
	for attempt := 0; len(pod.Spec.SchedulingGates) > 0; attempt++ {
		next := pod.DeepCopy()
		next.Spec.SchedulingGates = nil
		_, err := pods.Update(ctx, next, metav1.UpdateOptions{})
		if err == nil {
			return nil
		}
		if !apierrors.IsConflict(err) || attempt == 4 {
			return fmt.Errorf("sandbox: release pod %q to the scheduler: %w", pod.Name, err)
		}
		name, uid := pod.Name, pod.UID
		if pod, err = pods.Get(ctx, name, metav1.GetOptions{}); err != nil {
			return fmt.Errorf("sandbox: reread pod %q: %w", name, err)
		}
		if pod.UID != uid {
			return fmt.Errorf("%w: pod %q was replaced before it was released", sandbox.ErrFenced, name)
		}
	}
	return nil
}

// startPlainJob is startPlainPod for a suspended Job.
func (c *Client) startPlainJob(ctx context.Context, job *batchv1.Job, pvcName string) error {
	jobs := c.kubeClient.BatchV1().Jobs(c.namespace)
	if err := c.acquireLease(ctx, pvcName, leaseOf("job", job.Name, job.UID)); err != nil {
		if job.Spec.Suspend != nil && *job.Spec.Suspend && (errors.Is(err, sandbox.ErrInUse) || errors.Is(err, sandbox.ErrVolumeMissing)) {
			if fresh, gerr := jobs.Get(ctx, job.Name, metav1.GetOptions{}); gerr == nil && fresh.UID == job.UID && fresh.Spec.Suspend != nil && *fresh.Spec.Suspend {
				background := metav1.DeletePropagationBackground
				_ = jobs.Delete(ctx, job.Name, metav1.DeleteOptions{PropagationPolicy: &background, Preconditions: &metav1.Preconditions{UID: &job.UID, ResourceVersion: &fresh.ResourceVersion}})
			}
		}
		return err
	}
	for attempt := 0; job.Spec.Suspend != nil && *job.Spec.Suspend; attempt++ {
		next := job.DeepCopy()
		next.Spec.Suspend = boolPtr(false)
		_, err := jobs.Update(ctx, next, metav1.UpdateOptions{})
		if err == nil {
			return nil
		}
		if !apierrors.IsConflict(err) || attempt == 4 {
			return fmt.Errorf("sandbox: start job %q: %w", job.Name, err)
		}
		name, uid := job.Name, job.UID
		if job, err = jobs.Get(ctx, name, metav1.GetOptions{}); err != nil {
			return fmt.Errorf("sandbox: reread job %q: %w", name, err)
		}
		if job.UID != uid {
			return fmt.Errorf("%w: job %q was replaced before it was started", sandbox.ErrFenced, name)
		}
	}
	return nil
}
