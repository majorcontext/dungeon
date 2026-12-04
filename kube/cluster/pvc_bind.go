package cluster

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

var (
	claimBindPollInterval  = 250 * time.Millisecond
	claimBindNudgeInterval = 2 * time.Second
	claimBindTimeout       = 15 * time.Second
)

var poolPlaceholderRateLimitSignatures = []string{
	"RESOURCE_OPERATION_RATE_EXCEEDED",
	"Too frequent operations from the source resource",
}

type BoxDiskVolumeReader interface {
	BoxDiskVolumeName(ctx context.Context, boxPVCName string) (volumeName string, found bool, err error)
}

var _ BoxDiskVolumeReader = (*Client)(nil)

func (c *Client) PoolPlaceholderRateLimited(ctx context.Context, name string) (bool, error) {
	listCtx, cancel := context.WithTimeout(ctx, bootTimingsEventReadTimeout)
	defer cancel()
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(listCtx, name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("sandbox: get pool placeholder %q: %w", name, err)
	}
	if pvc.GetUID() == "" {
		return false, nil
	}
	events, err := c.kubeClient.CoreV1().Events(c.namespace).List(listCtx, metav1.ListOptions{
		FieldSelector: "involvedObject.uid=" + string(pvc.GetUID()),
	})
	if err != nil {
		return false, fmt.Errorf("sandbox: list events for pool placeholder %q: %w", name, err)
	}
	for _, ev := range events.Items {
		if ev.Type != corev1.EventTypeWarning {
			continue
		}
		for _, sig := range poolPlaceholderRateLimitSignatures {
			if strings.Contains(ev.Message, sig) {
				return true, nil
			}
		}
	}
	return false, nil
}

func (c *Client) waitPoolPVCBound(ctx context.Context, name string) (bool, error) {
	pvcClient := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	deadline := time.Now().Add(claimBindTimeout)
	c.nudgeBoxPVCBind(ctx, name)
	nextNudge := time.Now().Add(claimBindNudgeInterval)
	for {
		pvc, err := pvcClient.Get(ctx, name, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			return false, nil
		case err != nil:
			return false, err
		case pvc.Status.Phase == corev1.ClaimBound:
			return true, nil
		}
		if !time.Now().Before(deadline) {
			return false, nil
		}
		if !time.Now().Before(nextNudge) {
			c.nudgeBoxPVCBind(ctx, name)
			nextNudge = time.Now().Add(claimBindNudgeInterval)
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(claimBindPollInterval):
		}
	}
}

func (c *Client) nudgeBoxPVCBind(ctx context.Context, name string) {
	patch := []byte(fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`,
		c.labels.ClaimPoolBindNudgeAnnotation, time.Now().UTC().Format(time.RFC3339Nano)))
	_, _ = c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).
		Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
}

func (c *Client) waitPoolPVCGone(ctx context.Context, name string, timeout time.Duration) {
	pvcClient := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	deadline := time.Now().Add(timeout)
	for {
		_, err := pvcClient.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return
		}
		if !time.Now().Before(deadline) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(claimBindPollInterval):
		}
	}
}

func (c *Client) BoxDiskVolumeName(ctx context.Context, boxPVCName string) (string, bool, error) {
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, boxPVCName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("sandbox: get box pvc %q to read volume name: %w", boxPVCName, err)
	}
	return pvc.Spec.VolumeName, true, nil
}
