package cluster

import (
	"context"
	"errors"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/majorcontext/dungeon/sandbox"
)

const restorePinPrefix = "r:"

// IsRestorePin reports whether p came from RestorePin.
func IsRestorePin(p sandbox.Pin) bool { return strings.HasPrefix(p.Condition(), restorePinPrefix) }

// RestorePin pins a restored disk that was never mounted or attached; nil when
// it was, or when a non-zero f is not its stamp.
func (c *Client) RestorePin(ctx context.Context, name string, f sandbox.Fence) (*sandbox.Pin, error) {
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("sandbox: get pvc %q: %w", name, err)
	}
	if f != (sandbox.Fence{}) && c.labels.diskFence(pvc) != f {
		return nil, nil
	}
	if pvc.Annotations[c.labels.MountSeqAnnotation] != "" {
		return nil, nil
	}
	if inUse, err := c.pvcInUseByAnyPod(ctx, name); err != nil || inUse {
		return nil, err
	}
	if _, _, err := c.neverAttachedColdDisk(ctx, name); errors.Is(err, ErrNotRelocatable) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	pin := c.diskPin(name, restorePinPrefix+string(pvc.UID)+"/"+pvc.ResourceVersion)
	return &pin, nil
}

// DeleteRestorePinned deletes the pinned PVC and waits for its volume and disk to go.
func (c *Client) DeleteRestorePinned(ctx context.Context, p sandbox.Pin, f sandbox.Fence) error {
	name := p.Volume.Ref()
	uid, rv, ok := strings.Cut(strings.TrimPrefix(p.Condition(), restorePinPrefix), "/")
	if !ok || uid == "" || rv == "" {
		return fmt.Errorf("sandbox: delete pinned pvc %q: malformed restore pin %q", name, p.Condition())
	}
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("sandbox: get pvc %q: %w", name, err)
	}
	if string(pvc.UID) != uid || pvc.ResourceVersion != rv {
		return fmt.Errorf("%w: pvc %q was replaced or mounted since it was pinned", sandbox.ErrFenced, name)
	}
	if inUse, err := c.pvcInUseByAnyPod(ctx, name); err != nil {
		return fmt.Errorf("sandbox: check pod usage of pvc %q: %w", name, err)
	} else if inUse {
		return fmt.Errorf("%w: pvc %q is mounted by a pod", sandbox.ErrFenced, name)
	}
	disk, _, err := c.neverAttachedColdDisk(ctx, name)
	if errors.Is(err, ErrNotRelocatable) {
		return fmt.Errorf("%w: pvc %q was attached: %v", sandbox.ErrFenced, name, err)
	}
	if err != nil {
		return err
	}
	return c.deleteRestore(ctx, disk, pvc, f)
}

const relocatePinPrefix = "u:"

// IsRelocatePin reports whether p came from RelocatePin.
func IsRelocatePin(p sandbox.Pin) bool { return strings.HasPrefix(p.Condition(), relocatePinPrefix) }

// RelocatePin pins the UID and version of a restored PVC that a stockout may
// move. A pending pod and a mount that no node reached do not matter; the
// delete proves again that no node holds it and that Compute shows no
// attachment, and a later mount moves the version and fails the pin.
func (c *Client) RelocatePin(ctx context.Context, name string) (*sandbox.Pin, error) {
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("sandbox: get pvc %q: %w", name, err)
	}
	pin := c.diskPin(name, relocatePinPrefix+string(pvc.UID)+"/"+pvc.ResourceVersion)
	return &pin, nil
}

// DeleteRelocatePinned deletes the PVC of a relocate pin as DeleteUnattachedRestore does.
func (c *Client) DeleteRelocatePinned(ctx context.Context, p sandbox.Pin, f sandbox.Fence) error {
	name := p.Volume.Ref()
	uid, rv, ok := strings.Cut(strings.TrimPrefix(p.Condition(), relocatePinPrefix), "/")
	if !ok || uid == "" || rv == "" {
		return fmt.Errorf("sandbox: delete pinned pvc %q: malformed relocate pin %q", name, p.Condition())
	}
	disk, pvc, err := c.unattachedColdDisk(ctx, name)
	if err != nil {
		return err
	}
	if string(pvc.UID) != uid || pvc.ResourceVersion != rv {
		return fmt.Errorf("%w: pvc %q was replaced or mounted since it was pinned", sandbox.ErrFenced, name)
	}
	return c.deleteRestore(ctx, disk, pvc, f)
}
