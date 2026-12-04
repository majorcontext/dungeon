package cluster

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/majorcontext/dungeon/sandbox"
)

// DiskMove names the provider disk of a box disk and the zones that can attach it.
type DiskMove struct {
	Handle string
	Zones  []string
	Bound  bool
}

// ErrDiskAttached means a node of any site still holds the provider disk.
var ErrDiskAttached = errors.New("sandbox: the provider disk is attached")

// ExportDisk sets the reclaim policy of the volume of pvcName to Retain, so a
// delete of the PVC or the PV keeps the provider disk, and reads the disk.
func (c *Client) ExportDisk(ctx context.Context, pvcName string) (DiskMove, error) {
	compute, err := c.computeClient()
	if err != nil {
		return DiskMove{}, err
	}
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, pvcName, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err), err == nil && pvc.DeletionTimestamp != nil:
		return DiskMove{}, notFoundError(pvcName)
	case err != nil:
		return DiskMove{}, fmt.Errorf("sandbox: get pvc %q: %w", pvcName, err)
	case pvc.Spec.VolumeName == "":
		return DiskMove{}, fmt.Errorf("sandbox: export pvc %q: no bound disk: %w", pvcName, errors.ErrUnsupported)
	}
	pvs := c.kubeClient.CoreV1().PersistentVolumes()
	pv, err := pvs.Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if err != nil {
		return DiskMove{}, fmt.Errorf("sandbox: get pv %q: %w", pvc.Spec.VolumeName, err)
	}
	if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != compute.CSIDriver() {
		return DiskMove{}, fmt.Errorf("sandbox: export pv %q: not a disk of %s: %w", pv.Name, compute.CSIDriver(), errors.ErrUnsupported)
	}
	if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		patch := []byte(`{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}`)
		if _, err := pvs.Patch(ctx, pv.Name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
			return DiskMove{}, fmt.Errorf("sandbox: retain pv %q: %w", pv.Name, err)
		}
	}
	disk, err := compute.GetDisk(ctx, pv.Spec.CSI.VolumeHandle)
	if err != nil {
		return DiskMove{}, fmt.Errorf("sandbox: get disk %q: %w", pv.Spec.CSI.VolumeHandle, err)
	}
	zones, err := diskZones(disk)
	return DiskMove{Handle: pv.Spec.CSI.VolumeHandle, Zones: zones}, err
}

// ImportDisk binds pvcName to the provider disk handle: a static PV with the
// Retain policy and the zones of the disk, and a PVC bound to it that f stamps.
// A retry with the same handle takes the objects it finds; a Released PV fails
// ErrExistingMismatch, because it binds no new claim.
func (c *Client) ImportDisk(ctx context.Context, pvcName, handle, storageClass string, f sandbox.Fence) (DiskMove, error) {
	compute, err := c.computeClient()
	if err != nil {
		return DiskMove{}, err
	}
	disk, err := compute.GetDisk(ctx, handle)
	if errors.Is(err, ErrComputeNotFound) {
		return DiskMove{}, notFoundError(handle)
	}
	if err != nil {
		return DiskMove{}, fmt.Errorf("sandbox: get disk %q: %w", handle, err)
	}
	if disk.InUse {
		return DiskMove{}, fmt.Errorf("%w: %q", ErrDiskAttached, handle)
	}
	zones, err := diskZones(disk)
	if err != nil {
		return DiskMove{}, err
	}
	if disk.SizeGiB <= 0 || disk.Name == "" {
		return DiskMove{}, fmt.Errorf("sandbox: import disk %q: the provider reports no name or size", handle)
	}
	spec := ColdRestoreSpec{PVCName: pvcName, Zones: zones, SizeGiB: int(disk.SizeGiB), StorageClass: storageClass, Fence: f}
	modes, err := c.ensureColdPV(ctx, compute, spec, disk.Name, handle, corev1.PersistentVolumeReclaimRetain)
	if err != nil {
		return DiskMove{}, err
	}
	if _, err := c.ensureColdPVC(ctx, spec, disk.Name, modes); err != nil {
		return DiskMove{}, err
	}
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, pvcName, metav1.GetOptions{})
	if err != nil {
		return DiskMove{}, fmt.Errorf("sandbox: get pvc %q: %w", pvcName, err)
	}
	return DiskMove{Handle: handle, Zones: zones, Bound: pvc.Status.Phase == corev1.ClaimBound}, nil
}
