package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/vocab"
)

// ErrNotRelocatable means a box disk is not a restored cold disk that no
// instance ever attached, or that no other zone can take.
var ErrNotRelocatable = errors.New("sandbox: disk is not an unattached cold restore with another zone to go to")

// ErrNoZone means no configured zone remains after the exclusions. It proves nothing about the disk; the relocation callers prove that.
var ErrNoZone = fmt.Errorf("%w: no zone can take the disk", ErrNotRelocatable)

const (
	relocateDeleteWait = 3 * time.Minute
	// relocateSnapshotMaxAge keeps a day of margin under the 30 day cold snapshot sweep.
	relocateSnapshotMaxAge = 29 * 24 * time.Hour
)

// UnattachedRestore is a restored cold disk that nothing ever attached.
// Avoid lists the zones a new restore must not use. Exhausted means only the
// zones that the hints named remain.
type UnattachedRestore struct {
	Snapshot  string
	Avoid     []string
	Exhausted bool
}

// UnattachedRestore proves that the PVC is bound to a cold- restore disk that
// no instance ever attached and that no pod of a node holds, and that a zone
// outside the disk's zones, and then outside hints too when one remains, can
// restore the same snapshot. Anything else returns ErrNotRelocatable.
func (c *Client) UnattachedRestore(ctx context.Context, pvcName, storageClassOverride string, hints []string) (UnattachedRestore, error) {
	disk, _, err := c.unattachedColdDisk(ctx, pvcName)
	if err != nil {
		return UnattachedRestore{}, err
	}
	old := []string{disk.Zone}
	for i, avoid := range [][]string{append(slices.Clone(old), hints...), old} {
		spec := ColdRestoreSpec{BoxID: pvcName, StorageClass: storageClassOverride, AvoidZones: avoid}
		_, err := c.fillRestoreFromClass(ctx, c.Compute, spec)
		if err == nil {
			return UnattachedRestore{Snapshot: disk.SourceSnapshot, Avoid: avoid, Exhausted: i == 1 && len(hints) > 0}, nil
		}
		if !errors.Is(err, ErrNoZone) {
			return UnattachedRestore{}, err
		}
	}
	return UnattachedRestore{}, fmt.Errorf("%w: no zone outside %v", ErrNoZone, old)
}

// UnattachedSource returns the source snapshot of a restore that UnattachedRestore would accept, with no check for another zone.
func (c *Client) UnattachedSource(ctx context.Context, pvcName string) (string, error) {
	disk, _, err := c.unattachedColdDisk(ctx, pvcName)
	return disk.SourceSnapshot, err
}

func (c *Client) unattachedColdDisk(ctx context.Context, pvcName string) (ComputeDisk, *corev1.PersistentVolumeClaim, error) {
	disk, pvc, err := c.neverAttachedColdDisk(ctx, pvcName)
	if err != nil {
		return ComputeDisk{}, nil, err
	}
	snap, err := c.Compute.GetSnapshot(ctx, disk.SourceSnapshot)
	if err != nil {
		return ComputeDisk{}, nil, fmt.Errorf("%w: snapshot %q: %v", ErrNotRelocatable, disk.SourceSnapshot, err)
	}
	if snap.Status != computeStatusReady || snap.Created.IsZero() || time.Since(snap.Created) > relocateSnapshotMaxAge {
		return ComputeDisk{}, nil, fmt.Errorf("%w: snapshot %q is not ready or is near its retention", ErrNotRelocatable, snap.Name)
	}
	return disk, pvc, nil
}

// neverAttachedColdDisk returns the cold restore disk of a PVC that no node
// holds and that Compute shows never attached.
func (c *Client) neverAttachedColdDisk(ctx context.Context, pvcName string) (ComputeDisk, *corev1.PersistentVolumeClaim, error) {
	compute, err := c.computeClient()
	if err != nil {
		return ComputeDisk{}, nil, err
	}
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, pvcName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) || (err == nil && pvc.Spec.VolumeName == "") {
		return ComputeDisk{}, nil, fmt.Errorf("%w: pvc %q has no volume", ErrNotRelocatable, pvcName)
	}
	if err != nil {
		return ComputeDisk{}, nil, fmt.Errorf("sandbox: get pvc %q: %w", pvcName, err)
	}
	pv, err := c.kubeClient.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if err != nil {
		return ComputeDisk{}, nil, fmt.Errorf("sandbox: get pv %q: %w", pvc.Spec.VolumeName, err)
	}
	if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != compute.CSIDriver() || !strings.HasPrefix(pv.Name, coldPrefix) {
		return ComputeDisk{}, nil, fmt.Errorf("%w: pv %q is not a cold restore", ErrNotRelocatable, pv.Name)
	}
	if held, err := c.pvcHeldByNode(ctx, pvcName); err != nil || held {
		if err != nil {
			return ComputeDisk{}, nil, err
		}
		return ComputeDisk{}, nil, fmt.Errorf("%w: a pod on a node holds pvc %q", ErrNotRelocatable, pvcName)
	}
	disk, err := compute.GetDisk(ctx, pv.Spec.CSI.VolumeHandle)
	if err != nil {
		return ComputeDisk{}, nil, fmt.Errorf("sandbox: get disk of pv %q: %w", pv.Name, err)
	}
	if !disk.LastAttach.IsZero() || disk.InUse || disk.SourceSnapshot == "" || disk.Status != computeStatusReady {
		return ComputeDisk{}, nil, fmt.Errorf("%w: disk %q was attached, has no source snapshot or is not ready", ErrNotRelocatable, disk.Name)
	}
	return disk, pvc, nil
}

func (c *Client) pvcHeldByNode(ctx context.Context, pvcName string) (bool, error) {
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return false, fmt.Errorf("sandbox: list pods: %w", err)
	}
	for i := range pods.Items {
		for _, v := range pods.Items[i].Spec.Volumes {
			if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == pvcName && pods.Items[i].Spec.NodeName != "" {
				return true, nil
			}
		}
	}
	return false, nil
}

// DeleteUnattachedRestore deletes the PVC of a disk that UnattachedRestore
// accepts, fenced on its claim stamp, and waits until the volume and the
// Compute disk are gone, so a new restore of the snapshot can take the names.
func (c *Client) DeleteUnattachedRestore(ctx context.Context, pvcName string, f sandbox.Fence) error {
	disk, pvc, err := c.unattachedColdDisk(ctx, pvcName)
	if err != nil {
		return err
	}
	return c.deleteRestore(ctx, disk, pvc, f)
}

func (c *Client) deleteRestore(ctx context.Context, disk ComputeDisk, pvc *corev1.PersistentVolumeClaim, f sandbox.Fence) error {
	pvcName := pvc.Name
	if !sandbox.Acts(c.labels.diskFence(pvc), f, sandbox.ForDelete) {
		return fmt.Errorf("%w: pvc %q belongs to a later or unprovable holder", sandbox.ErrFenced, pvcName)
	}
	volume := pvc.Spec.VolumeName
	if err := deleteDiskFencedBy(ctx, c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace), pvcName, pvc.UID, pvc.ResourceVersion); err != nil {
		return err
	}
	compute := c.Compute
	deadline := time.Now().Add(relocateDeleteWait)
	for delay := coldPollInitial; ; delay = min(delay*2, coldPollMax) {
		_, pvcErr := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, pvcName, metav1.GetOptions{})
		_, pvErr := c.kubeClient.CoreV1().PersistentVolumes().Get(ctx, volume, metav1.GetOptions{})
		_, diskErr := compute.GetDisk(ctx, disk.Handle)
		if apierrors.IsNotFound(pvcErr) && apierrors.IsNotFound(pvErr) && errors.Is(diskErr, ErrComputeNotFound) {
			return nil
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("%w: %q is still deleting", ErrDiskNotReady, pvcName)
		}
		if err := coldPollSleep(ctx, delay); err != nil {
			return err
		}
	}
}

// ZoneWithRoom proves that the PVC is bound to a provider disk that no pod of
// a node holds and no instance uses, and that a zone outside the disk's zone,
// and then outside hints too when one remains, has a schedulable node or a
// Ready warm placeholder of the size class. It returns the zones to avoid.
// ErrNoZone means the disk zone and hints exclude every zone; a zone with no
// room that they leave returns a NoRoomError, since it may scale up.
// Anything else returns ErrNotRelocatable.
func (c *Client) ZoneWithRoom(ctx context.Context, pvcName, storageClassOverride string, sizeClass vocab.SizeClass, hints []string) (avoidZones []string, exhausted bool, err error) {
	compute, err := c.computeClient()
	if err != nil {
		return nil, false, err
	}
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, pvcName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) || (err == nil && (pvc.Spec.VolumeName == "" || pvc.DeletionTimestamp != nil)) {
		return nil, false, fmt.Errorf("%w: pvc %q has no live volume", ErrNotRelocatable, pvcName)
	}
	if err != nil {
		return nil, false, fmt.Errorf("sandbox: get pvc %q: %w", pvcName, err)
	}
	pv, err := c.kubeClient.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if err != nil {
		return nil, false, fmt.Errorf("sandbox: get pv %q: %w", pvc.Spec.VolumeName, err)
	}
	if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != compute.CSIDriver() {
		return nil, false, fmt.Errorf("%w: pv %q is not a disk of %s", ErrNotRelocatable, pv.Name, compute.CSIDriver())
	}
	if held, err := c.pvcHeldByNode(ctx, pvcName); err != nil || held {
		if err != nil {
			return nil, false, err
		}
		return nil, false, fmt.Errorf("%w: a pod on a node holds pvc %q", ErrNotRelocatable, pvcName)
	}
	disk, err := compute.GetDisk(ctx, pv.Spec.CSI.VolumeHandle)
	if err != nil {
		return nil, false, fmt.Errorf("sandbox: get disk of pv %q: %w", pv.Name, err)
	}
	if disk.InUse || disk.Status != computeStatusReady || disk.Zone == "" {
		return nil, false, fmt.Errorf("%w: disk %q is in use, not ready or not zonal", ErrNotRelocatable, disk.Name)
	}
	old := []string{disk.Zone}
	allExcluded := false
	var open []string
	for i, avoid := range [][]string{append(slices.Clone(old), hints...), old} {
		spec, err := c.fillRestoreFromClass(ctx, compute, ColdRestoreSpec{BoxID: pvcName, StorageClass: storageClassOverride, SizeClass: sizeClass, AvoidZones: avoid})
		if errors.Is(err, ErrNoZone) {
			allExcluded = allExcluded || i == 0
			continue
		}
		if err != nil {
			return nil, false, err
		}
		if open == nil {
			open = avoid
		}
		room, err := c.zoneRoom(ctx, spec.Zones[0], sizeClass)
		if err != nil {
			return nil, false, err
		}
		if room > 0 {
			return avoid, i == 1 && allExcluded && len(hints) > 0, nil
		}
	}
	if allExcluded {
		return nil, false, fmt.Errorf("%w: no zone with room outside %v", ErrNoZone, old)
	}
	return nil, false, &NoRoomError{Avoid: open, old: old}
}

// NoRoomError reports that a zone outside the disk's zone exists but has no node. Avoid lists the zones a restore must skip to reach it.
type NoRoomError struct {
	Avoid []string
	old   []string
}

func (e *NoRoomError) Error() string {
	return fmt.Sprintf("%v: no zone with room outside %v", ErrNotRelocatable, e.old)
}

func (e *NoRoomError) Unwrap() error { return ErrNotRelocatable }

func (c *Client) zoneRoom(ctx context.Context, zone string, class vocab.SizeClass) (int, error) {
	nodes, err := c.schedulableNodesByZone(ctx, c.zoneFit(nil, class))
	if err != nil {
		return 0, err
	}
	warm, err := c.warmPlaceholdersByZone(ctx, class, nil)
	if err != nil {
		return 0, err
	}
	return nodes[zone] + warm[zone], nil
}

// PVCZones returns the zones that the volume of the PVC allows.
func (c *Client) PVCZones(ctx context.Context, pvcName string) ([]string, error) {
	compute, err := c.computeClient()
	if err != nil {
		return nil, err
	}
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, pvcName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("sandbox: get pvc %q: %w", pvcName, err)
	}
	pv, err := c.kubeClient.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("sandbox: get pv %q: %w", pvc.Spec.VolumeName, err)
	}
	var zones []string
	if pv.Spec.NodeAffinity != nil && pv.Spec.NodeAffinity.Required != nil {
		for _, term := range pv.Spec.NodeAffinity.Required.NodeSelectorTerms {
			for _, req := range term.MatchExpressions {
				if req.Key == compute.ZoneTopologyKey() {
					zones = append(zones, req.Values...)
				}
			}
		}
	}
	slices.Sort(zones)
	return slices.Compact(zones), nil
}
