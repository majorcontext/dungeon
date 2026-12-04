package cluster

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/vocab"
)

// RestoreBoxDisk rebuilds spec.PVCName from the global snapshot spec.Snapshot: a
// disk named cold-<boxID>-<snapshot id>, a static PV pinned to the disk's zone,
// and a PVC bound to it, at no less than the snapshot's source disk size. A
// retry reuses the disk and pins the PV to the zone the disk was created in,
// not to a new ranking.
func (c *Client) RestoreBoxDisk(ctx context.Context, spec ColdRestoreSpec) (string, error) {
	compute, err := c.computeClient()
	if err != nil {
		return "", err
	}
	spec, err = c.fillRestoreFromClass(ctx, compute, spec)
	if err != nil {
		return "", err
	}
	if len(spec.Zones) != 1 || spec.SizeGiB <= 0 || spec.PVCName == "" || spec.Region == "" {
		return "", fmt.Errorf("sandbox: restore pvc %q: need a region, one zone and a positive size", spec.PVCName)
	}
	var snap ComputeSnapshot
	err = coldStep(ctx, "sandbox.restore.get_snapshot", func(ctx context.Context) error {
		snap, err = compute.GetSnapshot(ctx, spec.Snapshot)
		return err
	})
	if err != nil {
		return "", fmt.Errorf("sandbox: get snapshot %q: %w", spec.Snapshot, err)
	}
	if snap.Status != computeStatusReady {
		return "", fmt.Errorf("%w: %q is %s", ErrSnapshotNotReady, spec.Snapshot, snap.Status)
	}
	spec.SizeGiB = max(spec.SizeGiB, int(snap.DiskSizeGiB))
	diskName, err := coldObjectName(spec.BoxID, snap.ID)
	if err != nil {
		return "", err
	}
	handle, spec, err := c.ensureRestoreDisk(ctx, compute, spec, diskName)
	if err != nil {
		return "", fmt.Errorf("sandbox: restore disk %q: %w", diskName, err)
	}
	disk, err := waitCompute(ctx, "sandbox.restore.disk_wait", spec.Timeout, ErrDiskNotReady, diskName, func() (string, ComputeDisk, error) {
		d, err := compute.GetDisk(ctx, handle)
		return d.Status, d, err
	})
	if err != nil {
		return "", err
	}
	if disk.SourceSnapshot != spec.Snapshot {
		return "", fmt.Errorf("%w: disk %q has source snapshot %q, want %q", ErrExistingMismatch, diskName, disk.SourceSnapshot, spec.Snapshot)
	}
	if spec.Zones, err = diskZones(disk); err != nil {
		return "", err
	}
	var modes []corev1.PersistentVolumeAccessMode
	if err := coldStep(ctx, "sandbox.restore.pv_create", func(ctx context.Context) (err error) {
		modes, err = c.ensureColdPV(ctx, compute, spec, diskName, disk.Handle, corev1.PersistentVolumeReclaimDelete)
		return err
	}); err != nil {
		return "", err
	}
	var pvcName string
	err = coldStep(ctx, "sandbox.restore.pvc_create", func(ctx context.Context) error {
		pvcName, err = c.ensureColdPVC(ctx, spec, diskName, modes)
		return err
	})
	return pvcName, err
}

// diskZones returns the zone a PV for disk must allow, and fails closed when
// the disk reports none.
func diskZones(disk ComputeDisk) ([]string, error) {
	if disk.Zone == "" && len(disk.ReplicaZones) > 0 {
		return slices.Sorted(slices.Values(disk.ReplicaZones)), nil
	}
	if disk.Zone == "" {
		return nil, fmt.Errorf("%w: disk %q reports no zone", ErrExistingMismatch, disk.Name)
	}
	return []string{disk.Zone}, nil
}

// ensureRestoreDisk creates the restore disk unless an earlier attempt did, and
// returns the handle to wait on with spec.Zones set to the zone of a zonal disk
// that already exists. A FAILED disk is deleted and recreated.
func (c *Client) ensureRestoreDisk(ctx context.Context, compute ComputeClient, spec ColdRestoreSpec, diskName string) (string, ColdRestoreSpec, error) {
	insert := compute.InsertZoneDisk
	found, err := compute.ListZoneDisks(ctx, spec.Region, diskName)
	if err != nil {
		return "", spec, err
	}
	for _, d := range found {
		if d.Name == diskName {
			spec.Zones = []string{d.Zone}
		}
	}
	handle := compute.ZoneDiskHandle(spec.Zones[0], diskName)
	existing, err := compute.GetDisk(ctx, handle)
	switch {
	case err == nil && existing.Status == computeStatusFailed && spec.Region == c.computeRegion():
		// GCE can leave the deterministic disk FAILED; waiting on it never succeeds.
		err = coldStep(ctx, "sandbox.restore.delete_failed_disk", func(ctx context.Context) error {
			return c.deleteFailedColdDisk(ctx, compute, handle, diskName, existing, spec.Timeout)
		})
		if err == nil {
			err = coldStep(ctx, "sandbox.restore.disk_insert", func(ctx context.Context) error {
				return insert(ctx, diskName, spec)
			})
		}
	case errors.Is(err, ErrComputeNotFound):
		err = coldStep(ctx, "sandbox.restore.disk_insert", func(ctx context.Context) error {
			return insert(ctx, diskName, spec)
		})
	}
	return handle, spec, err
}

// deleteFailedColdDisk deletes the observed FAILED disk, fenced to its ID, and polls
// until Compute reports it gone and no PV names its handle. Both deletes are
// asynchronous (a PV with a finalizer stays Terminating), and recreating before
// then collides with the old name. The spawn task has a single retry, so the wait
// stays in this attempt. Expiry returns ErrDiskNotReady.
func (c *Client) deleteFailedColdDisk(ctx context.Context, compute ComputeClient, handle, name string, failed ComputeDisk, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	pvHandle := failed.Handle
	if err := c.deleteColdDisk(ctx, name, &failed); err != nil {
		return fmt.Errorf("sandbox: delete failed disk %q: %w", name, err)
	}
	slog.Default().Warn("sandbox: requested deletion of failed cold restore disk; recreating it once gone", "disk", name, "region", c.Region)
	delay := coldPollInitial
	for {
		_, err := compute.GetDisk(ctx, handle)
		if err != nil && !errors.Is(err, ErrComputeNotFound) {
			return fmt.Errorf("sandbox: get %q: %w", name, err)
		}
		if err != nil {
			pvs, err := c.coldPVs(ctx, compute)
			if err != nil {
				return err
			}
			if len(pvs[pvHandle]) == 0 {
				return nil
			}
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("%w: %q is still deleting", ErrDiskNotReady, name)
		}
		if err := coldPollSleep(ctx, min(delay, time.Until(deadline))); err != nil {
			return err
		}
		delay = min(delay*2, coldPollMax)
	}
}

// fillRestoreFromClass fills a blank region, disk type or zone from the
// client region and the box StorageClass, so no zone list lives in code. It ranks
// zones by Ready warm placeholders of the size class, then by Ready
// box-placement nodes; a box-derived offset breaks ties.
func (c *Client) fillRestoreFromClass(ctx context.Context, compute ComputeClient, spec ColdRestoreSpec) (ColdRestoreSpec, error) {
	if spec.Region == "" {
		spec.Region = c.computeRegion()
	}
	if len(spec.Zones) > 0 && spec.DiskType != "" {
		return spec, nil
	}
	name := c.diskStorageClass(spec.StorageClass)
	class, err := c.kubeClient.StorageV1().StorageClasses().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return spec, fmt.Errorf("sandbox: get storage class %q: %w", name, err)
	}
	if spec.DiskType == "" {
		spec.DiskType = class.Parameters["type"]
	}
	if spec.DiskType == "" {
		return spec, fmt.Errorf("%w: storage class %q has no type parameter", ErrColdRestoreUnsupported, name)
	}
	if len(spec.Zones) > 0 {
		return spec, nil
	}
	var zones []string
	for _, term := range class.AllowedTopologies {
		for _, req := range term.MatchLabelExpressions {
			if req.Key == compute.ZoneTopologyKey() {
				zones = append(zones, req.Values...)
			}
		}
	}
	slices.Sort(zones)
	zones = slices.Compact(zones)
	if len(zones) == 0 {
		zones = slices.Clone(c.DiskZones)
		slices.Sort(zones)
		zones = slices.Compact(zones)
	}
	if len(zones) == 0 {
		return spec, fmt.Errorf("%w: storage class %q offers no zone", ErrColdRestoreUnsupported, name)
	}
	zones = slices.DeleteFunc(zones, func(z string) bool { return slices.Contains(spec.AvoidZones, z) })
	if len(zones) == 0 {
		return spec, fmt.Errorf("%w: every zone of storage class %q is avoided: %w", ErrColdRestoreUnsupported, name, ErrNoZone)
	}
	h := fnv.New32a()
	h.Write([]byte(spec.BoxID))
	i := int(h.Sum32() % uint32(len(zones)))
	ranked := append(slices.Clone(zones[i:]), zones[:i]...)
	place, warmFit := c.zoneFit(nil, spec.SizeClass), (*zoneFit)(nil)
	if spec.Placement != nil {
		place = c.zoneFit(spec.Placement, spec.SizeClass)
		warmFit = &place
	}
	counts, nodesErr := c.schedulableNodesByZone(ctx, place)
	var warm map[string]int
	if spec.SizeClass != "" {
		warm, _ = c.warmPlaceholdersByZone(ctx, spec.SizeClass, warmFit)
	}
	if nodesErr == nil || warm != nil {
		slices.SortStableFunc(ranked, func(a, b string) int {
			if d := warm[b] - warm[a]; d != 0 {
				return d
			}
			return counts[b] - counts[a]
		})
	}
	spec.Zones = ranked[:1]
	return spec, nil
}

func (c *Client) warmPlaceholdersByZone(ctx context.Context, class vocab.SizeClass, fit *zoneFit) (map[string]int, error) {
	sel := c.labels.WarmPoolLabelKey + "," + c.labels.WarmPoolSizeClassLabelKey + "=" + string(class)
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return nil, err
	}
	nodes, err := c.kubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	zoneOf := map[string]string{}
	for _, n := range nodes.Items {
		if fit == nil || fit.matches(n.Labels) {
			zoneOf[n.Name] = n.Labels[corev1.LabelTopologyZone]
		}
	}
	counts := map[string]int{}
	for _, p := range pods.Items {
		if p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodRunning || !podReady(&p) {
			continue
		}
		if z := zoneOf[p.Spec.NodeName]; z != "" {
			counts[z]++
		}
	}
	return counts, nil
}

func (c *Client) schedulableNodesByZone(ctx context.Context, fit zoneFit) (map[string]int, error) {
	nodes, err := c.kubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{LabelSelector: fit.selector})
	if err != nil {
		return nil, err
	}
	counts := map[string]int{}
	for _, n := range nodes.Items {
		if n.Spec.Unschedulable || !fit.matches(n.Labels) {
			continue
		}
		for _, cond := range n.Status.Conditions {
			if cond.Type == corev1.NodeReady && cond.Status == corev1.ConditionTrue {
				counts[n.Labels[corev1.LabelTopologyZone]]++
			}
		}
	}
	return counts, nil
}

// boxDiskAccessModes rejects a second pod on the disk, even on the same node.
func boxDiskAccessModes() []corev1.PersistentVolumeAccessMode {
	return []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOncePod}
}

// ensureColdPV returns the modes of the PV it finds, which a prior attempt may have built.
func (c *Client) ensureColdPV(ctx context.Context, compute ComputeClient, spec ColdRestoreSpec, diskName, handle string, reclaim corev1.PersistentVolumeReclaimPolicy) ([]corev1.PersistentVolumeAccessMode, error) {
	class := c.diskStorageClass(spec.StorageClass)
	terms := make([]corev1.NodeSelectorTerm, len(spec.Zones))
	for i, zone := range spec.Zones {
		terms[i] = corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{
			{Key: compute.ZoneTopologyKey(), Operator: corev1.NodeSelectorOpIn, Values: []string{zone}}}}
	}
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: diskName},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: *resource.NewQuantity(int64(spec.SizeGiB)<<30, resource.BinarySI)},
			AccessModes:                   boxDiskAccessModes(),
			PersistentVolumeReclaimPolicy: reclaim,
			StorageClassName:              class,
			ClaimRef:                      &corev1.ObjectReference{Kind: "PersistentVolumeClaim", Namespace: c.namespace, Name: spec.PVCName},
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{Driver: compute.CSIDriver(), VolumeHandle: handle, FSType: "ext4"}},
			NodeAffinity: &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{NodeSelectorTerms: terms}},
		},
	}
	pvClient := c.kubeClient.CoreV1().PersistentVolumes()
	got, err := pvClient.Create(ctx, pv, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		got, err = pvClient.Get(ctx, pv.Name, metav1.GetOptions{})
	}
	if err != nil {
		return nil, fmt.Errorf("sandbox: restore pv %q: %w", pv.Name, err)
	}
	if got.DeletionTimestamp != nil || got.Status.Phase == corev1.VolumeReleased || got.Spec.CSI == nil || got.Spec.CSI.VolumeHandle != handle ||
		got.Spec.ClaimRef == nil || got.Spec.ClaimRef.Name != spec.PVCName || got.Spec.ClaimRef.Namespace != c.namespace {
		return nil, fmt.Errorf("%w: pv %q does not match disk %q for pvc %q", ErrExistingMismatch, pv.Name, handle, spec.PVCName)
	}
	return got.Spec.AccessModes, nil
}

// ensureColdPVC requests the access modes of the PV it binds, so a restore never
// changes the mode of an existing disk.
func (c *Client) ensureColdPVC(ctx context.Context, spec ColdRestoreSpec, diskName string, modes []corev1.PersistentVolumeAccessMode) (string, error) {
	pvc := buildPVC(spec.PVCName, c.namespace, c.diskStorageClass(spec.StorageClass), spec.SizeGiB)
	pvc.Spec.AccessModes = slices.Clone(modes)
	pvc.Spec.VolumeName = diskName
	c.labels.stampDisk(pvc, spec.Fence)
	pvcClient := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	got, err := pvcClient.Create(ctx, pvc, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		got, err = pvcClient.Get(ctx, spec.PVCName, metav1.GetOptions{})
		if err == nil && spec.ReplaceStalePVC && got.DeletionTimestamp == nil && got.Spec.VolumeName != diskName {
			if !sandbox.Acts(c.labels.diskFence(got), spec.Fence, sandbox.ForDelete) {
				return "", fmt.Errorf("%w: pvc %q belongs to a later or unprovable holder", sandbox.ErrFenced, got.Name)
			}
			if err = deleteDiskFencedBy(ctx, pvcClient, got.Name, got.UID, got.ResourceVersion); err == nil {
				got, err = pvcClient.Create(ctx, pvc, metav1.CreateOptions{})
			}
		}
	}
	if err != nil {
		return "", fmt.Errorf("sandbox: restore pvc %q: %w", spec.PVCName, err)
	}
	if got.DeletionTimestamp != nil || got.Spec.VolumeName != diskName {
		return "", fmt.Errorf("%w: pvc %q is terminating or bound to %q, want %q", ErrExistingMismatch, spec.PVCName, got.Spec.VolumeName, diskName)
	}
	return got.Name, c.labels.raiseDiskFence(ctx, pvcClient, got, spec.Fence)
}

// zoneFit selects the nodes that count toward the capacity of a zone.
type zoneFit struct {
	selector string
	matches  func(labels map[string]string) bool
}

// zoneFit fits the fleet placement for nil. A placement of another region also needs its architecture and, under runsc, a ready runsc node.
func (c *Client) zoneFit(p *NodePlacement, class vocab.SizeClass) zoneFit {
	if p == nil {
		p = &c.Placement
	}
	eff := c.EffectivePlacement(*p)
	return zoneFit{c.nodeLabelSelector(eff, class), func(l map[string]string) bool {
		return (!c.RunscProfile() || l[c.labels.RunscReadyLabel] == "true") && c.matchesNode(eff, class, l)
	}}
}
