package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/majorcontext/dungeon/sandbox/redact"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/vocab"
)

const (
	coldPrefix          = sandbox.ColdNamePrefix
	coldPollInitial     = 250 * time.Millisecond
	coldPollMax         = 2 * time.Second
	computeStatusReady  = "READY"
	computeStatusFailed = "FAILED"
	// Compute rolls back a snapshot whose insert operation fails through
	// computeStatusDeleting.
	computeStatusDeleting = "DELETING"
)

// ErrColdRestoreUnsupported means the storage class cannot restore a cold disk.
var ErrColdRestoreUnsupported = errors.New("sandbox: storage class cannot restore a cold disk")

var (
	// ErrComputeNotFound and ErrComputeNotConfigured report a missing compute resource
	// and an unset compute client.
	ErrComputeNotFound      = errors.New("sandbox: compute resource not found")
	ErrComputeNotConfigured = errors.New("sandbox: compute client is not configured")
	// ErrComputeOperationFailed wraps the error a completed operation reports.
	ErrComputeOperationFailed = errors.New("sandbox: compute operation failed")
)

// ComputeSnapshot and ComputeDisk carry only the fields the cold tier
// reads. Source and Handle values are project-relative paths;
// SourceSnapshot is a snapshot name.
type ComputeSnapshot struct {
	ID           uint64
	Name         string
	Created      time.Time
	SourceDisk   string
	Status       string
	StorageBytes int64
	DiskSizeGiB  int64
	// Labels carry the fence of the claim that took the snapshot.
	Labels          map[string]string
	StorageLocation string
}

// ComputeDisk is a provider disk as read back by ComputeClient.
type ComputeDisk struct {
	ID             uint64
	Name           string
	Created        time.Time
	Status         string
	SourceSnapshot string
	Handle         string
	Zone           string
	ReplicaZones   []string // a regional disk has no Zone
	SizeGiB        int64
	LastAttach     time.Time
	InUse          bool
}

// ComputeClient is the disk and snapshot API of one provider account; package
// gcp implements it. Get methods return ErrComputeNotFound for an absent
// object. GetDisk takes the CSI volume handle of a disk. WaitOperation
// waits for the operation that InsertSnapshot returns. CSIDriver and
// ZoneTopologyKey name the volume driver and the node-affinity key of its
// zones; ZoneDiskHandle builds the CSI volume handle of a zonal disk.
type ComputeClient interface {
	CSIDriver() string
	ZoneTopologyKey() string
	ZoneDiskHandle(zone, name string) string
	GetSnapshot(ctx context.Context, name string) (ComputeSnapshot, error)
	ListSnapshots(ctx context.Context, prefix string) ([]ComputeSnapshot, error)
	InsertSnapshot(ctx context.Context, name, sourceDisk, location string, labels map[string]string) (op string, err error)
	WaitOperation(ctx context.Context, op string) error
	DeleteSnapshot(ctx context.Context, name string) error
	GetDisk(ctx context.Context, handle string) (ComputeDisk, error)
	InsertZoneDisk(ctx context.Context, name string, spec ColdRestoreSpec) error
	ListZoneDisks(ctx context.Context, region, prefix string) ([]ComputeDisk, error)
	DeleteZoneDisk(ctx context.Context, zone, name string) error
}

// ColdDisk is a zonal restore disk. Snapshot names its source snapshot.
type ColdDisk struct {
	Name     string
	Snapshot string
	Created  time.Time
}

// ErrColdDiskBound refuses to delete a disk whose PersistentVolume is held by a claim or changed.
var ErrColdDiskBound = errors.New("sandbox: cold disk is bound to a volume claim")

// ColdSnapshot is one cold- global snapshot and the fence that stamped it.
type ColdSnapshot struct {
	Name    string
	Created time.Time
	Fence   sandbox.Fence
	Ready   bool
	Bytes   int64
	// Source is the PVC whose volume the snapshot was taken from; empty when no PVC is bound to it.
	Source string
	// Site is the region that took the snapshot; empty for one taken before the label.
	Site string
}

// ColdRestoreSpec describes one RestoreBoxDisk call. Blank Region, DiskType and
// Zones are filled from the box StorageClass.
type ColdRestoreSpec struct {
	BoxID        string
	Snapshot     string
	PVCName      string
	Region       string
	Zones        []string
	SizeGiB      int
	DiskType     string
	StorageClass string
	// SizeClass ranks restore zones by warm placeholders of that class.
	SizeClass vocab.SizeClass
	Placement *NodePlacement
	Timeout   time.Duration
	// ReplaceStalePVC deletes a PVCName bound to another volume; otherwise it fails.
	ReplaceStalePVC bool
	// Fence stamps a PVC that this restore creates.
	Fence      sandbox.Fence
	AvoidZones []string
}

func (c *Client) computeRegion() string {
	if c.ComputeRegion != "" {
		return c.ComputeRegion
	}
	return c.Region
}

func (c *Client) computeClient() (ComputeClient, error) {
	if c.Compute == nil {
		return nil, ErrComputeNotConfigured
	}
	return c.Compute, nil
}

var rfc1035 = regexp.MustCompile(`^[a-z]([-a-z0-9]*[a-z0-9])?$`)

// A TypeID box ID contains an underscore, which GCP names reject.
func coldObjectName(boxID string, id uint64) (string, error) {
	name := coldPrefix + strings.ReplaceAll(boxID, "_", "-") + "-" + strconv.FormatUint(id, 10)
	if len(name) > 63 || !rfc1035.MatchString(name) {
		return "", fmt.Errorf("sandbox: box id %q makes invalid cold object name %q", boxID, name)
	}
	return name, nil
}

func tokenSnapshotID(token string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(token))
	return h.Sum64()
}

// SnapshotBoxDiskFenced snapshots sourcePVC into the global snapshot
// cold-<boxID>-<hash of f.Token> and returns its name and a pin on the PVC's UID
// and resource version, which DeletePinned fences on. It waits until the snapshot
// is READY, or timeout elapses, then returns ErrSnapshotNotReady. The
// token is unique per hibernate and stable across its retries, so a retry reuses
// the snapshot and a later hibernate of a surviving disk never adopts an older
// one. A failed insert returns its own error, because compute deletes the failed
// snapshot. The snapshot carries f as labels, so a later delete can classify it.
// A non-empty version is the resourceVersion the caller read before it checked that the
// disk was quiet; a PVC that moved since fails ErrExistingMismatch, so the pin
// never covers a mount that began during the snapshot.
func (c *Client) SnapshotBoxDiskFenced(ctx context.Context, boxID, sourcePVC string, sourceUID types.UID, version string, f sandbox.Fence, timeout time.Duration) (ref string, pin sandbox.Pin, err error) {
	return c.snapshotBoxDisk(ctx, boxID, sourcePVC, sourceUID, version, f, c.snapshotLabels(f), timeout)
}

func (c *Client) snapshotBoxDisk(ctx context.Context, boxID, sourcePVC string, sourceUID types.UID, version string, f sandbox.Fence, labels map[string]string, timeout time.Duration) (ref string, pin sandbox.Pin, err error) {
	token := f.Token
	deadline := time.Now().Add(timeout)
	compute, err := c.computeClient()
	if err != nil {
		return "", sandbox.Pin{}, err
	}
	pvcClient := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	pvc, err := pvcClient.Get(ctx, sourcePVC, metav1.GetOptions{})
	if err != nil {
		return "", sandbox.Pin{}, fmt.Errorf("sandbox: get pvc %q: %w", sourcePVC, err)
	}
	if pvc.UID != sourceUID || pvc.Spec.VolumeName == "" {
		return "", sandbox.Pin{}, fmt.Errorf("%w: pvc %q has uid %q and volume %q, want %q and a volume", ErrExistingMismatch, sourcePVC, pvc.UID, pvc.Spec.VolumeName, sourceUID)
	}
	pv, err := c.kubeClient.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if err != nil {
		return "", sandbox.Pin{}, fmt.Errorf("sandbox: get pv %q: %w", pvc.Spec.VolumeName, err)
	}
	if pv.Spec.CSI == nil {
		return "", sandbox.Pin{}, fmt.Errorf("sandbox: pv %q is not a CSI volume", pv.Name)
	}
	sourceDisk := pv.Spec.CSI.VolumeHandle
	if _, err := c.fillRestoreFromClass(ctx, compute, ColdRestoreSpec{BoxID: boxID, StorageClass: ptr.Deref(pvc.Spec.StorageClassName, "")}); err != nil {
		return "", sandbox.Pin{}, err
	}
	ref, err = coldObjectName(boxID, tokenSnapshotID(token))
	if err != nil {
		return "", sandbox.Pin{}, err
	}
	if _, err = compute.GetSnapshot(ctx, ref); errors.Is(err, ErrComputeNotFound) {
		err = insertSnapshot(ctx, compute, ref, sourceDisk, c.ComputeRegion, labels, deadline)
	}
	if err != nil {
		return "", sandbox.Pin{}, fmt.Errorf("sandbox: snapshot %q: %w", ref, err)
	}
	snap, err := waitCompute(ctx, "sandbox.snapshot.wait_ready", time.Until(deadline), ErrSnapshotNotReady, ref, func() (string, ComputeSnapshot, error) {
		s, err := compute.GetSnapshot(ctx, ref)
		return s.Status, s, err
	})
	if err != nil {
		return "", sandbox.Pin{}, err
	}
	if snap.SourceDisk != sourceDisk {
		return "", sandbox.Pin{}, fmt.Errorf("%w: snapshot %q has source %q, want %q", ErrExistingMismatch, ref, snap.SourceDisk, sourceDisk)
	}
	pvc, err = pvcClient.Get(ctx, sourcePVC, metav1.GetOptions{})
	if err != nil {
		return "", sandbox.Pin{}, fmt.Errorf("sandbox: get pvc %q: %w", sourcePVC, err)
	}
	if pvc.UID != sourceUID || pvc.DeletionTimestamp != nil {
		return "", sandbox.Pin{}, fmt.Errorf("%w: pvc %q is terminating or replaced (uid %q, want %q)", ErrExistingMismatch, sourcePVC, pvc.UID, sourceUID)
	}
	if version != "" && pvc.ResourceVersion != version {
		return "", sandbox.Pin{}, fmt.Errorf("%w: pvc %q changed during the snapshot (version %q, want %q)", ErrExistingMismatch, sourcePVC, pvc.ResourceVersion, version)
	}
	return ref, c.diskPin(sourcePVC, snapshotPinPrefix+string(pvc.UID)+"/"+pvc.ResourceVersion), nil
}

func insertSnapshot(ctx context.Context, compute ComputeClient, ref, sourceDisk, location string, labels map[string]string, deadline time.Time) error {
	op, err := compute.InsertSnapshot(ctx, ref, sourceDisk, location, labels)
	if err != nil {
		return err
	}
	return coldStep(ctx, "sandbox.snapshot.insert_wait", func(ctx context.Context) error {
		opCtx, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		err := compute.WaitOperation(opCtx, op)
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return fmt.Errorf("%w: %q", ErrSnapshotNotReady, ref)
		}
		return err
	})
}

// Expiry returns notReady, not a derived-context error, so callers can tell
// it from their own cancellation.
func waitCompute[T any](ctx context.Context, spanName string, timeout time.Duration, notReady error, name string, get func() (string, T, error)) (T, error) {
	ctx, span := tracer.Start(ctx, spanName)
	defer span.End()
	obj, err := pollCompute(ctx, span, timeout, notReady, name, get)
	redact.RecordSpanError(span, err)
	return obj, err
}

func pollCompute[T any](ctx context.Context, span trace.Span, timeout time.Duration, notReady error, name string, get func() (string, T, error)) (T, error) {
	var zero T
	deadline := time.Now().Add(timeout)
	delay := coldPollInitial
	for polls := 1; ; polls++ {
		if !time.Now().Before(deadline) {
			return zero, fmt.Errorf("%w: %q", notReady, name)
		}
		status, obj, err := get()
		span.AddEvent("sandbox.compute_poll", trace.WithAttributes(attribute.Int("poll", polls), attribute.String("status", status)))
		if err != nil {
			return zero, fmt.Errorf("sandbox: get %q: %w", name, err)
		}
		switch status {
		case computeStatusReady:
			return obj, nil
		case computeStatusFailed, computeStatusDeleting:
			return zero, fmt.Errorf("sandbox: %q is %s", name, status)
		}
		if err := coldPollSleep(ctx, min(delay, time.Until(deadline))); err != nil {
			return zero, err
		}
		delay = min(delay*2, coldPollMax)
	}
}

func coldPollSleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func coldStep(ctx context.Context, name string, fn func(context.Context) error) error {
	ctx, span := tracer.Start(ctx, name)
	defer span.End()
	err := fn(ctx)
	redact.RecordSpanError(span, err)
	return err
}

// SnapshotBytes returns the stored size of the global snapshot name.
func (c *Client) SnapshotBytes(ctx context.Context, name string) (int64, error) {
	compute, err := c.computeClient()
	if err != nil {
		return 0, err
	}
	snap, err := compute.GetSnapshot(ctx, name)
	if err != nil {
		return 0, fmt.Errorf("sandbox: get snapshot %q: %w", name, err)
	}
	return snap.StorageBytes, nil
}

// DiskUID returns the UID of the PVC that names a box disk.
func (c *Client) DiskUID(ctx context.Context, pvcName string) (types.UID, error) {
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, pvcName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("sandbox: get pvc %q: %w", pvcName, err)
	}
	return pvc.UID, nil
}

// DiskBox returns the owner, UID, and resourceVersion of the PVC pvcName.
// A missing PVC returns the not-found error.
func (c *Client) DiskBox(ctx context.Context, pvcName string) (boxID string, uid types.UID, version string, err error) {
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, pvcName, metav1.GetOptions{})
	if err != nil {
		return "", "", "", fmt.Errorf("sandbox: get pvc %q: %w", pvcName, err)
	}
	if id := pvc.Labels[c.labels.BoxIDLabel]; pvc.Labels[c.labels.AdoptedLabel] == "true" && id != "" {
		return id, pvc.UID, pvc.ResourceVersion, nil
	}
	if id, ierr := c.boxIDFromSandboxName(pvcName); ierr == nil {
		return id, pvc.UID, pvc.ResourceVersion, nil
	}
	if claim := anchorOf(pvc).claim; claim != "" {
		if id, ierr := c.boxIDFromSandboxName(claim); ierr == nil {
			return id, pvc.UID, pvc.ResourceVersion, nil
		}
	}
	return "", "", "", fmt.Errorf("sandbox: pvc %q belongs to no box", pvcName)
}

// SnapshotsConfigured reports whether the Compute Engine client is set.
func (c *Client) SnapshotsConfigured() bool { return c.Compute != nil }

// DiskTerminating reports whether the PVC that names a box disk has a deletion
// timestamp. An absent PVC returns the not-found error.
func (c *Client) DiskTerminating(ctx context.Context, pvcName string) (bool, error) {
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, pvcName, metav1.GetOptions{})
	if err != nil {
		return false, fmt.Errorf("sandbox: get pvc %q: %w", pvcName, err)
	}
	return pvc.DeletionTimestamp != nil, nil
}

// ListColdSnapshots lists the global snapshots with the cold prefix.
func (c *Client) ListColdSnapshots(ctx context.Context) ([]ColdSnapshot, error) {
	compute, err := c.computeClient()
	if err != nil {
		return nil, err
	}
	snaps, err := compute.ListSnapshots(ctx, coldPrefix)
	if err != nil {
		return nil, fmt.Errorf("sandbox: list cold snapshots: %w", err)
	}
	pvcs, err := c.pvcsByHandle(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]ColdSnapshot, len(snaps))
	for i, s := range snaps {
		out[i] = ColdSnapshot{Name: s.Name, Created: s.Created, Ready: s.Status == computeStatusReady, Bytes: s.StorageBytes, Source: pvcs[s.SourceDisk], Fence: c.labels.snapshotFence(s.Labels), Site: s.Labels[c.labels.SnapshotSiteLabel]}
	}
	return out, nil
}

func (c *Client) pvcsByHandle(ctx context.Context) (map[string]string, error) {
	pvcs, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list pvcs: %w", err)
	}
	pvs, err := c.kubeClient.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list pvs: %w", err)
	}
	handles := map[string]string{}
	for _, pv := range pvs.Items {
		if pv.Spec.CSI != nil {
			handles[pv.Name] = pv.Spec.CSI.VolumeHandle
		}
	}
	out := map[string]string{}
	for _, pvc := range pvcs.Items {
		if h := handles[pvc.Spec.VolumeName]; h != "" {
			out[h] = pvc.Name
		}
	}
	return out, nil
}

// DeleteColdSnapshot refuses names outside the cold prefix. A missing snapshot is
// success.
func (c *Client) DeleteColdSnapshot(ctx context.Context, name string) error {
	if !strings.HasPrefix(name, coldPrefix) {
		return fmt.Errorf("sandbox: snapshot name %q must start with %q", name, coldPrefix)
	}
	compute, err := c.computeClient()
	if err != nil {
		return err
	}
	if err := compute.DeleteSnapshot(ctx, name); err != nil && !errors.Is(err, ErrComputeNotFound) {
		return fmt.Errorf("sandbox: delete snapshot %q: %w", name, err)
	}
	return nil
}

func (c *Client) coldPVs(ctx context.Context, compute ComputeClient) (map[string][]corev1.PersistentVolume, error) {
	pvs, err := c.kubeClient.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list pvs: %w", err)
	}
	out := map[string][]corev1.PersistentVolume{}
	for _, pv := range pvs.Items {
		if pv.Spec.CSI != nil && pv.Spec.CSI.Driver == compute.CSIDriver() {
			out[pv.Spec.CSI.VolumeHandle] = append(out[pv.Spec.CSI.VolumeHandle], pv)
		}
	}
	return out, nil
}

// anyHeld reports whether a PV is bound, or its claim exists and names the PV:
// a restore retry between creating its claim and the bind. A claim lookup
// error is returned so the caller keeps the disk.
func (c *Client) anyHeld(ctx context.Context, pvs []corev1.PersistentVolume) (bool, error) {
	for _, pv := range pvs {
		if pv.Status.Phase == corev1.VolumeBound {
			return true, nil
		}
		if ref := pv.Spec.ClaimRef; ref != nil {
			pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
			if err != nil && !apierrors.IsNotFound(err) {
				return false, fmt.Errorf("sandbox: get pvc %q for pv %q: %w", ref.Name, pv.Name, err)
			}
			if err == nil && pvc.Spec.VolumeName == pv.Name {
				return true, nil
			}
		}
	}
	return false, nil
}

// ListColdDisks lists cold- disks in this region that no held PersistentVolume
// holds: a held volume's claim owns its disk through the Delete reclaim policy. A
// boxID narrows the list to that box.
func (c *Client) ListColdDisks(ctx context.Context, boxID string) ([]ColdDisk, error) {
	compute, err := c.computeClient()
	if err != nil {
		return nil, err
	}
	prefix := coldPrefix
	if boxID != "" {
		prefix += strings.ReplaceAll(boxID, "_", "-") + "-"
	}
	disks, err := compute.ListZoneDisks(ctx, c.computeRegion(), prefix)
	if err != nil {
		return nil, fmt.Errorf("sandbox: list cold disks in %q: %w", c.computeRegion(), err)
	}
	pvs, err := c.coldPVs(ctx, compute)
	if err != nil {
		return nil, err
	}
	var out []ColdDisk
	for _, d := range disks {
		if !strings.HasPrefix(d.Name, prefix) {
			continue
		}
		held, err := c.anyHeld(ctx, pvs[d.Handle])
		if err != nil {
			return nil, err
		}
		if !held {
			out = append(out, ColdDisk{Name: d.Name, Snapshot: d.SourceSnapshot, Created: d.Created})
		}
	}
	return out, nil
}

// DeleteColdDisk deletes a cold disk in this region. It first deletes each unheld
// PersistentVolume of the disk: a restore that failed before its claim bound
// leaves one, and it never reclaims. A held volume returns ErrColdDiskBound and
// keeps the disk. A missing disk is success.
func (c *Client) DeleteColdDisk(ctx context.Context, name string) error {
	return c.deleteColdDisk(ctx, name, nil)
}

// deleteColdDisk is DeleteColdDisk fenced to an observed disk: with a non-nil
// observed, it deletes only if the disk still has that ID and is FAILED, so a
// replacement from another attempt survives. Compute has no conditional delete,
// so the fence narrows the window and does not close it.
func (c *Client) deleteColdDisk(ctx context.Context, name string, observed *ComputeDisk) error {
	if !strings.HasPrefix(name, coldPrefix) {
		return fmt.Errorf("sandbox: disk name %q must start with %q", name, coldPrefix)
	}
	compute, err := c.computeClient()
	if err != nil {
		return err
	}
	disk, err := c.findColdDisk(ctx, compute, name)
	if errors.Is(err, ErrComputeNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("sandbox: get disk %q: %w", name, err)
	}
	if observed != nil && (disk.ID != observed.ID || disk.Status != computeStatusFailed) {
		return fmt.Errorf("%w: disk %q changed since it was read", ErrDiskNotReady, name)
	}
	all, err := c.coldPVs(ctx, compute)
	if err != nil {
		return err
	}
	pvs := all[disk.Handle]
	if held, err := c.anyHeld(ctx, pvs); err != nil {
		return err
	} else if held {
		return fmt.Errorf("%w: disk %q", ErrColdDiskBound, name)
	}
	for _, pv := range pvs {
		fence := metav1.Preconditions{UID: &pv.UID, ResourceVersion: &pv.ResourceVersion}
		err := c.kubeClient.CoreV1().PersistentVolumes().Delete(ctx, pv.Name, metav1.DeleteOptions{Preconditions: &fence})
		if apierrors.IsConflict(err) {
			return fmt.Errorf("%w: pv %q changed since it was read", ErrColdDiskBound, pv.Name)
		}
		if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("sandbox: delete pv %q: %w", pv.Name, err)
		}
	}
	if err := compute.DeleteZoneDisk(ctx, disk.Zone, name); err != nil && !errors.Is(err, ErrComputeNotFound) {
		return fmt.Errorf("sandbox: delete disk %q: %w", name, err)
	}
	return nil
}

// findColdDisk reads the zonal disk of that name in this region. It returns
// ErrComputeNotFound when none exists.
func (c *Client) findColdDisk(ctx context.Context, compute ComputeClient, name string) (ComputeDisk, error) {
	zonal, err := compute.ListZoneDisks(ctx, c.computeRegion(), name)
	if err != nil {
		return ComputeDisk{}, err
	}
	for _, d := range zonal {
		if d.Name == name {
			return d, nil
		}
	}
	return ComputeDisk{}, ErrComputeNotFound
}

// Compute Engine label values are lowercase letters, digits, underscores and
// hyphens, up to 63 characters.
var gceLabelValue = regexp.MustCompile(`^[a-z0-9_-]{1,63}$`)

// SnapshotToken is the token as a snapshot label records it: the token itself
// when a label can hold it, else a hash of it.
func SnapshotToken(token string) string {
	if token == "" || gceLabelValue.MatchString(token) {
		return token
	}
	sum := sha256.Sum256([]byte(token))
	return "sha-" + hex.EncodeToString(sum[:20])
}

// snapshotLabels stamps the fence and the site of this client; the project
// shares its snapshots between the regions.
func (c *Client) snapshotLabels(f sandbox.Fence) map[string]string {
	labels := map[string]string{}
	if gceLabelValue.MatchString(c.Region) {
		labels[c.labels.SnapshotSiteLabel] = c.Region
	}
	if f.Token != "" {
		labels[c.labels.SnapshotTokenLabel] = SnapshotToken(f.Token)
	}
	if f.Epoch > 0 {
		labels[c.labels.SnapshotEpochLabel] = strconv.FormatUint(f.Epoch, 10)
	}
	return labels
}

func (k LabelKeys) snapshotFence(labels map[string]string) sandbox.Fence {
	return sandbox.Fence{Epoch: uint64(parseClaimEpoch(labels[k.SnapshotEpochLabel])), Token: labels[k.SnapshotTokenLabel]}
}

// ColdSnapshotFence returns the fence and the site that stamped the snapshot
// name. An unstamped snapshot has the zero fence and no site. A missing
// snapshot returns ErrComputeNotFound.
func (c *Client) ColdSnapshotFence(ctx context.Context, name string) (sandbox.Fence, string, error) {
	compute, err := c.computeClient()
	if err != nil {
		return sandbox.Fence{}, "", err
	}
	snap, err := compute.GetSnapshot(ctx, name)
	if err != nil {
		return sandbox.Fence{}, "", fmt.Errorf("sandbox: get snapshot %q: %w", name, err)
	}
	return c.labels.snapshotFence(snap.Labels), snap.Labels[c.labels.SnapshotSiteLabel], nil
}
