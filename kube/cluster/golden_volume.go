package cluster

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/vocab"
)

const (
	goldenSnapshotOwnerLabelValue = "true"
)

// GoldenSnapshotStatus is one VolumeSnapshot's live status. ReadyToUse,
// Errored and RestoreSizeBytes mean nothing when Exists is false.
type GoldenSnapshotStatus struct {
	// Exists is false when the VolumeSnapshot is pruned or never created.
	Exists bool
	// ReadyToUse mirrors status.readyToUse; false, including not yet reported,
	// means not ready.
	ReadyToUse bool
	// Errored is not terminal: the snapshotter clears status.error on the next
	// good reconcile. The caller decides when an error is permanent.
	Errored bool
	// ErrorMessage is status.error.message; empty when Errored is false.
	ErrorMessage string
	// ErrorTime is zero when the driver omitted it or it is not RFC 3339.
	ErrorTime time.Time
	// RestoreSizeBytes mirrors status.restoreSize, the minimum size of a PVC
	// that restores from this snapshot. Zero until the driver reports it.
	RestoreSizeBytes int64
}

// buildVolumeSnapshot builds the VolumeSnapshot that EnsureGoldenSnapshot creates
// from sourcePVC. boxImage may be empty; ListGoldenSnapshots then reads it back
// empty.
func (k LabelKeys) buildVolumeSnapshot(name, namespace, sourcePVC, repo, arch, region, boxImage, snapshotClassName string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": volumeSnapshotGVR.GroupVersion().String(),
		"kind":       "VolumeSnapshot",
		"metadata": map[string]interface{}{
			"name":      name,
			"namespace": namespace,
			"labels":    map[string]interface{}{k.GoldenSnapshotOwnerLabelKey: goldenSnapshotOwnerLabelValue},
			"annotations": map[string]interface{}{
				k.GoldenSnapshotRepoAnnotationKey:     repo,
				k.GoldenSnapshotArchAnnotationKey:     arch,
				k.GoldenSnapshotRegionAnnotationKey:   region,
				k.GoldenSnapshotBoxImageAnnotationKey: boxImage,
			},
		},
		"spec": map[string]interface{}{
			"volumeSnapshotClassName": snapshotClassName,
			"source": map[string]interface{}{
				"persistentVolumeClaimName": sourcePVC,
			},
		},
	}}
}

// EnsureGoldenSnapshot creates a VolumeSnapshot from sourcePVC. AlreadyExists is
// success and nothing is updated, because spec.source is immutable. Creation is
// fire-and-forget; read the status with GoldenSnapshotStatus.
func (c *Client) EnsureGoldenSnapshot(ctx context.Context, name, sourcePVC, repo, arch, region, boxImage, snapshotClassName string) error {
	if name == "" || sourcePVC == "" || snapshotClassName == "" {
		return fmt.Errorf("sandbox: ensure golden snapshot: name, sourcePVC, and snapshotClassName are all required")
	}
	obj := c.labels.buildVolumeSnapshot(name, c.namespace, sourcePVC, repo, arch, region, boxImage, snapshotClassName)
	client := c.dynamicClient.Resource(volumeSnapshotGVR).Namespace(c.namespace)
	if _, err := client.Create(ctx, obj, metav1.CreateOptions{}); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return fmt.Errorf("sandbox: create golden snapshot %q: %w", name, err)
	}
	return nil
}

// GoldenSnapshotStatus reads name's live VolumeSnapshot status. A missing
// snapshot returns Exists=false and no error, so the caller treats absent and not
// ready alike. Only a real API failure returns an error.
func (c *Client) GoldenSnapshotStatus(ctx context.Context, name string) (GoldenSnapshotStatus, error) {
	client := c.dynamicClient.Resource(volumeSnapshotGVR).Namespace(c.namespace)
	obj, err := client.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return GoldenSnapshotStatus{}, nil
		}
		return GoldenSnapshotStatus{}, fmt.Errorf("sandbox: get golden snapshot %q: %w", name, err)
	}

	ready, _, err := unstructured.NestedBool(obj.Object, "status", "readyToUse")
	if err != nil {
		return GoldenSnapshotStatus{}, fmt.Errorf("sandbox: get golden snapshot %q: status.readyToUse has an unexpected shape: %w", name, err)
	}
	errMap, errored, err := unstructured.NestedMap(obj.Object, "status", "error")
	if err != nil {
		return GoldenSnapshotStatus{}, fmt.Errorf("sandbox: get golden snapshot %q: status.error has an unexpected shape: %w", name, err)
	}
	var errMessage string
	var errTime time.Time
	if errored {
		if msg, found, _ := unstructured.NestedString(errMap, "message"); found {
			errMessage = msg
		}
		if ts, found, _ := unstructured.NestedString(errMap, "time"); found {
			if parsed, err := time.Parse(time.RFC3339Nano, ts); err == nil {
				errTime = parsed
			}
		}
	}
	// restoreSize is a Quantity string, not a JSON number.
	restoreSizeStr, found, _ := unstructured.NestedString(obj.Object, "status", "restoreSize")
	var restoreSizeBytes int64
	if found {
		if qty, err := resource.ParseQuantity(restoreSizeStr); err == nil {
			restoreSizeBytes = qty.Value()
		}
	}
	return GoldenSnapshotStatus{Exists: true, ReadyToUse: ready, Errored: errored, ErrorMessage: errMessage, ErrorTime: errTime, RestoreSizeBytes: restoreSizeBytes}, nil
}

// DeleteGoldenSnapshot deletes name's VolumeSnapshot. An absent one is success.
func (c *Client) DeleteGoldenSnapshot(ctx context.Context, name string) error {
	client := c.dynamicClient.Resource(volumeSnapshotGVR).Namespace(c.namespace)
	if err := client.Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("sandbox: delete golden snapshot %q: %w", name, err)
	}
	return nil
}

// GoldenSnapshotInfo is one VolumeSnapshot's listing entry, for the sweep that
// finds a failed generation nothing else names.
type GoldenSnapshotInfo struct {
	Name       string
	ReadyToUse bool
	// Errored mirrors status.error being set; ReadyToUse false and Errored false
	// means still in progress.
	Errored   bool
	CreatedAt time.Time
	// Repo, Arch, Region and BoxImage mirror the stamped annotations and are empty
	// when one is absent. The sweep treats all four present as the one stamped
	// signal, never a partial match.
	Repo     string
	Arch     string
	Region   string
	BoxImage string
}

// ListGoldenSnapshots lists every VolumeSnapshot that the seeder owns, across every
// repo and architecture.
func (c *Client) ListGoldenSnapshots(ctx context.Context) ([]GoldenSnapshotInfo, error) {
	client := c.dynamicClient.Resource(volumeSnapshotGVR).Namespace(c.namespace)
	list, err := client.List(ctx, metav1.ListOptions{LabelSelector: c.labels.GoldenSnapshotOwnerLabelKey + "=" + goldenSnapshotOwnerLabelValue})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list golden snapshots: %w", err)
	}
	infos := make([]GoldenSnapshotInfo, 0, len(list.Items))
	for _, obj := range list.Items {
		name := obj.GetName()
		ready, _, err := unstructured.NestedBool(obj.Object, "status", "readyToUse")
		if err != nil {
			// Skip, never read as not ready: the sweep could reap a snapshot
			// that nothing proved unusable.
			slog.Default().Error("sandbox: list golden snapshots: status.readyToUse has an unexpected shape, skipping this object", "snapshot_name", name, "error", err.Error())
			continue
		}
		_, errored, err := unstructured.NestedMap(obj.Object, "status", "error")
		if err != nil {
			slog.Default().Error("sandbox: list golden snapshots: status.error has an unexpected shape, skipping this object", "snapshot_name", name, "error", err.Error())
			continue
		}
		annotations := obj.GetAnnotations()
		infos = append(infos, GoldenSnapshotInfo{
			Name:       name,
			ReadyToUse: ready,
			Errored:    errored,
			CreatedAt:  obj.GetCreationTimestamp().Time,
			Repo:       annotations[c.labels.GoldenSnapshotRepoAnnotationKey],
			Arch:       annotations[c.labels.GoldenSnapshotArchAnnotationKey],
			Region:     annotations[c.labels.GoldenSnapshotRegionAnnotationKey],
			BoxImage:   annotations[c.labels.GoldenSnapshotBoxImageAnnotationKey],
		})
	}
	return infos, nil
}

// goldenDataSourceAPIGroup is the API group a PVC dataSource must carry to
// reference a VolumeSnapshot, and it is required. A nil APIGroup names the core
// group; the API server then accepts the Create, drops spec.dataSource silently,
// and yields an empty disk while every other signal reports success.
var goldenDataSourceAPIGroup = volumeSnapshotGVR.Group

// ErrGoldenDataSourceNotPersisted means the PVC carries no VolumeSnapshot
// dataSource, so no restore happened. A different snapshot is
// ErrGoldenSnapshotGenerationMismatch, not this: a restore did happen.
var ErrGoldenDataSourceNotPersisted = vocab.ErrGoldenDataSourceNotPersisted

// ErrGoldenSnapshotGenerationMismatch is benign: a real restore happened from
// another generation, for example when a retry races a newer snapshot.
// Keep it apart from ErrGoldenDataSourceNotPersisted.
var ErrGoldenSnapshotGenerationMismatch = vocab.ErrGoldenSnapshotGenerationMismatch

// goldenDataSourceRef builds the Spec.DataSource reference, always with APIGroup
// set.
func goldenDataSourceRef(snapshotName string) *corev1.TypedLocalObjectReference {
	return &corev1.TypedLocalObjectReference{
		APIGroup: &goldenDataSourceAPIGroup,
		Kind:     "VolumeSnapshot",
		Name:     snapshotName,
	}
}

// goldenDataSourceSnapshotName checks both DataSource and DataSourceRef and
// returns the name even when it differs from the expected one, so the caller can
// tell a mismatch from a missing restore. The pvc must be read back from the
// server, never the object just submitted.
func goldenDataSourceSnapshotName(pvc *corev1.PersistentVolumeClaim) (name string, ok bool) {
	if ref := pvc.Spec.DataSource; ref != nil &&
		ref.Kind == "VolumeSnapshot" &&
		ref.APIGroup != nil && *ref.APIGroup == goldenDataSourceAPIGroup {
		return ref.Name, true
	}
	if ref := pvc.Spec.DataSourceRef; ref != nil &&
		ref.Kind == "VolumeSnapshot" &&
		ref.APIGroup != nil && *ref.APIGroup == goldenDataSourceAPIGroup {
		return ref.Name, true
	}
	return "", false
}

// buildGoldenPVC is buildPVC plus Spec.DataSource. It sets no outcome annotation:
// only a read-back dataSource proves the restore.
func buildGoldenPVC(name, namespace, storageClass string, sizeGiB int, snapshotName string) *corev1.PersistentVolumeClaim {
	pvc := buildPVC(name, namespace, storageClass, sizeGiB)
	pvc.Spec.DataSource = goldenDataSourceRef(snapshotName)
	return pvc
}

// EnsureDiskFromSnapshot creates the PVC for a box's disk from snapshotName. It
// runs once at box creation and has no confirm-only mode. AlreadyExists is not
// enough for idempotency: a plain PVC with the same name and size lacks the
// dataSource. A smaller existing PVC returns ErrDiskTooSmall. The caller must
// first confirm the snapshot is ready and large enough. Nil means the dataSource
// is confirmed and "used" is stamped.
func (c *Client) EnsureDiskFromSnapshot(ctx context.Context, name string, sizeGiB int, snapshotName, storageClassOverride string, f sandbox.Fence) (string, error) {
	if sizeGiB <= 0 {
		return "", fmt.Errorf("sandbox: ensure disk %q from snapshot %q: sizeGiB must be > 0", name, snapshotName)
	}
	pvcClient := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)

	pvc := buildGoldenPVC(name, c.namespace, c.diskStorageClass(storageClassOverride), sizeGiB, snapshotName)
	c.labels.stampDisk(pvc, f)
	created, err := pvcClient.Create(ctx, pvc, metav1.CreateOptions{})
	if err == nil {
		// created is the persisted object; the submitted one proves nothing.
		return name, c.confirmGoldenDataSource(ctx, name, snapshotName, created)
	}
	if !apierrors.IsAlreadyExists(err) {
		return "", fmt.Errorf("sandbox: create golden pvc %q: %w", name, err)
	}

	existing, getErr := pvcClient.Get(ctx, name, metav1.GetOptions{})
	if getErr != nil {
		return "", fmt.Errorf("sandbox: get existing golden pvc %q: %w", name, getErr)
	}
	haveGiB := existing.Spec.Resources.Requests.Storage().Value() / (1024 * 1024 * 1024)
	if haveGiB < int64(sizeGiB) {
		return "", diskTooSmallError(name, int64(sizeGiB), haveGiB)
	}
	if err := c.labels.raiseDiskFence(ctx, pvcClient, existing, f); err != nil {
		return "", err
	}
	return name, c.confirmGoldenDataSource(ctx, name, snapshotName, existing)
}

// confirmGoldenDataSource stamps "used" only on an exact match. The stamp
// tolerates no NotFound, because a verified restore that cannot carry its
// annotation must fall back, not report success.
func (c *Client) confirmGoldenDataSource(ctx context.Context, name, snapshotName string, pvc *corev1.PersistentVolumeClaim) error {
	gotName, ok := goldenDataSourceSnapshotName(pvc)
	switch {
	case !ok:
		return fmt.Errorf("%w: pvc %q, expected snapshot %q", ErrGoldenDataSourceNotPersisted, name, snapshotName)
	case gotName != snapshotName:
		return fmt.Errorf("%w: pvc %q restored from snapshot %q, expected %q", ErrGoldenSnapshotGenerationMismatch, name, gotName, snapshotName)
	}
	if err := c.rawAnnotateGoldenVolumeOutcome(ctx, name, "used"); err != nil {
		return fmt.Errorf("sandbox: stamp golden-volume=used on pvc %q after confirming its dataSource: %w", name, err)
	}
	return nil
}

// rawAnnotateGoldenVolumeOutcome applies no NotFound tolerance; callers differ.
func (c *Client) rawAnnotateGoldenVolumeOutcome(ctx context.Context, name, outcome string) error {
	pvcClient := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	patch := []byte(fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`, c.labels.GoldenVolumeOutcomeAnnotationKey, outcome))
	_, err := pvcClient.Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
	return err
}

// AnnotateDiskGoldenVolumeOutcome records a "fallback:..." decision. It
// tolerates NotFound: a concurrent delete leaves nothing to annotate.
func (c *Client) AnnotateDiskGoldenVolumeOutcome(ctx context.Context, name, outcome string) error {
	if err := c.rawAnnotateGoldenVolumeOutcome(ctx, name, outcome); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("sandbox: annotate golden volume outcome on pvc %q: %w", name, err)
	}
	return nil
}

// IsGoldenSnapshotName reports whether name is a golden VolumeSnapshot.
func IsGoldenSnapshotName(name string) bool {
	return strings.HasPrefix(name, sandbox.GoldenSnapshotPrefix)
}

// GoldenSnapshotBytes returns the restore size of a golden VolumeSnapshot, rounded up to whole GiB so a disk never requests less than the snapshot needs. A snapshot that is missing or not ready to use fails sandbox.ErrSnapshotNotReady.
func (c *Client) GoldenSnapshotBytes(ctx context.Context, name string) (int64, error) {
	st, err := c.GoldenSnapshotStatus(ctx, name)
	if err != nil {
		return 0, err
	}
	if !st.Exists || !st.ReadyToUse {
		return 0, fmt.Errorf("%w: %s", sandbox.ErrSnapshotNotReady, name)
	}
	const gib = int64(1) << 30
	return (st.RestoreSizeBytes + gib - 1) / gib * gib, nil
}
