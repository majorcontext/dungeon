package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"

	"github.com/majorcontext/dungeon/sandbox"
)

func TestBuildGoldenPVC_SetsDataSourceWithAPIGroup(t *testing.T) {
	pvc := buildGoldenPVC("box1", testNamespace, "", 20, "golden-web-gen2")

	if pvc.Spec.DataSource == nil {
		t.Fatalf("Spec.DataSource is nil, want a VolumeSnapshot reference")
	}
	if pvc.Spec.DataSource.Kind != "VolumeSnapshot" || pvc.Spec.DataSource.Name != "golden-web-gen2" {
		t.Errorf("Spec.DataSource = %+v, want Kind=VolumeSnapshot Name=golden-web-gen2", pvc.Spec.DataSource)
	}
	if pvc.Spec.DataSource.APIGroup == nil || *pvc.Spec.DataSource.APIGroup != "snapshot.storage.k8s.io" {
		t.Errorf("Spec.DataSource.APIGroup = %v, want snapshot.storage.k8s.io -- a nil/empty APIGroup here is exactly the bug that silently dropped spec.dataSource on the live cluster", pvc.Spec.DataSource.APIGroup)
	}
	if len(pvc.Annotations) != 0 {
		t.Errorf("Annotations = %v, want none -- the \"used\" annotation must only be stamped after a read-back confirms the dataSource actually persisted", pvc.Annotations)
	}
	got := pvc.Spec.Resources.Requests.Storage()
	if got == nil || got.Value() != 20*1024*1024*1024 {
		t.Errorf("storage request = %v, want 20Gi", got)
	}
}

func TestBuildPVC_NoDataSourceByDefault(t *testing.T) {
	pvc := buildPVC("box1", testNamespace, "", 20)
	if pvc.Spec.DataSource != nil {
		t.Errorf("Spec.DataSource = %+v, want nil for a plain disk", pvc.Spec.DataSource)
	}
	if len(pvc.Annotations) != 0 {
		t.Errorf("Annotations = %v, want none for a plain disk", pvc.Annotations)
	}
}

func TestEnsureDiskFromSnapshot_CreatesPVCWithDataSource(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)

	ref, err := c.EnsureDiskFromSnapshot(context.Background(), "box1", 20, "golden-web-gen2", "", testFence())
	if err != nil {
		t.Fatalf("EnsureDiskFromSnapshot: %v", err)
	}
	if ref != "box1" {
		t.Errorf("diskRef = %q, want box1", ref)
	}

	pvc, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "box1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get created pvc: %v", err)
	}
	if pvc.Spec.DataSource == nil || pvc.Spec.DataSource.Name != "golden-web-gen2" {
		t.Errorf("created pvc DataSource = %+v, want golden-web-gen2", pvc.Spec.DataSource)
	}
	if pvc.Annotations[testLabels().GoldenVolumeOutcomeAnnotationKey] != "used" {
		t.Errorf("created pvc annotation = %q, want used", pvc.Annotations[testLabels().GoldenVolumeOutcomeAnnotationKey])
	}
}

func TestEnsureDiskFromSnapshot_RejectsNonPositiveSize(t *testing.T) {
	c, _, _ := newTestClient(t, nil, nil)
	if _, err := c.EnsureDiskFromSnapshot(context.Background(), "box1", 0, "golden-web-gen2", "", testFence()); err == nil {
		t.Fatalf("EnsureDiskFromSnapshot with sizeGiB=0: want error, got nil")
	}
}

func TestEnsureDiskFromSnapshot_ExistingSmallerReturnsTooSmall(t *testing.T) {
	existing := buildPVC("box1", testNamespace, "", 10)
	c, _, _ := newTestClient(t, nil, []runtime.Object{existing})
	if _, err := c.EnsureDiskFromSnapshot(context.Background(), "box1", 20, "golden-web-gen2", "", testFence()); err == nil {
		t.Fatalf("EnsureDiskFromSnapshot against a smaller existing pvc: want error, got nil")
	}
}

func TestEnsureDiskFromSnapshot_ExistingPlainPVCReturnsNotPersisted(t *testing.T) {
	existing := buildPVC("box1", testNamespace, "", 20) // plain: no DataSource at all.
	c, _, kube := newTestClient(t, nil, []runtime.Object{existing})

	_, err := c.EnsureDiskFromSnapshot(context.Background(), "box1", 20, "golden-web-gen2", "", testFence())
	if err == nil {
		t.Fatalf("EnsureDiskFromSnapshot against an existing plain pvc: want ErrGoldenDataSourceNotPersisted, got nil")
	}
	if !errors.Is(err, ErrGoldenDataSourceNotPersisted) {
		t.Errorf("err = %v, want errors.Is(err, ErrGoldenDataSourceNotPersisted)", err)
	}

	pvc, getErr := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "box1", metav1.GetOptions{})
	if getErr != nil {
		t.Fatalf("get pvc: %v", getErr)
	}
	if got := pvc.Annotations[testLabels().GoldenVolumeOutcomeAnnotationKey]; got != "" {
		t.Errorf("annotation = %q, want empty -- EnsureDiskFromSnapshot must never stamp \"used\" onto a PVC it could not confirm was restored", got)
	}
}

func TestEnsureDiskFromSnapshot_MismatchedExistingDataSourceReturnsGenerationMismatch(t *testing.T) {
	existing := buildGoldenPVC("box1", testNamespace, "", 20, "golden-web-gen1")
	c, _, kube := newTestClient(t, nil, []runtime.Object{existing})

	_, err := c.EnsureDiskFromSnapshot(context.Background(), "box1", 20, "golden-web-gen2", "", testFence())
	if !errors.Is(err, ErrGoldenSnapshotGenerationMismatch) {
		t.Errorf("err = %v, want errors.Is(err, ErrGoldenSnapshotGenerationMismatch)", err)
	}
	if errors.Is(err, ErrGoldenDataSourceNotPersisted) {
		t.Errorf("err = %v, must NOT also satisfy errors.Is(err, ErrGoldenDataSourceNotPersisted) -- a real restore happened, from a different generation, which is a distinct bucket from \"nothing was restored\"", err)
	}

	pvc, getErr := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "box1", metav1.GetOptions{})
	if getErr != nil {
		t.Fatalf("get pvc: %v", getErr)
	}
	if got := pvc.Annotations[testLabels().GoldenVolumeOutcomeAnnotationKey]; got != "" {
		t.Errorf("annotation = %q, want empty -- a generation mismatch must not be stamped \"used\" by this function; internal/server/example_create.go stamps its own fallback:snapshot_mismatch reason", got)
	}
}

func TestEnsureDiskFromSnapshot_CreateSilentlyStripped_TrustsPersistedNotSubmitted(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)

	kube.PrependReactor("create", "persistentvolumeclaims", func(action ktesting.Action) (bool, runtime.Object, error) {
		createAction := action.(ktesting.CreateAction)
		submitted := createAction.GetObject().(*corev1.PersistentVolumeClaim)
		if submitted.Spec.DataSource == nil {
			t.Fatalf("reactor observed a Create with no DataSource submitted -- test setup is wrong, this reactor exists to strip a REAL submitted dataSource")
		}
		persisted := submitted.DeepCopy()
		persisted.Spec.DataSource = nil
		persisted.Spec.DataSourceRef = nil
		if err := kube.Tracker().Create(action.GetResource(), persisted, action.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, persisted, nil // handled=true: skip the default reactor, which would otherwise store the UNSTRIPPED submitted object.
	})

	_, err := c.EnsureDiskFromSnapshot(context.Background(), "box1", 20, "golden-web-gen2", "", testFence())
	if !errors.Is(err, ErrGoldenDataSourceNotPersisted) {
		t.Errorf("err = %v, want errors.Is(err, ErrGoldenDataSourceNotPersisted)", err)
	}

	pvc, getErr := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.Background(), "box1", metav1.GetOptions{})
	if getErr != nil {
		t.Fatalf("get pvc: %v", getErr)
	}
	if got := pvc.Annotations[testLabels().GoldenVolumeOutcomeAnnotationKey]; got != "" {
		t.Errorf("annotation = %q, want empty -- must never stamp \"used\" onto a PVC whose persisted spec (not the submitted request) has no dataSource", got)
	}
}

func TestEnsureDiskFromSnapshot_AnnotatePatchNotFound_DoesNotReportSuccess(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)

	kube.PrependReactor("patch", "persistentvolumeclaims", func(action ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewNotFound(corev1.Resource("persistentvolumeclaims"), "box1")
	})

	_, err := c.EnsureDiskFromSnapshot(context.Background(), "box1", 20, "golden-web-gen2", "", testFence())
	if err == nil {
		t.Fatalf("EnsureDiskFromSnapshot: want a non-nil error when the confirming annotate PATCH fails with NotFound, got nil (success)")
	}
	if errors.Is(err, ErrGoldenDataSourceNotPersisted) || errors.Is(err, ErrGoldenSnapshotGenerationMismatch) {
		t.Errorf("err = %v, must NOT be ErrGoldenDataSourceNotPersisted/ErrGoldenSnapshotGenerationMismatch -- the dataSource itself matched fine; this is an annotate-patch failure, a distinct (generic-fallback) shape", err)
	}
}

func TestGoldenSnapshotStatus_MissingReturnsNotExists(t *testing.T) {
	c, _, _ := newTestClient(t, nil, nil)
	status, err := c.GoldenSnapshotStatus(context.Background(), "golden-web-gen2")
	if err != nil {
		t.Fatalf("GoldenSnapshotStatus: %v", err)
	}
	if status.Exists {
		t.Errorf("Exists = true for a snapshot that was never created")
	}
}

func TestGoldenSnapshotStatus_ReadsReadyAndRestoreSize(t *testing.T) {
	obj := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": volumeSnapshotGVR.GroupVersion().String(),
		"kind":       "VolumeSnapshot",
		"metadata":   map[string]interface{}{"name": "golden-web-gen2", "namespace": testNamespace},
		"status": map[string]interface{}{
			"readyToUse":   true,
			"restoreSize":  "21474836480", // 20Gi, as the CSI driver reports it: a string.
			"creationTime": "2026-08-16T00:00:00Z",
		},
	}}
	c, _, _ := newTestClient(t, []runtime.Object{obj}, nil)

	status, err := c.GoldenSnapshotStatus(context.Background(), "golden-web-gen2")
	if err != nil {
		t.Fatalf("GoldenSnapshotStatus: %v", err)
	}
	if !status.Exists || !status.ReadyToUse {
		t.Fatalf("status = %+v, want Exists=true ReadyToUse=true", status)
	}
	if status.RestoreSizeBytes != 21474836480 {
		t.Errorf("RestoreSizeBytes = %d, want 21474836480 (20Gi)", status.RestoreSizeBytes)
	}
}

func TestGoldenSnapshotStatus_ReadsErrorMessageAndTime(t *testing.T) {
	obj := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": volumeSnapshotGVR.GroupVersion().String(),
		"kind":       "VolumeSnapshot",
		"metadata":   map[string]interface{}{"name": "golden-web-gen2", "namespace": testNamespace},
		"status": map[string]interface{}{
			"readyToUse": false,
			"error": map[string]interface{}{
				"message": "PersistentVolumeClaim \"bx-seed123\" is not yet bound",
				"time":    "2026-09-06T20:25:28Z",
			},
		},
	}}
	c, _, _ := newTestClient(t, []runtime.Object{obj}, nil)

	status, err := c.GoldenSnapshotStatus(context.Background(), "golden-web-gen2")
	if err != nil {
		t.Fatalf("GoldenSnapshotStatus: %v", err)
	}
	if !status.Errored {
		t.Fatalf("status = %+v, want Errored=true", status)
	}
	wantMessage := `PersistentVolumeClaim "bx-seed123" is not yet bound`
	if status.ErrorMessage != wantMessage {
		t.Errorf("ErrorMessage = %q, want %q", status.ErrorMessage, wantMessage)
	}
	wantTime, err := time.Parse(time.RFC3339, "2026-09-06T20:25:28Z")
	if err != nil {
		t.Fatalf("parse want time: %v", err)
	}
	if !status.ErrorTime.Equal(wantTime) {
		t.Errorf("ErrorTime = %v, want %v", status.ErrorTime, wantTime)
	}
}

func TestGoldenSnapshotStatus_ReadsErrorTime_FractionalSeconds(t *testing.T) {
	tests := []struct {
		name string
		ts   string
	}{
		{name: "whole seconds", ts: "2026-09-06T20:25:28Z"},
		{name: "fractional seconds", ts: "2026-09-06T20:25:28.123456789Z"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			obj := &unstructured.Unstructured{Object: map[string]interface{}{
				"apiVersion": volumeSnapshotGVR.GroupVersion().String(),
				"kind":       "VolumeSnapshot",
				"metadata":   map[string]interface{}{"name": "golden-web-gen2", "namespace": testNamespace},
				"status": map[string]interface{}{
					"readyToUse": false,
					"error": map[string]interface{}{
						"message": "PersistentVolumeClaim \"bx-seed123\" is not yet bound",
						"time":    tt.ts,
					},
				},
			}}
			c, _, _ := newTestClient(t, []runtime.Object{obj}, nil)

			status, err := c.GoldenSnapshotStatus(context.Background(), "golden-web-gen2")
			if err != nil {
				t.Fatalf("GoldenSnapshotStatus: %v", err)
			}
			if !status.Errored {
				t.Fatalf("status = %+v, want Errored=true", status)
			}
			wantTime, err := time.Parse(time.RFC3339Nano, tt.ts)
			if err != nil {
				t.Fatalf("parse want time: %v", err)
			}
			if !status.ErrorTime.Equal(wantTime) {
				t.Errorf("ErrorTime = %v, want %v", status.ErrorTime, wantTime)
			}
		})
	}
}

func TestEnsureGoldenSnapshot_CreatesObject(t *testing.T) {
	c, dyn, _ := newTestClient(t, nil, nil)

	if err := c.EnsureGoldenSnapshot(context.Background(), "golden-web-gen2", "bx-seeder123", "example/frontend", "arm64", "us-central1", "img:digest", "example-golden"); err != nil {
		t.Fatalf("EnsureGoldenSnapshot: %v", err)
	}

	obj, err := dyn.Resource(volumeSnapshotGVR).Namespace(testNamespace).Get(context.Background(), "golden-web-gen2", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get created snapshot: %v", err)
	}
	source, _, _ := unstructured.NestedString(obj.Object, "spec", "source", "persistentVolumeClaimName")
	if source != "bx-seeder123" {
		t.Errorf("spec.source.persistentVolumeClaimName = %q, want bx-seeder123", source)
	}
	class, _, _ := unstructured.NestedString(obj.Object, "spec", "volumeSnapshotClassName")
	if class != "example-golden" {
		t.Errorf("spec.volumeSnapshotClassName = %q, want example-golden", class)
	}
	repo, _, _ := unstructured.NestedString(obj.Object, "metadata", "annotations", testLabels().GoldenSnapshotRepoAnnotationKey)
	if repo != "example/frontend" {
		t.Errorf("repo annotation = %q, want example/frontend", repo)
	}
}

func TestEnsureGoldenSnapshot_StampsArchRegionAndBoxImage(t *testing.T) {
	c, dyn, _ := newTestClient(t, nil, nil)

	if err := c.EnsureGoldenSnapshot(context.Background(), "golden-web-gen2", "bx-seeder123", "example/frontend", "arm64", "us-east4", "us-central1-docker.pkg.dev/proj/repo@sha256:abc", "example-golden"); err != nil {
		t.Fatalf("EnsureGoldenSnapshot: %v", err)
	}

	obj, err := dyn.Resource(volumeSnapshotGVR).Namespace(testNamespace).Get(context.Background(), "golden-web-gen2", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get created snapshot: %v", err)
	}
	arch, _, _ := unstructured.NestedString(obj.Object, "metadata", "annotations", testLabels().GoldenSnapshotArchAnnotationKey)
	if arch != "arm64" {
		t.Errorf("arch annotation = %q, want arm64", arch)
	}
	region, _, _ := unstructured.NestedString(obj.Object, "metadata", "annotations", testLabels().GoldenSnapshotRegionAnnotationKey)
	if region != "us-east4" {
		t.Errorf("region annotation = %q, want us-east4", region)
	}
	boxImage, _, _ := unstructured.NestedString(obj.Object, "metadata", "annotations", testLabels().GoldenSnapshotBoxImageAnnotationKey)
	if boxImage != "us-central1-docker.pkg.dev/proj/repo@sha256:abc" {
		t.Errorf("box image annotation = %q, want us-central1-docker.pkg.dev/proj/repo@sha256:abc", boxImage)
	}
}

func TestEnsureGoldenSnapshot_AlreadyExistsIsIdempotent(t *testing.T) {
	c, _, _ := newTestClient(t, nil, nil)
	ctx := context.Background()
	if err := c.EnsureGoldenSnapshot(ctx, "golden-web-gen2", "bx-seeder123", "example/frontend", "arm64", "us-central1", "img:digest", "example-golden"); err != nil {
		t.Fatalf("first EnsureGoldenSnapshot: %v", err)
	}
	if err := c.EnsureGoldenSnapshot(ctx, "golden-web-gen2", "bx-seeder123", "example/frontend", "arm64", "us-central1", "img:digest", "example-golden"); err != nil {
		t.Fatalf("second EnsureGoldenSnapshot (AlreadyExists): %v", err)
	}
}

func TestDeleteGoldenSnapshot_Idempotent(t *testing.T) {
	c, _, _ := newTestClient(t, nil, nil)
	if err := c.DeleteGoldenSnapshot(context.Background(), "golden-web-never-created"); err != nil {
		t.Fatalf("DeleteGoldenSnapshot on a missing snapshot: %v, want nil", err)
	}
}

func TestListGoldenSnapshots_ReadsReadyErroredAndFiltersByOwnerLabel(t *testing.T) {
	owned := func(name string, status map[string]interface{}) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": volumeSnapshotGVR.GroupVersion().String(),
			"kind":       "VolumeSnapshot",
			"metadata": map[string]interface{}{
				"name":      name,
				"namespace": testNamespace,
				"labels":    map[string]interface{}{testLabels().GoldenSnapshotOwnerLabelKey: goldenSnapshotOwnerLabelValue},
			},
			"status": status,
		}}
	}
	unowned := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": volumeSnapshotGVR.GroupVersion().String(),
		"kind":       "VolumeSnapshot",
		"metadata":   map[string]interface{}{"name": "not-ours", "namespace": testNamespace},
		"status":     map[string]interface{}{"readyToUse": true},
	}}
	ready := owned("golden-web-gen1", map[string]interface{}{"readyToUse": true})
	failed := owned("golden-web-gen2", map[string]interface{}{
		"readyToUse": false,
		"error":      map[string]interface{}{"message": "PersistentVolumeClaim \"bx-x\" is not yet bound"},
	})
	c, _, _ := newTestClient(t, []runtime.Object{ready, failed, unowned}, nil)

	infos, err := c.ListGoldenSnapshots(context.Background())
	if err != nil {
		t.Fatalf("ListGoldenSnapshots: %v", err)
	}
	if len(infos) != 2 {
		t.Fatalf("ListGoldenSnapshots returned %d entries, want 2 (the owner-label filter must exclude %q)", len(infos), "not-ours")
	}

	byName := map[string]GoldenSnapshotInfo{}
	for _, info := range infos {
		byName[info.Name] = info
	}
	if got := byName["golden-web-gen1"]; !got.ReadyToUse || got.Errored {
		t.Errorf("golden-web-gen1 = %+v, want ReadyToUse=true Errored=false", got)
	}
	if got := byName["golden-web-gen2"]; got.ReadyToUse || !got.Errored {
		t.Errorf("golden-web-gen2 = %+v, want ReadyToUse=false Errored=true", got)
	}
}

func TestListGoldenSnapshots_ReadsRepoArchRegionAndBoxImage(t *testing.T) {
	stamped := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": volumeSnapshotGVR.GroupVersion().String(),
		"kind":       "VolumeSnapshot",
		"metadata": map[string]interface{}{
			"name":      "golden-web-stamped",
			"namespace": testNamespace,
			"labels":    map[string]interface{}{testLabels().GoldenSnapshotOwnerLabelKey: goldenSnapshotOwnerLabelValue},
			"annotations": map[string]interface{}{
				testLabels().GoldenSnapshotRepoAnnotationKey:     "example/frontend",
				testLabels().GoldenSnapshotArchAnnotationKey:     "arm64",
				testLabels().GoldenSnapshotRegionAnnotationKey:   "us-east4",
				testLabels().GoldenSnapshotBoxImageAnnotationKey: "img:digest",
			},
		},
		"status": map[string]interface{}{"readyToUse": true},
	}}
	unstamped := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": volumeSnapshotGVR.GroupVersion().String(),
		"kind":       "VolumeSnapshot",
		"metadata": map[string]interface{}{
			"name":      "golden-web-unstamped",
			"namespace": testNamespace,
			"labels":    map[string]interface{}{testLabels().GoldenSnapshotOwnerLabelKey: goldenSnapshotOwnerLabelValue},
		},
		"status": map[string]interface{}{"readyToUse": true},
	}}
	c, _, _ := newTestClient(t, []runtime.Object{stamped, unstamped}, nil)

	infos, err := c.ListGoldenSnapshots(context.Background())
	if err != nil {
		t.Fatalf("ListGoldenSnapshots: %v", err)
	}
	byName := map[string]GoldenSnapshotInfo{}
	for _, info := range infos {
		byName[info.Name] = info
	}

	got := byName["golden-web-stamped"]
	if got.Repo != "example/frontend" || got.Arch != "arm64" || got.Region != "us-east4" || got.BoxImage != "img:digest" {
		t.Errorf("golden-web-stamped = %+v, want Repo=example/frontend Arch=arm64 Region=us-east4 BoxImage=img:digest", got)
	}

	gotUnstamped := byName["golden-web-unstamped"]
	if gotUnstamped.Repo != "" || gotUnstamped.Arch != "" || gotUnstamped.Region != "" || gotUnstamped.BoxImage != "" {
		t.Errorf("golden-web-unstamped = %+v, want every identity field empty", gotUnstamped)
	}
}

func TestListGoldenSnapshots_SkipsAnObjectWithAnUnexpectedStatusShape(t *testing.T) {
	malformed := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": volumeSnapshotGVR.GroupVersion().String(),
		"kind":       "VolumeSnapshot",
		"metadata": map[string]interface{}{
			"name":      "golden-web-malformed",
			"namespace": testNamespace,
			"labels":    map[string]interface{}{testLabels().GoldenSnapshotOwnerLabelKey: goldenSnapshotOwnerLabelValue},
		},
		"status": map[string]interface{}{"readyToUse": "true"},
	}}
	wellFormed := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": volumeSnapshotGVR.GroupVersion().String(),
		"kind":       "VolumeSnapshot",
		"metadata": map[string]interface{}{
			"name":      "golden-web-ok",
			"namespace": testNamespace,
			"labels":    map[string]interface{}{testLabels().GoldenSnapshotOwnerLabelKey: goldenSnapshotOwnerLabelValue},
		},
		"status": map[string]interface{}{"readyToUse": true},
	}}
	c, _, _ := newTestClient(t, []runtime.Object{malformed, wellFormed}, nil)

	infos, err := c.ListGoldenSnapshots(context.Background())
	if err != nil {
		t.Fatalf("ListGoldenSnapshots: %v, want nil (a shape mismatch on one object must not fail the whole list)", err)
	}
	if len(infos) != 1 {
		t.Fatalf("ListGoldenSnapshots returned %d entries, want 1 (the malformed object must be skipped, not returned with a zero-value read)", len(infos))
	}
	if infos[0].Name != "golden-web-ok" {
		t.Errorf("returned entry = %q, want golden-web-ok", infos[0].Name)
	}
}

func TestAnnotateDiskGoldenVolumeOutcome_PatchesAnnotation(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	ctx := context.Background()
	if _, err := c.EnsureDisk(ctx, "box1", 20, "", testFence()); err != nil {
		t.Fatalf("EnsureDisk: %v", err)
	}

	if err := c.AnnotateDiskGoldenVolumeOutcome(ctx, "box1", "fallback:not_ready"); err != nil {
		t.Fatalf("AnnotateDiskGoldenVolumeOutcome: %v", err)
	}

	pvc, err := kube.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "box1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pvc: %v", err)
	}
	if got := pvc.Annotations[testLabels().GoldenVolumeOutcomeAnnotationKey]; got != "fallback:not_ready" {
		t.Errorf("annotation = %q, want fallback:not_ready", got)
	}

	st, err := c.ConfirmDisk(ctx, "box1", sandbox.Fence{})
	if err != nil {
		t.Fatalf("ConfirmDisk: %v", err)
	}
	if st.Outcome != "fallback:not_ready" {
		t.Errorf("DiskState.Outcome = %q, want fallback:not_ready", st.Outcome)
	}
}

func TestAnnotateDiskGoldenVolumeOutcome_MissingPVCIsNoop(t *testing.T) {
	c, _, _ := newTestClient(t, nil, nil)
	if err := c.AnnotateDiskGoldenVolumeOutcome(context.Background(), "box-never-created", "fallback:not_ready"); err != nil {
		t.Fatalf("AnnotateDiskGoldenVolumeOutcome on a missing pvc: %v, want nil", err)
	}
}
