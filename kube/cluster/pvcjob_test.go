package cluster

import (
	"context"
	"reflect"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	"github.com/majorcontext/dungeon/sandbox/vocab"
	ktesting "k8s.io/client-go/testing"
)

func validPVCJobSpec(name string) PVCJobSpec {
	return PVCJobSpec{
		Name:               name,
		Image:              "gcr.io/google.com/cloudsdktool/cloud-sdk:slim",
		ServiceAccountName: "archive-exporter",
		PVCName:            "bx-testbox",
		MountPath:          "/data",
	}
}

func TestStartPVCJob_MountsPVCReadOnly(t *testing.T) {
	c, _, kube := newTestClient(t, nil, []runtime.Object{buildPVC("bx-testbox", testNamespace, "", 1)})
	completeOnCreateReactor(t, kube, completeCondition())

	spec := validPVCJobSpec("archive-export-bx-testbox")
	if err := c.StartPVCJob(context.Background(), spec); err != nil {
		t.Fatalf("StartPVCJob: %v", err)
	}

	job, err := kube.BatchV1().Jobs(testNamespace).Get(context.Background(), spec.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	var found bool
	for _, v := range job.Spec.Template.Spec.Volumes {
		if v.Name != testLabels().DiskVolumeName {
			continue
		}
		found = true
		if v.PersistentVolumeClaim == nil {
			t.Fatal("volume has no PersistentVolumeClaim source")
		}
		if v.PersistentVolumeClaim.ClaimName != spec.PVCName {
			t.Errorf("ClaimName = %q, want %q", v.PersistentVolumeClaim.ClaimName, spec.PVCName)
		}
		if !v.PersistentVolumeClaim.ReadOnly {
			t.Error("PersistentVolumeClaim.ReadOnly = false, want true: the box disk must never be mutated by an archive job")
		}
	}
	if !found {
		t.Fatalf("no %q volume found in job spec: %+v", testLabels().DiskVolumeName, job.Spec.Template.Spec.Volumes)
	}
	container := job.Spec.Template.Spec.Containers[0]
	if len(container.VolumeMounts) != 1 || !container.VolumeMounts[0].ReadOnly {
		t.Errorf("container VolumeMounts = %+v, want exactly one read-only mount", container.VolumeMounts)
	}
}

func TestStartPVCJob_ExistingCompleteJob_IsKept(t *testing.T) {
	spec := validPVCJobSpec("archive-export-bx-testbox")
	job := buildPVCBatchJob(spec, testLabels().DiskVolumeName, testNamespace, pvcJobTimeout)
	job.Status.Conditions = []batchv1.JobCondition{completeCondition()}

	c, _, kube := newTestClient(t, nil, []runtime.Object{buildPVC("bx-testbox", testNamespace, "", 1)})
	if _, err := kube.BatchV1().Jobs(testNamespace).Create(context.Background(), job, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed existing job: %v", err)
	}
	if err := c.StartPVCJob(context.Background(), spec); err != nil {
		t.Fatalf("StartPVCJob (resume): %v", err)
	}
	st, err := c.PVCJobState(context.Background(), spec.Name)
	if err != nil || !st.Succeeded {
		t.Errorf("state = %+v, %v, want the kept complete job", st, err)
	}
}

func TestStartPVCJob_ExistingFailedJob_IsRecreated(t *testing.T) {
	spec := validPVCJobSpec("archive-export-bx-testbox")
	failedJob := buildPVCBatchJob(spec, testLabels().DiskVolumeName, testNamespace, pvcJobTimeout)
	failedJob.Status.Conditions = []batchv1.JobCondition{failedCondition()}

	c, _, kube := newTestClient(t, nil, []runtime.Object{buildPVC("bx-testbox", testNamespace, "", 1)})
	if _, err := kube.BatchV1().Jobs(testNamespace).Create(context.Background(), failedJob, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed failed job: %v", err)
	}
	if err := c.StartPVCJob(context.Background(), spec); err != nil {
		t.Fatalf("StartPVCJob (retry after stale failure): %v", err)
	}
	st, err := c.PVCJobState(context.Background(), spec.Name)
	if err != nil || !st.Found || st.Failed {
		t.Errorf("state = %+v, %v, want a fresh job, not the stale failure", st, err)
	}
}

func TestPVCJobState_ReportsStuckPods(t *testing.T) {
	for _, tc := range []struct {
		name, reason, nodeName string
		podOwner               types.UID
		waiting                string
		stockout               bool
		pull                   string
		oldScheduled           bool
	}{
		{"stockout", eventReasonFailedScaleUp, "", "job-1", "", true, "", false},
		{"scheduled pod of a replaced job", eventReasonFailedScaleUp, "", "job-1", "", true, "", true},
		{"scale-up backoff", eventReasonNotTriggerScaleUp, "", "job-1", "", false, "", false},
		{"scheduled pod", eventReasonFailedScaleUp, "node-1", "job-1", "", false, "", false},
		{"pod of a replaced job", eventReasonFailedScaleUp, "", "job-old", "", false, "", false},
		{"image pull error", "", "node-1", "job-1", "ErrImagePull", false, "ErrImagePull", false},
		{"image pull backoff", "", "node-1", "job-1", "ImagePullBackOff", false, "ImagePullBackOff", false},
		{"scheduled pod still creating", "", "node-1", "job-1", "ContainerCreating", false, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := validPVCJobSpec("archive-export-bx-testbox")
			job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: spec.Name, Namespace: testNamespace, UID: "job-1"}}
			pod := newJobPodObject(spec.Name+"-abcde", spec.Name)
			pod.UID, pod.Spec.NodeName = "pod-uid", tc.nodeName
			pod.OwnerReferences = []metav1.OwnerReference{{Kind: "Job", Name: spec.Name, UID: tc.podOwner, Controller: new(true)}}
			if tc.waiting != "" {
				pod.Status.Phase = corev1.PodPending
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: pvcJobContainerName, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: tc.waiting}}}}
			}
			event := newEventMsg("e1", tc.reason, liveFailedScaleUpMsg)
			event.InvolvedObject.UID = pod.UID
			objs := []runtime.Object{job, pod, &event}
			if tc.oldScheduled {
				old := newJobPodObject(spec.Name+"-0old", spec.Name)
				old.Spec.NodeName = "node-old"
				old.OwnerReferences = []metav1.OwnerReference{{Kind: "Job", Name: spec.Name, UID: "job-old", Controller: new(true)}}
				objs = append([]runtime.Object{old}, objs...)
			}
			c, _, _ := newTestClient(t, nil, objs)

			st, err := c.PVCJobState(t.Context(), spec.Name)
			if err != nil || st.Stockout != tc.stockout || st.PullError != tc.pull {
				t.Errorf("state = %+v, %v, want stockout %v, pull error %q", st, err, tc.stockout, tc.pull)
			}
		})
	}
}

func TestPVCJobState_FailedJobReportsItsLogs(t *testing.T) {
	spec := validPVCJobSpec("archive-export-bx-testbox")
	job := buildPVCBatchJob(spec, testLabels().DiskVolumeName, testNamespace, pvcJobTimeout)
	job.Status.Conditions = []batchv1.JobCondition{failedCondition()}
	pod := newJobPodObject(spec.Name+"-abcde", spec.Name)
	c, _, kube := newTestClient(t, nil, []runtime.Object{job, pod})

	st, err := c.PVCJobState(t.Context(), spec.Name)
	if err != nil || !st.Failed || st.Logs == "" {
		t.Fatalf("state = %+v, %v, want a failed job with its logs", st, err)
	}
	for _, a := range kube.Actions() {
		if g, ok := a.(ktesting.GenericAction); ok && a.GetSubresource() == "log" {
			if opts, _ := g.GetValue().(*corev1.PodLogOptions); opts == nil || opts.Container != pvcJobContainerName {
				t.Errorf("logs read from %+v, want the %q container", g.GetValue(), pvcJobContainerName)
			}
		}
	}
}

func TestStartPVCJob_RequiresServiceAccount(t *testing.T) {
	c, _, _ := newTestClient(t, nil, nil)
	spec := validPVCJobSpec("archive-export-bx-testbox")
	spec.ServiceAccountName = ""
	if err := c.StartPVCJob(context.Background(), spec); err == nil {
		t.Fatal("expected an error with no ServiceAccountName, got nil")
	}
}

func TestStartPVCJob_EmptyPVCName_RunsWithNoVolumeMounted(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)

	spec := validPVCJobSpec("archive-export-bx-testbox")
	spec.PVCName = ""
	spec.MountPath = ""
	if err := c.StartPVCJob(context.Background(), spec); err != nil {
		t.Fatalf("StartPVCJob with empty PVCName: %v", err)
	}

	job, err := kube.BatchV1().Jobs(testNamespace).Get(context.Background(), spec.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	for _, v := range job.Spec.Template.Spec.Volumes {
		if v.Name == testLabels().DiskVolumeName {
			t.Errorf("found %q volume %+v, want none for an empty PVCName", testLabels().DiskVolumeName, v)
		}
	}
	container := job.Spec.Template.Spec.Containers[0]
	if len(container.VolumeMounts) != 0 {
		t.Errorf("container VolumeMounts = %+v, want none for an empty PVCName", container.VolumeMounts)
	}
}

func TestBuildPVCBatchJob_NoSafeToEvictAnnotation(t *testing.T) {
	job := buildPVCBatchJob(validPVCJobSpec("archive-export-bx-testbox"), testLabels().DiskVolumeName, testNamespace, pvcJobTimeout)
	if got, ok := job.Spec.Template.ObjectMeta.Annotations["cluster-autoscaler.kubernetes.io/safe-to-evict"]; ok {
		t.Errorf("pod safe-to-evict annotation = %q, want none: it forces the extended-duration-pods node affinity", got)
	}
}

func withPlacement(spec PVCJobSpec, p NodePlacement) PVCJobSpec {
	spec.Placement = p
	return spec
}

func TestStartPVCJob_FollowsClientFleetPlacement(t *testing.T) {
	c, _, kube := newTestClient(t, nil, []runtime.Object{buildPVC("bx-testbox", testNamespace, "", 1)})
	c.Placement = NodePlacement{ComputeClass: computeClassPerformance, MachineFamily: MachineFamilyC4A}
	completeOnCreateReactor(t, kube, completeCondition())

	spec := validPVCJobSpec("archive-export-bx-testbox")
	if err := c.StartPVCJob(context.Background(), spec); err != nil {
		t.Fatalf("StartPVCJob: %v", err)
	}

	job, err := kube.BatchV1().Jobs(testNamespace).Get(context.Background(), spec.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	want := map[string]string{archNodeSelectorKey: c.Placement.Arch()}
	got := job.Spec.Template.Spec.NodeSelector
	if !reflect.DeepEqual(map[string]string(got), want) {
		t.Errorf("NodeSelector = %v, want %v (the box fleet's own Client.Placement)", got, want)
	}
}

func TestStartPVCJob_CallerPlacementOverridesFleet(t *testing.T) {
	c, _, kube := newTestClient(t, nil, []runtime.Object{buildPVC("bx-testbox", testNamespace, "", 1)})
	c.Placement = NodePlacement{ComputeClass: computeClassPerformance, MachineFamily: MachineFamilyC4A}
	completeOnCreateReactor(t, kube, completeCondition())

	override := NodePlacement{ComputeClass: computeClassPerformance, MachineFamily: MachineFamilyN4}
	spec := withPlacement(validPVCJobSpec("archive-export-bx-testbox"), override)
	if err := c.StartPVCJob(context.Background(), spec); err != nil {
		t.Fatalf("StartPVCJob: %v", err)
	}

	job, err := kube.BatchV1().Jobs(testNamespace).Get(context.Background(), spec.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	want := map[string]string{archNodeSelectorKey: override.Arch()}
	got := job.Spec.Template.Spec.NodeSelector
	if !reflect.DeepEqual(map[string]string(got), want) {
		t.Errorf("NodeSelector = %v, want %v (the caller's own override, not the fleet default)", got, want)
	}
}

func TestStartPVCJob_ClassSelectsOnlyThePoolOfThatClass(t *testing.T) {
	c, _, kube := newTestClient(t, nil, []runtime.Object{buildPVC("bx-testbox", testNamespace, "", 1)})
	c.Runsc = true
	c.RunscNodeLabels = map[string]string{"pool": "runsc"}
	c.RunscSmallNodeLabels = map[string]string{"pool": "runsc-small-2"}
	spec := validPVCJobSpec("archive-export-bx-testbox")
	spec.Class = vocab.SizeClassSmall
	if err := c.StartPVCJob(t.Context(), spec); err != nil {
		t.Fatalf("StartPVCJob: %v", err)
	}
	job, _ := kube.BatchV1().Jobs(testNamespace).Get(t.Context(), spec.Name, metav1.GetOptions{})
	ps := job.Spec.Template.Spec
	if ps.Affinity != nil || ps.NodeSelector["pool"] != "runsc-small-2" || ps.RuntimeClassName == nil || *ps.RuntimeClassName != RunscRuntimeClass {
		t.Fatalf("node selector = %v, affinity = %v, runtime class = %v; want only the small pool under the runsc class", ps.NodeSelector, ps.Affinity, ps.RuntimeClassName)
	}
}

func TestStartPVCJob_RefusesAnUnknownClassBeforeItChangesAnything(t *testing.T) {
	c, _, kube := newTestClient(t, nil, []runtime.Object{buildPVC("bx-testbox", testNamespace, "", 1)})
	c.Runsc = true
	c.RunscNodeLabels = map[string]string{"pool": "runsc"}
	c.RunscSmallNodeLabels = map[string]string{"pool": "runsc-small-2"}
	spec := validPVCJobSpec("archive-export-bx-testbox")
	spec.Class = "huge"
	if err := c.StartPVCJob(t.Context(), spec); err == nil {
		t.Fatal("StartPVCJob accepted an unknown size class")
	}
	for _, a := range kube.Actions() {
		if verb := a.GetVerb(); verb != "get" && verb != "list" && verb != "watch" {
			t.Errorf("action %s %s changed the cluster after a refused class", verb, a.GetResource().Resource)
		}
	}
}

func TestStartPVCJob_RunscSiteWithSmallPoolSelectsEveryRunscPool(t *testing.T) {
	c, _, kube := newTestClient(t, nil, []runtime.Object{buildPVC("bx-testbox", testNamespace, "", 1)})
	c.Runsc = true
	c.RunscNodeLabels = map[string]string{"pool": "runsc"}
	c.RunscSmallNodeLabels = map[string]string{"pool": "runsc-small-2"}
	spec := validPVCJobSpec("archive-export-bx-testbox")
	if err := c.StartPVCJob(t.Context(), spec); err != nil {
		t.Fatalf("StartPVCJob: %v", err)
	}
	job, _ := kube.BatchV1().Jobs(testNamespace).Get(t.Context(), spec.Name, metav1.GetOptions{})
	ps := job.Spec.Template.Spec
	var pools []string
	for _, term := range ps.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		for _, e := range term.MatchExpressions {
			if e.Key == "pool" {
				pools = append(pools, e.Values[0])
			}
		}
	}
	if !reflect.DeepEqual(pools, []string{"runsc", "runsc-small-2"}) || ps.RuntimeClassName == nil || *ps.RuntimeClassName != RunscRuntimeClass {
		t.Fatalf("pools = %v, runtime class = %v; want both runsc pools under the runsc class", pools, ps.RuntimeClassName)
	}
}
