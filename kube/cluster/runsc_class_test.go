package cluster

import (
	"context"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"go.majorcontext.com/dungeon/sandbox/vocab"
)

func classToleration(class string) corev1.Toleration {
	return corev1.Toleration{Key: ComputeClassLabel, Operator: corev1.TolerationOpEqual, Value: class, Effect: corev1.TaintEffectNoSchedule}
}

func TestRunscPodsTolerateTheComputeClassOfTheirPool(t *testing.T) {
	for _, tc := range []struct {
		name         string
		large, small map[string]string
		class        vocab.SizeClass
		want         []corev1.Toleration
	}{
		{"small pool with a class", map[string]string{"pool": "large"}, map[string]string{ComputeClassLabel: "box-small"}, vocab.SizeClassSmall, []corev1.Toleration{classToleration("box-small")}},
		{"large pool with a class", map[string]string{ComputeClassLabel: "box-large"}, map[string]string{ComputeClassLabel: "box-small"}, "", []corev1.Toleration{classToleration("box-large")}},
		{"pools without a class", map[string]string{"pool": "large"}, map[string]string{"pool": "small"}, vocab.SizeClassSmall, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _, _ := newTestClient(t, nil, nil)
			c.Runsc, c.RunscNodeLabels, c.RunscSmallNodeLabels = true, tc.large, tc.small
			var ps corev1.PodSpec
			c.plainRuntimeOf(tc.class).apply(&ps, ArchArm64)
			if !reflect.DeepEqual(ps.Tolerations, tc.want) {
				t.Errorf("Tolerations = %v, want %v", ps.Tolerations, tc.want)
			}
		})
	}
}

func TestStartPVCJob_TaskJobsNameOnlyTheSmallClassOfASiteWithTwo(t *testing.T) {
	for _, class := range []vocab.SizeClass{"", vocab.SizeClassSmall} {
		c, _, kube := newTestClient(t, nil, []runtime.Object{buildPVC("bx-testbox", testNamespace, "", 1)})
		c.Runsc = true
		c.RunscNodeLabels = map[string]string{ComputeClassLabel: "box-large"}
		c.RunscSmallNodeLabels = map[string]string{ComputeClassLabel: "box-small"}
		spec := validPVCJobSpec("archive-export-bx-testbox")
		spec.Class = class
		if err := c.StartPVCJob(t.Context(), spec); err != nil {
			t.Fatalf("StartPVCJob: %v", err)
		}
		job, _ := kube.BatchV1().Jobs(testNamespace).Get(t.Context(), spec.Name, metav1.GetOptions{})
		ps := job.Spec.Template.Spec
		if want := []corev1.Toleration{classToleration("box-small")}; !reflect.DeepEqual(ps.Tolerations, want) {
			t.Errorf("class %q: Tolerations = %v, want %v", class, ps.Tolerations, want)
		}
		if ps.Affinity != nil || ps.NodeSelector[ComputeClassLabel] != "box-small" {
			t.Errorf("class %q: NodeSelector = %v, Affinity = %v; GKE refuses a pod that names two compute classes", class, ps.NodeSelector, ps.Affinity)
		}
	}
}

func TestEnsurePrepull_ToleratesTheComputeClassesAfterTheRunscTaints(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	c.Runsc, c.RunscNodeLabels = true, map[string]string{ComputeClassLabel: "box-large"}
	c.RunscSmallNodeLabels = map[string]string{ComputeClassLabel: "box-small"}
	c.RunscPrepullNodeLabels = []map[string]string{c.RunscSmallNodeLabels}
	spec := PrepullSpec{Targets: []PrepullTarget{{Repo: "example/frontend", Digest: validPrepullDigest1}}, PriorityClassName: testPriorityClass}
	if _, err := c.EnsurePrepull(context.Background(), spec); err != nil {
		t.Fatalf("EnsurePrepull: %v", err)
	}
	live, _ := kube.AppsV1().DaemonSets(testNamespace).List(context.Background(), metav1.ListOptions{})
	ps := live.Items[0].Spec.Template.Spec
	if want := map[string]string{c.labels.RunscReadyLabel: "true", archNodeSelectorKey: c.Placement.Arch()}; ps.Affinity != nil || !reflect.DeepEqual(ps.NodeSelector, want) {
		t.Errorf("NodeSelector = %v, Affinity = %v; want every ready runsc node and no compute class, because GKE refuses a pod that names two", ps.NodeSelector, ps.Affinity)
	}
	tols := ps.Tolerations
	if len(tols) != 4 || tols[2] != classToleration("box-large") || tols[3] != classToleration("box-small") {
		t.Errorf("Tolerations = %v, want the two runsc tolerations then one per class", tols)
	}
}

func TestEnsurePrepull_AddsTheExtraPoolsOnly(t *testing.T) {
	extra := []map[string]string{{ComputeClassLabel: "box-small"}}
	for _, tc := range []struct {
		name       string
		small      map[string]string
		extra      []map[string]string
		wantTerms  int
		wantTolers int
	}{
		{"no extra pool", nil, nil, 0, 2},
		{"extra pool beside the large pool", nil, extra, 2, 3},
		{"extra pool beside both pools", map[string]string{"pool": "small"}, extra, 3, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _, kube := newTestClient(t, nil, nil)
			c.Runsc, c.RunscNodeLabels, c.RunscSmallNodeLabels, c.RunscPrepullNodeLabels = true, map[string]string{"pool": "large"}, tc.small, tc.extra
			spec := PrepullSpec{Targets: []PrepullTarget{{Repo: "example/frontend", Digest: validPrepullDigest1}}, PriorityClassName: testPriorityClass}
			if _, err := c.EnsurePrepull(context.Background(), spec); err != nil {
				t.Fatalf("EnsurePrepull: %v", err)
			}
			live, _ := kube.AppsV1().DaemonSets(testNamespace).List(context.Background(), metav1.ListOptions{})
			ps := live.Items[0].Spec.Template.Spec
			terms := 0
			if ps.Affinity != nil {
				terms = len(ps.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms)
			}
			if terms != tc.wantTerms || len(ps.Tolerations) != tc.wantTolers {
				t.Errorf("terms %d, tolerations %v; want %d terms and %d tolerations", terms, ps.Tolerations, tc.wantTerms, tc.wantTolers)
			}
			if tc.extra != nil && ps.Tolerations[len(ps.Tolerations)-1] != classToleration("box-small") {
				t.Errorf("Tolerations = %v, want the class last", ps.Tolerations)
			}
		})
	}
}

func TestReplaceComputeClassTolerations(t *testing.T) {
	other := corev1.Toleration{Key: "other", Operator: corev1.TolerationOpExists}
	for _, tc := range []struct {
		name          string
		current, want []corev1.Toleration
		out           []corev1.Toleration
	}{
		{"nothing configured leaves the list as it is", []corev1.Toleration{other}, nil, []corev1.Toleration{other}},
		{"a changed class replaces the old one", []corev1.Toleration{other, classToleration("old")}, []corev1.Toleration{classToleration("new")}, []corev1.Toleration{other, classToleration("new")}},
		{"a removed class drops its toleration", []corev1.Toleration{classToleration("old"), other}, nil, []corev1.Toleration{other}},
	} {
		if got := replaceComputeClassTolerations(tc.current, tc.want); !reflect.DeepEqual(got, tc.out) {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.out)
		}
	}
}
