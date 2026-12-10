package cluster

import (
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"go.majorcontext.com/dungeon/sandbox"
)

func TestAddWorkspaceMountsTheReposVolumeReadOnlyOnlyWhenAsked(t *testing.T) {
	for _, repos := range []map[string]string{nil, {"volume": "repos", "workspace": "w", "attach-url": "http://attach.test/x"}} {
		pod := &corev1.PodSpec{Containers: []corev1.Container{{Name: "sandbox"}}}
		spec := BoxSpec{Workspace: &WorkspaceMount{Mode: sandbox.WorkspaceMount, CSIDriver: "d.test", Attributes: map[string]string{"workspace": "w"}, ReposAttributes: repos}}
		if err := (LabelKeys{}).addWorkspace(spec, pod); err != nil {
			t.Fatal(err)
		}
		var mount *corev1.VolumeMount
		for i, m := range pod.Containers[0].VolumeMounts {
			if m.MountPath == sandbox.ReposPath {
				mount = &pod.Containers[0].VolumeMounts[i]
			}
		}
		if (mount != nil) != (repos != nil) || mount != nil && !mount.ReadOnly {
			t.Errorf("repos attributes %v gave the mount %+v; want a read-only mount at %s exactly when they are set", repos, mount, sandbox.ReposPath)
		}
	}
}

func TestPreferredNodeTermsAreSoftAndLeaveRequiredAffinityAndTolerationsAlone(t *testing.T) {
	term := PreferredNodeTerm{Key: "example.test/current", Operator: corev1.NodeSelectorOpNotIn, Values: []string{"false"}, Weight: 100}
	build := func(terms []PreferredNodeTerm) corev1.PodSpec {
		w := &WorkspaceMount{Mode: sandbox.WorkspaceMount, CSIDriver: "d.test", Attributes: map[string]string{"workspace": "w"}, Preferred: terms}
		ps, err := testPod().buildPodSpec(BoxSpec{Image: validDigestImage, Workspace: w})
		if err != nil {
			t.Fatal(err)
		}
		return ps
	}
	got, base := build([]PreferredNodeTerm{term}), build(nil)
	want := []corev1.PreferredSchedulingTerm{{Weight: 100, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: term.Key, Operator: term.Operator, Values: term.Values}}}}}
	if !reflect.DeepEqual(got.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution, want) {
		t.Errorf("preferred terms = %+v; want %+v", got.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution, want)
	}
	if got.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil || !reflect.DeepEqual(got.Tolerations, base.Tolerations) || !reflect.DeepEqual(got.NodeSelector, base.NodeSelector) {
		t.Errorf("a preference changed the required affinity, tolerations or node selector: %+v", got)
	}
	if base.Affinity != nil {
		t.Errorf("no configured term still set an affinity: %+v", base.Affinity)
	}
}
