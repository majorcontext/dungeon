package cluster

import (
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/majorcontext/dungeon/sandbox"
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
