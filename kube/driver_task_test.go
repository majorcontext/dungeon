package kube

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/majorcontext/dungeon/kube/kubetest"
	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/vocab"
)

func TestRunTaskPlacesTheJobByItsSizeClass(t *testing.T) {
	for _, tc := range []struct {
		name         string
		class        vocab.SizeClass
		runsc, small bool
		wantPool     string
		wantAffinity bool
		wantErr      bool
	}{
		{"no class on a dual-pool site", "", true, true, "", true, false},
		{"small class", vocab.SizeClassSmall, true, true, "small", false, false},
		{"large class", vocab.SizeClassLarge, true, true, "large", false, false},
		{"unknown class", "huge", true, true, "", false, true},
		{"small class on a site without a small pool", vocab.SizeClassSmall, true, false, "large", false, false},
		{"small class off runsc", vocab.SizeClassSmall, false, true, "", false, false},
	} {
		c := kubetest.New(t)
		c.Client.Plain, c.Client.Runsc = true, tc.runsc
		if tc.runsc {
			c.Client.RunscNodeLabels = map[string]string{"pool": "large"}
		}
		if tc.runsc && tc.small {
			c.Client.RunscSmallNodeLabels = map[string]string{"pool": "small"}
		}
		d := &Driver{Client: c.Client, Site: "s", TaskServiceAccount: "tasks"}
		err := d.RunTask(t.Context(), sandbox.TaskSpec{Box: "box_01hxyzabcdefghjkmnpqrstvwx", Name: "teardown", Fence: sandbox.Fence{Epoch: 1, Token: "a"}, Image: "img", Command: []string{"run"}, Class: tc.class})
		jobs, _ := c.Kube.BatchV1().Jobs(kubetest.Namespace).List(t.Context(), metav1.ListOptions{})
		if (err != nil) != tc.wantErr || len(jobs.Items) != map[bool]int{true: 0, false: 1}[tc.wantErr] {
			t.Errorf("%s: err = %v with %d jobs; want error %t", tc.name, err, len(jobs.Items), tc.wantErr)
			continue
		}
		if tc.wantErr {
			continue
		}
		ps := jobs.Items[0].Spec.Template.Spec
		if ps.NodeSelector["pool"] != tc.wantPool || (ps.Affinity != nil) != tc.wantAffinity {
			t.Errorf("%s: node selector = %v, affinity = %v; want pool %q and affinity %t", tc.name, ps.NodeSelector, ps.Affinity, tc.wantPool, tc.wantAffinity)
		}
	}
}

type fixedGrants struct{}

func (fixedGrants) Mint(box string, epoch uint64, repo string, _ time.Duration) string {
	return fmt.Sprintf("grant-%s-%d", box, epoch)
}

func TestRunTaskMountsEachWorkspaceReadOnlyAtItsPathWithTheEpochOfTheFence(t *testing.T) {
	const image = "reg.example/vfsd@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	for _, mode := range []sandbox.WorkspaceMode{sandbox.WorkspaceMount, sandbox.WorkspaceMaterialize} {
		c := kubetest.New(t)
		cfg := &WorkspaceConfig{Image: image, StoreURL: "http://store.example.test", Grants: fixedGrants{}}
		if mode == sandbox.WorkspaceMount {
			c.Client.Plain, cfg = true, &WorkspaceConfig{CSIDriver: "csi.example.test"}
		}
		d := &Driver{Client: c.Client, Site: "s", TaskServiceAccount: "tasks", Workspace: cfg}
		ws := func(id string) sandbox.Workspace {
			w := sandbox.Workspace{ID: id, Mode: mode, Repo: "forge:a/b", Commit: strings.Repeat("a", 40)}
			w.Volume = c.Client.Naming().WorkspaceVolume("s", sandbox.Key(id))
			return w
		}
		spec := sandbox.TaskSpec{Box: "box_01hxyzabcdefghjkmnpqrstvwx", Name: "check", Fence: sandbox.Fence{Epoch: 7, Token: "a"}, Image: "img", Command: []string{"run"},
			Workspace: ws("head"), Extra: []sandbox.WorkspaceAt{{Workspace: ws("base"), Path: "/base"}}}
		if err := d.RunTask(t.Context(), spec); err != nil {
			t.Fatalf("%s: RunTask: %v", mode, err)
		}
		jobs, _ := c.Kube.BatchV1().Jobs(kubetest.Namespace).List(t.Context(), metav1.ListOptions{})
		ps := jobs.Items[0].Spec.Template.Spec
		defer func() {
			if err := d.DeleteTask(t.Context(), spec.Box, spec.Name, spec.Fence); err != nil {
				t.Errorf("%s: DeleteTask: %v", mode, err)
			}
			if left, _ := c.Kube.BatchV1().Jobs(kubetest.Namespace).List(t.Context(), metav1.ListOptions{}); len(left.Items) != 0 {
				t.Errorf("%s: %d jobs after DeleteTask, want none", mode, len(left.Items))
			}
		}()
		vol := map[string]corev1.VolumeMount{}
		for _, m := range ps.Containers[0].VolumeMounts {
			if !m.ReadOnly {
				t.Errorf("%s: mount %s is not read-only", mode, m.MountPath)
			}
			vol[m.MountPath] = m
		}
		if len(vol) != 2 || vol["/workspace"].Name == "" || vol["/base"].Name == "" {
			t.Fatalf("%s: mounts = %v; want /workspace and /base", mode, vol)
		}
		want := map[string]string{"/workspace": "head", "/base": "base"}
		if mode == sandbox.WorkspaceMount {
			byName := map[string]*corev1.CSIVolumeSource{}
			for _, v := range ps.Volumes {
				if v.CSI != nil {
					byName[v.Name] = v.CSI
				}
			}
			for path, id := range want {
				csi := byName[vol[path].Name]
				if csi == nil || csi.ReadOnly == nil || !*csi.ReadOnly || csi.VolumeAttributes["epoch"] != "7" || csi.VolumeAttributes["workspace"] != id {
					t.Errorf("mount: %s is %+v; want a read-only volume of workspace %s at epoch 7", path, csi, id)
				}
			}
			continue
		}
		secret, _ := c.Kube.CoreV1().Secrets(kubetest.Namespace).Get(t.Context(), jobs.Items[0].Name+"-grant", metav1.GetOptions{})
		inits := map[string]corev1.Container{}
		for _, ic := range ps.InitContainers {
			inits[ic.Name] = ic
		}
		for path, id := range want {
			ic := inits[vol[path].Name]
			key := ""
			if len(ic.Env) == 1 && ic.Env[0].ValueFrom != nil {
				key = ic.Env[0].ValueFrom.SecretKeyRef.Key
			}
			if vol[path].SubPath != "workspace" || !slices.Contains(ic.Args, id) || secret.StringData[key] != "grant-"+id+"-7" {
				t.Errorf("materialize: %s has subpath %q, init %+v, grant %q; want the checkout of workspace %s and its own grant", path, vol[path].SubPath, ic.Args, secret.StringData[key], id)
			}
		}
	}
}
