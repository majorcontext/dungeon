package kube

import (
	"testing"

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
