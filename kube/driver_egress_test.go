package kube

import (
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/kube/kubetest"
	"github.com/majorcontext/dungeon/sandbox"
)

// The failure it names: a Restricted mode that names a built-in template gets that built-in companion, or a ready
// built-in companion reports the restricted request ready.
func TestEgress_ARestrictedModeNeverNamesABuiltInTemplate(t *testing.T) {
	for _, tc := range []struct {
		mode  string
		ready sandbox.EgressSpec
	}{
		{"mldsa", sandbox.EgressSpec{MLDSA: true}},
		{"cache-only", sandbox.EgressSpec{CacheOnly: true}},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			ctx, box, f := t.Context(), sandbox.Key("box_01h455vb4pex5vsknk084sn02q"), sandbox.Fence{Epoch: 1, Token: "a"}
			c := kubetest.New(t)
			c.Client.NodeEgressPolicyEnforced = true
			d := &Driver{Client: c.Client, Site: "s"}
			if _, err := d.EnsureEgress(ctx, box, f, tc.ready); err != nil {
				t.Fatal(err)
			}
			before, err := c.Kube.AppsV1().Deployments(kubetest.Deployment.Gatekeeper.Namespace).List(ctx, metav1.ListOptions{})
			if err != nil {
				t.Fatal(err)
			}

			restricted := sandbox.EgressSpec{Restricted: tc.mode}
			if _, err := d.EnsureEgress(ctx, box, f, restricted); !errors.Is(err, cluster.ErrRestrictedUnavailable) {
				t.Errorf("EnsureEgress = %v, want ErrRestrictedUnavailable", err)
			}
			if ready, err := d.EgressReady(ctx, box, restricted); ready || !errors.Is(err, cluster.ErrRestrictedUnavailable) {
				t.Errorf("EgressReady = (%v, %v), want ErrRestrictedUnavailable", ready, err)
			}
			after, err := c.Kube.AppsV1().Deployments(kubetest.Deployment.Gatekeeper.Namespace).List(ctx, metav1.ListOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if len(after.Items) != len(before.Items) || after.Items[0].UID != before.Items[0].UID {
				t.Errorf("companions %d -> %d; want the built-in one untouched", len(before.Items), len(after.Items))
			}
		})
	}
}
