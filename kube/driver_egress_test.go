package kube

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/kube/kubetest"
	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/fake"
	"github.com/majorcontext/dungeon/sandbox/vocab"
)

// The failure it names: a Restricted mode that names a built-in template gets that built-in companion, or a ready
// built-in companion reports the restricted request ready, on either driver.
func TestEgress_ARestrictedModeNeverNamesABuiltInTemplate(t *testing.T) {
	for _, tc := range []struct {
		mode  string
		ready sandbox.EgressSpec
	}{
		{"mldsa", sandbox.EgressSpec{MLDSA: true}},
		{"cache-only", sandbox.EgressSpec{CacheOnly: true}},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			c := kubetest.New(t)
			c.Client.NodeEgressPolicyEnforced = true
			drivers := map[string]interface {
				EnsureEgress(ctx context.Context, b sandbox.Key, f sandbox.Fence, spec sandbox.EgressSpec) (sandbox.Egress, error)
				EgressReady(ctx context.Context, b sandbox.Key, spec sandbox.EgressSpec) (bool, error)
			}{"kube": &Driver{Client: c.Client, Site: "s"}, "fake": fake.New(nil)}
			for name, d := range drivers {
				ctx, box, f := t.Context(), sandbox.Key("box_01h455vb4pex5vsknk084sn02q"), sandbox.Fence{Epoch: 1, Token: "a"}
				if _, err := d.EnsureEgress(ctx, box, f, tc.ready); err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				restricted := sandbox.EgressSpec{Restricted: tc.mode}
				if _, err := d.EnsureEgress(ctx, box, f, restricted); !errors.Is(err, sandbox.ErrRestrictedUnavailable) {
					t.Errorf("%s: EnsureEgress = %v, want ErrRestrictedUnavailable", name, err)
				}
				if ready, err := d.EgressReady(ctx, box, restricted); ready || !errors.Is(err, sandbox.ErrRestrictedUnavailable) {
					t.Errorf("%s: EgressReady = (%v, %v), want ErrRestrictedUnavailable", name, ready, err)
				}
				if ready, err := d.EgressReady(ctx, box, tc.ready); !ready || err != nil {
					t.Errorf("%s: the built-in companion: EgressReady = (%v, %v), want it kept ready", name, ready, err)
				}
			}
		})
	}
}

// The failure it names: Create for a CompanionOnly mode that is not registered, or on a site that has not verified
// node egress, writes to the cluster before the refusal.
func TestCreate_ARefusedCompanionOnlyCreateWritesNothing(t *testing.T) {
	for _, tc := range []struct {
		name     string
		mode     string
		verified bool
		want     error
	}{
		{"an unregistered mode", "unregistered", true, sandbox.ErrRestrictedUnavailable},
		{"a site that has not verified node egress", "model-only", false, cluster.ErrCompanionOnlyUnenforced},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := kubetest.New(t)
			c.Client.NodeEgressPolicyEnforced = tc.verified
			d := &Driver{Client: c.Client, Site: "s"}
			spec := sandbox.Spec{Box: "box_01h455vb4pex5vsknk084sn02q", Image: "registry.example/box@sha256:" + strings.Repeat("a", 64), Fence: sandbox.Fence{Epoch: 1, Token: "a"}, Size: vocab.SizeClassSmall, Placement: sandbox.Placement{Arch: "arm64"}, Diskless: true, CompanionOnly: tc.mode}
			c.Kube.ClearActions()

			if _, err := d.Create(t.Context(), spec); !errors.Is(err, tc.want) {
				t.Fatalf("Create = %v, want %v", err, tc.want)
			}
			for _, a := range c.Kube.Actions() {
				if v := a.GetVerb(); v != "get" && v != "list" && v != "watch" {
					t.Errorf("a refused create made a %s of %s", v, a.GetResource().Resource)
				}
			}
		})
	}
}
