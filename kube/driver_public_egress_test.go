package kube

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go.majorcontext.com/dungeon/kube/kubetest"
	"go.majorcontext.com/dungeon/sandbox"
	"go.majorcontext.com/dungeon/sandbox/vocab"
)

const testResolver = "10.96.0.53"

func newEgressCluster(t *testing.T) ingressCluster {
	c := newIngressCluster(t)
	c.Client.Deployment.ExtraEgress = []sandbox.EgressPeer{{PeerRef: sandbox.PeerRef{Namespace: "relay", Labels: map[string]string{"app.kubernetes.io/name": "dns-relay"}}, Port: 53, Protocols: []string{"UDP"}}}
	c.d.GatekeeperEgressPort, c.d.DNSNameserver, c.d.GoldenDiskStorageClass = 9080, testResolver, kubetest.DiskStorageClass
	c.d.GoldenPoolTemplateFor = func(context.Context, string, vocab.SizeClass) (string, bool, error) { return c.pool.Name, true, nil }
	return c
}

func egressSpec(closed bool) sandbox.Spec {
	return sandbox.Spec{Box: ingressBoxA, Image: "registry.example/box@sha256:" + strings.Repeat("a", 64), Fence: ingressFence(1), Size: vocab.SizeClassSmall, Placement: sandbox.Placement{Arch: "arm64"}, NoPublicEgress: closed}
}

func (c ingressCluster) wantPublic(policy string, public bool) {
	c.t.Helper()
	pol, err := c.Kube.NetworkingV1().NetworkPolicies(kubetest.Namespace).Get(c.t.Context(), policy, metav1.GetOptions{})
	if err != nil {
		c.t.Fatal(err)
	}
	var blocks, peers int
	for _, rule := range pol.Spec.Egress {
		for _, to := range rule.To {
			if to.IPBlock != nil {
				blocks++
			} else {
				peers++
			}
		}
	}
	if public != (blocks > 0) || peers != 2 {
		c.t.Errorf("policy %s has %d address peers and %d pod peers; want public %v and the companion and the resolver", policy, blocks, peers, public)
	}
}

func (c ingressCluster) wantNameservers(pod *corev1.Pod, public bool) {
	c.t.Helper()
	want := testResolver
	if public {
		want += ",8.8.8.8,1.1.1.1"
	}
	if got := strings.Join(pod.Spec.DNSConfig.Nameservers, ","); got != want {
		c.t.Errorf("nameservers of %s = %s, want %s", pod.Name, got, want)
	}
}

func TestNoPublicEgress(t *testing.T) {
	for name, closed := range map[string]bool{"closed": true, "open": false} {
		t.Run(name+" box", func(t *testing.T) {
			c := newEgressCluster(t)
			spec := egressSpec(closed)
			spec.Diskless = true
			if _, err := c.d.Create(t.Context(), spec); err != nil {
				t.Fatal(err)
			}
			c.wantPublic(c.sandboxName(ingressBoxA), !closed)
			c.wantNameservers(c.pod(c.sandboxName(ingressBoxA)), !closed)
		})
		t.Run(name+" box from an opposite pool", func(t *testing.T) {
			c := newEgressCluster(t)
			c.d.PoolNoPublicEgress = !closed
			pool := driverPools{d: c.d}.goldenSpec(sandbox.GoldenTarget{Name: c.pool.Name, Image: c.pool.Image, Snapshot: sandbox.NewSnapshot("site", "snap"), DiskGiB: 1, Replicas: 1})
			pool, err := c.Client.EnsureRunscGoldenPool(t.Context(), pool)
			if err != nil {
				t.Fatal(err)
			}
			c.pool = pool
			c.wantPublic("gp-p", closed)
			c.wantNameservers(c.replica("gp-p-one"), closed)

			spec := egressSpec(closed)
			spec.Adopt = true
			if created, err := c.d.Create(t.Context(), spec); err != nil || !created.Adopted {
				t.Fatalf("Create = %+v, %v; want an adopted replica", created, err)
			}
			c.wantPublic(c.sandboxName(ingressBoxA), !closed)
		})
	}
}

func TestNoPublicEgress_WithoutASiteNameserverWritesNothing(t *testing.T) {
	for name, adopt := range map[string]bool{"cold": false, "adopt": true} {
		t.Run(name, func(t *testing.T) {
			c := newEgressCluster(t)
			c.d.DNSNameserver = ""
			c.replica("gp-p-one")
			c.Kube.ClearActions()
			spec := egressSpec(true)
			spec.Diskless, spec.Adopt = !adopt, adopt
			if created, err := c.d.Create(t.Context(), spec); err == nil || created.Adopted || !strings.Contains(err.Error(), "DNSNameserver") {
				t.Errorf("Create = %+v, %v, want an error that names DNSNameserver", created, err)
			}
			for _, a := range c.Kube.Actions() {
				if v := a.GetVerb(); v != "get" && v != "list" && v != "watch" {
					t.Errorf("a refused create made a %s of %s", v, a.GetResource().Resource)
				}
			}
		})
	}
}

func TestDisposableStopsFast(t *testing.T) {
	for disposable, want := range map[bool]int64{true: 1, false: 30} {
		c := newEgressCluster(t)
		spec := egressSpec(false)
		spec.Diskless, spec.Disposable = true, disposable
		if _, err := c.d.Create(t.Context(), spec); err != nil {
			t.Fatal(err)
		}
		if got := c.pod(c.sandboxName(ingressBoxA)).Spec.TerminationGracePeriodSeconds; got == nil || *got != want {
			t.Errorf("a sandbox with Disposable %v does not get the grace of %d s", disposable, want)
		}
	}
}
