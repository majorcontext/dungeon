package cluster

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/majorcontext/dungeon/sandbox"
)

func TestCreateSandbox_ACompanionOnlyBoxReachesOnlyItsOwnCompanion(t *testing.T) {
	ctx := context.Background()
	spec := bootSpec(t, myToken)
	spec.GatekeeperEgressPort, spec.CompanionOnly = 9080, true
	c, _, kube := newTestClient(t, nil, []runtime.Object{buildPVC(spec.DiskRef, testNamespace, "", 1)})
	c.PlainEgressCIDRs = []string{"10.20.0.0/16"}
	c.Deployment.ExtraEgress = []EgressPeer{{PeerRef: PeerRef{Namespace: "boxes", Labels: map[string]string{"app.kubernetes.io/name": "boxes-neon-dns"}}, Port: 53, Protocols: []string{"UDP"}}}

	if _, err := c.CreateSandbox(ctx, spec); err != nil {
		t.Fatalf("CreateSandbox: %v", err)
	}

	pol, err := kube.NetworkingV1().NetworkPolicies(testNamespace).Get(ctx, spec.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get the box policy: %v", err)
	}
	if len(pol.Spec.Ingress) != 1 || len(pol.Spec.Egress) != 1 || len(pol.Spec.Egress[0].To) != 1 || len(pol.Spec.Egress[0].Ports) != 1 {
		t.Fatalf("policy ingress %+v egress %+v; want the control-plane ingress and one egress rule to one peer on one port", pol.Spec.Ingress, pol.Spec.Egress)
	}
	rule, peer := pol.Spec.Egress[0], pol.Spec.Egress[0].To[0]
	if p := rule.Ports[0]; p.Protocol == nil || *p.Protocol != corev1.ProtocolTCP || p.Port == nil || p.Port.IntValue() != 9080 {
		t.Errorf("egress port %+v; want TCP 9080", p)
	}
	if peer.IPBlock != nil || peer.NamespaceSelector == nil || peer.PodSelector == nil || peer.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != c.Deployment.Gatekeeper.Namespace {
		t.Fatalf("egress peer %+v; want the pods of the gatekeeper namespace", peer)
	}
	sel := labels.SelectorFromSet(peer.PodSelector.MatchLabels)
	for box, want := range map[string]bool{contractBoxID: true, "box_01h455vb4pex5vsknk084sn02r": false} {
		companion := c.labels.gatekeeperPodLabels(map[string]string{"app.kubernetes.io/name": "boxes-gatekeeper"}, c.Deployment.Gatekeeper.Labels, box)
		if got := sel.Matches(labels.Set(companion)); got != want {
			t.Errorf("selector %v matches the companion of %s = %v, want %v", sel, box, got, want)
		}
	}
}

const modelOnlyConfig = "network: {policy: strict, allow: [api.example.test]}\n"

func TestEnsureGatekeeperTemplate_ModelOnlyNeverFallsBack(t *testing.T) {
	ctx := context.Background()
	template := sandbox.EgressSpec{ModelOnly: true, CacheOnly: true, MLDSA: true}.Template()
	for _, withCM := range []bool{true, false} {
		boxID := newBoxID()
		objs := []runtime.Object{snapshotChartConfigMap(t, classicConfig), mldsaChartConfigMap(t)}
		if withCM {
			cm := snapshotChartConfigMap(t, modelOnlyConfig)
			cm.Name = testDeployment().ModelOnlyCompanionConfigMap
			objs = append(objs, cm)
		}
		c, kube := newGatekeeperTestClient(t, []byte("gatekeeper-hmac-key"), objs...)
		_, err := c.EnsureGatekeeperTemplate(ctx, boxID, template, neonEnv(""), sandbox.Fence{Epoch: 1, Token: "a"})
		deps, lerr := kube.AppsV1().Deployments(testDeployment().Gatekeeper.Namespace).List(ctx, metav1.ListOptions{})
		if lerr != nil {
			t.Fatal(lerr)
		}
		if !withCM {
			if err == nil || len(deps.Items) != 0 {
				t.Errorf("without the model-only ConfigMap: err %v, %d companions; want an error and no companion", err, len(deps.Items))
			}
			continue
		}
		if err != nil {
			t.Fatalf("EnsureGatekeeperTemplate: %v", err)
		}
		if got, _ := companionConfig(t, kube, mustCompanionName(t, boxID)); got != modelOnlyConfig {
			t.Errorf("frozen config = %q, want the model-only one", got)
		}
	}
}
