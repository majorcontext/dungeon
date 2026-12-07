package cluster

import (
	"context"
	"errors"
	"fmt"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/majorcontext/dungeon/sandbox"
)

const modelOnlyConfig = "network: {policy: strict, allow: [api.example.test]}\n"

func modelOnlyConfigMap(t *testing.T) runtime.Object {
	t.Helper()
	cm := snapshotChartConfigMap(t, modelOnlyConfig)
	cm.Name = testDeployment().ModelOnlyCompanionConfigMap
	return cm
}

func companionPodLabels(t *testing.T, kube *kubefake.Clientset, boxID string) labels.Set {
	t.Helper()
	dep, err := kube.AppsV1().Deployments(testDeployment().Gatekeeper.Namespace).Get(context.Background(), mustCompanionName(t, boxID), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return dep.Spec.Template.Labels
}

func TestCreateSandbox_ACompanionOnlyBoxReachesOnlyItsOwnModelOnlyCompanion(t *testing.T) {
	ctx := context.Background()
	spec := bootSpec(t, myToken)
	spec.GatekeeperEgressPort, spec.CompanionOnly = 9080, true
	c, _, kube := newTestClient(t, nil, []runtime.Object{buildPVC(spec.DiskRef, testNamespace, "", 1)})
	c.PlainEgressCIDRs = []string{"10.20.0.0/16"}
	c.Deployment.ExtraEgress = []EgressPeer{{PeerRef: PeerRef{Namespace: "relay", Labels: map[string]string{"app.kubernetes.io/name": "dns-relay"}}, Port: 53, Protocols: []string{"UDP"}}}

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
	for _, tc := range []struct {
		name     string
		box      string
		template sandbox.CompanionTemplate
		want     bool
	}{
		{"its own model-only companion", contractBoxID, sandbox.CompanionModelOnly, true},
		{"its own default companion", contractBoxID, sandbox.CompanionDefault, false},
		{"the model-only companion of another box", newBoxID(), sandbox.CompanionModelOnly, false},
	} {
		gk, gkube := newGatekeeperTestClient(t, []byte("gatekeeper-hmac-key"), snapshotChartConfigMap(t, classicConfig), modelOnlyConfigMap(t))
		if _, err := gk.EnsureGatekeeperTemplate(ctx, tc.box, tc.template, neonEnv(""), sandbox.Fence{Epoch: 1, Token: "a"}); err != nil {
			t.Fatalf("%s: EnsureGatekeeperTemplate: %v", tc.name, err)
		}
		if got := sel.Matches(companionPodLabels(t, gkube, tc.box)); got != tc.want {
			t.Errorf("selector %v matches %s = %v, want %v", sel, tc.name, got, tc.want)
		}
	}
}

func TestEnsureGatekeeperTemplate_ModelOnlyNeverFallsBack(t *testing.T) {
	ctx := context.Background()
	template := sandbox.EgressSpec{ModelOnly: true, CacheOnly: true, MLDSA: true}.Template()
	for _, tc := range []struct {
		name          string
		key           []byte
		withCM        bool
		wantErr, want bool
	}{
		{"serves the model-only config", []byte("gatekeeper-hmac-key"), true, false, true},
		{"fails without its ConfigMap", []byte("gatekeeper-hmac-key"), false, true, false},
		{"fails without companions", nil, true, true, false},
		{"fails without companions or its ConfigMap", nil, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			boxID := newBoxID()
			objs := []runtime.Object{snapshotChartConfigMap(t, classicConfig), mldsaChartConfigMap(t)}
			if tc.withCM {
				objs = append(objs, modelOnlyConfigMap(t))
			}
			c, kube := newGatekeeperTestClient(t, tc.key, objs...)
			_, err := c.EnsureGatekeeperTemplate(ctx, boxID, template, neonEnv(""), sandbox.Fence{Epoch: 1, Token: "a"})
			if tc.key == nil && !errors.Is(err, ErrModelOnlyUnavailable) {
				t.Errorf("err = %v, want ErrModelOnlyUnavailable", err)
			}
			deps, lerr := kube.AppsV1().Deployments(testDeployment().Gatekeeper.Namespace).List(ctx, metav1.ListOptions{})
			if lerr != nil {
				t.Fatal(lerr)
			}
			if (err != nil) != tc.wantErr || (len(deps.Items) == 1) != tc.want {
				t.Fatalf("err %v, %d companions; want error %v and a companion %v", err, len(deps.Items), tc.wantErr, tc.want)
			}
			if tc.want {
				if got, _ := companionConfig(t, kube, mustCompanionName(t, boxID)); got != modelOnlyConfig {
					t.Errorf("frozen config = %q, want the model-only one", got)
				}
			}
		})
	}
}

// A companion of another mode must go before the model-only one starts. The failure it names: a claimless ensure
// keeps the default companion, or a claimed one rolls it, so a default pod still serves the box.
func TestEnsureGatekeeperTemplate_ModelOnlyDeletesACompanionOfAnotherModeFirst(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name  string
		fence sandbox.Fence
	}{
		{"claimless", sandbox.Fence{}},
		{"claimed", sandbox.Fence{Epoch: 2, Token: "wake"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			boxID := newBoxID()
			c, kube := newGatekeeperTestClient(t, []byte("gatekeeper-hmac-key"), snapshotChartConfigMap(t, classicConfig), modelOnlyConfigMap(t))
			if _, err := c.EnsureGatekeeperTemplate(ctx, boxID, sandbox.CompanionDefault, neonEnv(""), sandbox.Fence{Epoch: 1, Token: "a"}); err != nil {
				t.Fatal(err)
			}
			old, err := kube.AppsV1().Deployments(testDeployment().Gatekeeper.Namespace).Get(ctx, mustCompanionName(t, boxID), metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			kube.ClearActions()

			if _, err := c.EnsureGatekeeperTemplate(ctx, boxID, sandbox.CompanionModelOnly, neonEnv(""), tc.fence); err != nil {
				t.Fatalf("model-only ensure: %v", err)
			}

			var deletedFirst, created bool
			for _, a := range kube.Actions() {
				if a.GetResource().Resource != "deployments" {
					continue
				}
				switch a := a.(type) {
				case ktesting.DeleteAction:
					deletedFirst = !created
				case ktesting.CreateAction:
					created = true
				case ktesting.PatchAction:
					if a.GetPatchType() == "application/json-patch+json" {
						t.Errorf("the companion template was patched in place: %s", a.GetPatch())
					}
				}
			}
			cur, err := kube.AppsV1().Deployments(testDeployment().Gatekeeper.Namespace).Get(ctx, mustCompanionName(t, boxID), metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if !deletedFirst || !created || cur.UID == old.UID || cur.Spec.Template.Labels[testLabels().GatekeeperModeLabel] != gatekeeperModeModelOnly {
				t.Errorf("deleted first %v, created %v, same object %v, mode %q; want the default companion deleted before a model-only one is created",
					deletedFirst, created, cur.UID == old.UID, cur.Spec.Template.Labels[testLabels().GatekeeperModeLabel])
			}
		})
	}
}

// The failure it names: a default companion created between the mode check and
// the create of a model-only ensure is reused or rolled in place.
func TestEnsureGatekeeperTemplate_ModelOnlyNeverKeepsADefaultCompanionCreatedInTheRace(t *testing.T) {
	ctx := context.Background()
	ns := testDeployment().Gatekeeper.Namespace
	for _, tc := range []struct {
		name    string
		fence   sandbox.Fence
		inserts int
		wantErr error
	}{
		{"claimless", sandbox.Fence{}, 1, nil},
		{"claimed", sandbox.Fence{Epoch: 2, Token: "wake"}, 1, nil},
		{"claimed, on every attempt", sandbox.Fence{Epoch: 2, Token: "wake"}, raiseDiskAttempts, errOtherModeGatekeeper},
	} {
		t.Run(tc.name, func(t *testing.T) {
			boxID := newBoxID()
			other, otherKube := newGatekeeperTestClient(t, []byte("gatekeeper-hmac-key"), snapshotChartConfigMap(t, classicConfig))
			if _, err := other.EnsureGatekeeperTemplate(ctx, boxID, sandbox.CompanionDefault, neonEnv(""), sandbox.Fence{Epoch: 1, Token: "a"}); err != nil {
				t.Fatal(err)
			}
			racer, err := otherKube.AppsV1().Deployments(ns).Get(ctx, mustCompanionName(t, boxID), metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}

			c, kube := newGatekeeperTestClient(t, []byte("gatekeeper-hmac-key"), snapshotChartConfigMap(t, classicConfig), modelOnlyConfigMap(t))
			inserted := 0
			kube.PrependReactor("create", "deployments", func(a ktesting.Action) (bool, runtime.Object, error) {
				if inserted == tc.inserts {
					return false, nil, nil
				}
				inserted++
				d := racer.DeepCopy()
				d.UID = types.UID(fmt.Sprintf("racer-%d", inserted))
				if err := kube.Tracker().Add(d); err != nil {
					return true, nil, err
				}
				return true, nil, apierrors.NewAlreadyExists(appsv1.Resource("deployments"), d.Name)
			})

			_, err = c.EnsureGatekeeperTemplate(ctx, boxID, sandbox.CompanionModelOnly, neonEnv(""), tc.fence)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("model-only ensure = %v, want %v", err, tc.wantErr)
			}
			for _, a := range kube.Actions() {
				if p, ok := a.(ktesting.PatchAction); ok && a.GetResource().Resource == "deployments" && p.GetPatchType() == "application/json-patch+json" {
					t.Errorf("the default companion was rolled in place: %s", p.GetPatch())
				}
			}
			if tc.wantErr != nil {
				return
			}
			if mode := companionPodLabels(t, kube, boxID)[testLabels().GatekeeperModeLabel]; mode != gatekeeperModeModelOnly {
				t.Errorf("companion mode %q after the ensure, want %q", mode, gatekeeperModeModelOnly)
			}
		})
	}
}
