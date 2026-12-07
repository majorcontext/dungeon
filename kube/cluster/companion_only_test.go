package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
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
	if !slices.Contains(pol.Spec.PolicyTypes, networkingv1.PolicyTypeEgress) {
		t.Errorf("policy types %v; want Egress, or the egress rule isolates nothing", pol.Spec.PolicyTypes)
	}
	pod, err := kube.CoreV1().Pods(testNamespace).Get(ctx, spec.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if podSel, err := metav1.LabelSelectorAsSelector(&pol.Spec.PodSelector); err != nil || podSel.Empty() || !podSel.Matches(labels.Set(pod.Labels)) {
		t.Errorf("policy pod selector %v (err %v) does not select only the box pod %v", pol.Spec.PodSelector, err, pod.Labels)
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
		nodeOpen      bool
		wantErr, want bool
	}{
		{"serves the model-only config", []byte("gatekeeper-hmac-key"), true, false, false, true},
		{"fails without its ConfigMap", []byte("gatekeeper-hmac-key"), false, false, true, false},
		{"fails without companions", nil, true, false, true, false},
		{"fails without companions or its ConfigMap", nil, false, false, true, false},
		{"fails where the dataplane leaves the node open", []byte("gatekeeper-hmac-key"), true, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			boxID := newBoxID()
			objs := []runtime.Object{snapshotChartConfigMap(t, classicConfig), mldsaChartConfigMap(t)}
			if tc.withCM {
				objs = append(objs, modelOnlyConfigMap(t))
			}
			c, kube := newGatekeeperTestClient(t, tc.key, objs...)
			c.NodeEgressPolicyEnforced = !tc.nodeOpen
			_, err := c.EnsureGatekeeperTemplate(ctx, boxID, template, neonEnv(""), sandbox.Fence{Epoch: 1, Token: "a"})
			if (tc.key == nil || tc.nodeOpen) && !errors.Is(err, ErrModelOnlyUnavailable) {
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

// A companion of another mode must be gone, with its pods, before the one of the asked mode is created. The
// failure it names: an ensure keeps or rolls the companion of the other mode, or creates the new one while the old
// one or its pods still serve the box.
func TestEnsureGatekeeperTemplate_DeletesACompanionOfAnotherModeFirst(t *testing.T) {
	ctx := context.Background()
	ns := testDeployment().Gatekeeper.Namespace
	defer func(p time.Duration) { gatekeeperModePoll = p }(gatekeeperModePoll)
	gatekeeperModePoll = time.Millisecond
	claimed := sandbox.Fence{Epoch: 2, Token: "wake"}
	for _, tc := range []struct {
		name      string
		from, to  sandbox.CompanionTemplate
		fence     sandbox.Fence
		pending   int
		conflicts int
		cancel    bool
	}{
		{"default to model-only, claimless", sandbox.CompanionDefault, sandbox.CompanionModelOnly, sandbox.Fence{}, 0, 0, false},
		{"default to model-only, claimed", sandbox.CompanionDefault, sandbox.CompanionModelOnly, claimed, 0, 0, false},
		{"model-only to default, claimless", sandbox.CompanionModelOnly, sandbox.CompanionDefault, sandbox.Fence{}, 0, 0, false},
		{"model-only to default, claimed", sandbox.CompanionModelOnly, sandbox.CompanionDefault, claimed, 0, 0, false},
		{"waits while the old pods terminate", sandbox.CompanionDefault, sandbox.CompanionModelOnly, claimed, 10, 0, false},
		{"retries a delete that conflicts", sandbox.CompanionDefault, sandbox.CompanionModelOnly, claimed, 0, 1, false},
		{"stops, creating nothing, when cancelled while the old pods terminate", sandbox.CompanionDefault, sandbox.CompanionModelOnly, claimed, 50, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			boxID := newBoxID()
			c, kube := newGatekeeperTestClient(t, []byte("gatekeeper-hmac-key"), snapshotChartConfigMap(t, classicConfig), modelOnlyConfigMap(t))
			if _, err := c.EnsureGatekeeperTemplate(ctx, boxID, tc.from, neonEnv(""), sandbox.Fence{Epoch: 1, Token: "a"}); err != nil {
				t.Fatal(err)
			}
			name := mustCompanionName(t, boxID)
			old, err := kube.AppsV1().Deployments(ns).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			oldPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name + "-old", Namespace: ns, Labels: old.Spec.Template.Labels}}
			if err := kube.Tracker().Add(oldPod); err != nil {
				t.Fatal(err)
			}
			runCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			depGVR, podGVR := appsv1.SchemeGroupVersion.WithResource("deployments"), corev1.SchemeGroupVersion.WithResource("pods")
			var deletes []metav1.DeleteOptions
			var early []string
			conflicts, pending, terminating := tc.conflicts, tc.pending, false
			kube.PrependReactor("delete", "deployments", func(a ktesting.Action) (bool, runtime.Object, error) {
				deletes = append(deletes, a.(ktesting.DeleteActionImpl).DeleteOptions)
				if conflicts > 0 {
					conflicts--
					return true, nil, apierrors.NewConflict(appsv1.Resource("deployments"), name, errors.New("changed"))
				}
				cur, err := kube.Tracker().Get(depGVR, ns, name)
				if err != nil {
					return true, nil, err
				}
				d := cur.(*appsv1.Deployment).DeepCopy()
				now := metav1.Now()
				d.DeletionTimestamp, terminating = &now, true
				if tc.cancel {
					cancel()
				}
				return true, nil, kube.Tracker().Update(depGVR, d, ns)
			})
			kube.PrependReactor("list", "deployments", func(ktesting.Action) (bool, runtime.Object, error) {
				if terminating && pending == 0 {
					_ = kube.Tracker().Delete(podGVR, ns, oldPod.Name)
					_ = kube.Tracker().Delete(depGVR, ns, name)
					terminating = false
				}
				if terminating {
					pending--
				}
				return false, nil, nil
			})
			kube.PrependReactor("create", "deployments", func(ktesting.Action) (bool, runtime.Object, error) {
				_, depErr := kube.Tracker().Get(depGVR, ns, name)
				if _, err := kube.Tracker().Get(podGVR, ns, oldPod.Name); err == nil && apierrors.IsNotFound(depErr) {
					early = append(early, "an old pod")
				}
				return false, nil, nil
			})
			kube.ClearActions()

			_, err = c.EnsureGatekeeperTemplate(runCtx, boxID, tc.to, neonEnv(""), tc.fence)

			if len(early) > 0 {
				t.Errorf("the new companion was created while %v still ran", early)
			}
			for _, o := range deletes {
				if o.PropagationPolicy == nil || *o.PropagationPolicy != metav1.DeletePropagationForeground || o.Preconditions == nil ||
					o.Preconditions.UID == nil || *o.Preconditions.UID != old.UID || o.Preconditions.ResourceVersion == nil || *o.Preconditions.ResourceVersion != old.ResourceVersion {
					t.Errorf("delete options %+v; want foreground propagation under the UID and resourceVersion it read", o)
				}
			}
			if len(deletes) != 1+tc.conflicts {
				t.Errorf("%d deletes, want %d", len(deletes), 1+tc.conflicts)
			}
			for _, a := range kube.Actions() {
				if p, ok := a.(ktesting.PatchAction); ok && a.GetResource().Resource == "deployments" && p.GetPatchType() == "application/json-patch+json" {
					t.Errorf("the companion template was patched in place: %s", p.GetPatch())
				}
			}
			if tc.cancel {
				if !errors.Is(err, context.Canceled) {
					t.Errorf("ensure = %v, want context.Canceled", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ensure: %v", err)
			}
			cur, err := kube.AppsV1().Deployments(ns).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			want := ""
			if tc.to == sandbox.CompanionModelOnly {
				want = gatekeeperModeModelOnly
			}
			if cur.UID == old.UID || cur.Spec.Template.Labels[testLabels().GatekeeperModeLabel] != want {
				t.Errorf("same object %v, mode %q; want a new companion of mode %q", cur.UID == old.UID, cur.Spec.Template.Labels[testLabels().GatekeeperModeLabel], want)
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

// The failure it names: a companion-only box is created where its one egress
// rule is not the only way out of the pod.
func TestCreateSandbox_ACompanionOnlyBoxFailsClosed(t *testing.T) {
	ctx := context.Background()
	allowAll := []networkingv1.NetworkPolicyEgressRule{{To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "0.0.0.0/0"}}}}}
	policy := func(sel map[string]string, types []networkingv1.PolicyType, egress []networkingv1.NetworkPolicyEgressRule) *networkingv1.NetworkPolicy {
		return &networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "site-wide", Namespace: testNamespace},
			Spec:       networkingv1.NetworkPolicySpec{PodSelector: metav1.LabelSelector{MatchLabels: sel}, PolicyTypes: types, Egress: egress},
		}
	}
	egress := []networkingv1.PolicyType{networkingv1.PolicyTypeEgress}
	for _, tc := range []struct {
		name       string
		unenforced bool
		other      *networkingv1.NetworkPolicy
		wantErr    bool
	}{
		{"a dataplane that leaves the node open", true, nil, true},
		{"an allow-all policy with an empty pod selector", false, policy(nil, egress, allowAll), true},
		{"an allow-all policy with no policy types", false, policy(nil, nil, allowAll), true},
		{"an allow-all policy that selects the box", false, policy(map[string]string{testLabels().PlainSandboxLabel: "true"}, egress, allowAll), true},
		{"a policy that only denies egress", false, policy(nil, egress, nil), false},
		{"an allow-all policy on an opt-in label", false, policy(map[string]string{"opt-in": "public"}, egress, allowAll), false},
		{"an ingress-only policy", false, policy(nil, []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}, allowAll), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := bootSpec(t, myToken)
			spec.GatekeeperEgressPort, spec.CompanionOnly = 9080, true
			objs := []runtime.Object{buildPVC(spec.DiskRef, testNamespace, "", 1)}
			if tc.other != nil {
				objs = append(objs, tc.other)
			}
			c, _, kube := newTestClient(t, nil, objs)
			c.NodeEgressPolicyEnforced = !tc.unenforced

			_, err := c.CreateSandbox(ctx, spec)
			if got := errors.Is(err, ErrCompanionOnlyUnenforced); got != tc.wantErr {
				t.Fatalf("CreateSandbox = %v; want refused %v", err, tc.wantErr)
			}
			if _, err := kube.CoreV1().Pods(testNamespace).Get(ctx, spec.Name, metav1.GetOptions{}); tc.wantErr && !apierrors.IsNotFound(err) {
				t.Errorf("a refused box has a pod (get err %v)", err)
			}
		})
	}
}
