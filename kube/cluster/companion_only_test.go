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
	ktesting "k8s.io/client-go/testing"

	"github.com/majorcontext/dungeon/sandbox"
)

var restrictedModes = []string{"model-only", "allowlist"}

func otherRestricted(mode string) string {
	if mode == restrictedModes[0] {
		return restrictedModes[1]
	}
	return restrictedModes[0]
}

func restrictedConfig(mode string) string {
	return "network: {policy: strict, allow: [" + mode + ".example.test]}\n"
}

func restrictedConfigMap(t *testing.T, mode string) *corev1.ConfigMap {
	t.Helper()
	cm := snapshotChartConfigMap(t, restrictedConfig(mode))
	cm.Name = testDeployment().RestrictedCompanions[mode]
	return cm
}

func restrictedConfigMaps(t *testing.T) []runtime.Object {
	t.Helper()
	var objs []runtime.Object
	for _, mode := range restrictedModes {
		objs = append(objs, restrictedConfigMap(t, mode))
	}
	return objs
}

func TestCreateSandbox_ACompanionOnlyBoxReachesOnlyItsOwnCompanionOfItsMode(t *testing.T) {
	for _, mode := range restrictedModes {
		t.Run(mode, func(t *testing.T) { companionOnlyReachesOnlyItsOwnMode(t, mode) })
	}
}

func companionOnlyReachesOnlyItsOwnMode(t *testing.T, mode string) {
	ctx := context.Background()
	spec := bootSpec(t, myToken)
	spec.GatekeeperEgressPort, spec.CompanionOnly = 9080, mode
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
		{"its own companion of its mode", contractBoxID, sandbox.CompanionTemplate(mode), true},
		{"its own default companion", contractBoxID, sandbox.CompanionDefault, false},
		{"its own companion of another restricted mode", contractBoxID, sandbox.CompanionTemplate(otherRestricted(mode)), false},
		{"the companion of its mode of another box", newBoxID(), sandbox.CompanionTemplate(mode), false},
	} {
		gk, gkube := newGatekeeperTestClient(t, []byte("gatekeeper-hmac-key"), append(restrictedConfigMaps(t), snapshotChartConfigMap(t, classicConfig))...)
		if _, err := gk.EnsureGatekeeperTemplate(ctx, tc.box, tc.template, neonEnv(""), sandbox.Fence{Epoch: 1, Token: "a"}); err != nil {
			t.Fatalf("%s: EnsureGatekeeperTemplate: %v", tc.name, err)
		}
		if got := sel.Matches(labels.Set(dep(t, gkube, tc.box).Spec.Template.Labels)); got != tc.want {
			t.Errorf("selector %v matches %s = %v, want %v", sel, tc.name, got, tc.want)
		}
	}
}

func TestEnsureGatekeeperTemplate_RestrictedNeverFallsBack(t *testing.T) {
	for _, mode := range restrictedModes {
		t.Run(mode, func(t *testing.T) { restrictedNeverFallsBack(t, mode) })
	}
}

func restrictedNeverFallsBack(t *testing.T, mode string) {
	ctx := context.Background()
	for _, tc := range []struct {
		name        string
		mode        string
		key         []byte
		withCM      bool
		nodeOpen    bool
		builtinMode bool
		want        bool
		unavailable bool
	}{
		{"serves the config of its mode", mode, []byte("gatekeeper-hmac-key"), true, false, false, true, false},
		{"fails without its ConfigMap while another mode has one", mode, []byte("gatekeeper-hmac-key"), false, false, false, false, false},
		{"fails without companions", mode, nil, true, false, false, false, true},
		{"fails on a site that has not verified egress policy covers the node", mode, []byte("gatekeeper-hmac-key"), true, true, false, false, true},
		{"fails for a mode that is not registered", "unregistered", []byte("gatekeeper-hmac-key"), true, false, false, false, true},
		{"fails while a built-in template name is registered as a mode", mode, []byte("gatekeeper-hmac-key"), true, false, true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			boxID := newBoxID()
			objs := []runtime.Object{snapshotChartConfigMap(t, classicConfig), mldsaChartConfigMap(t), restrictedConfigMap(t, otherRestricted(mode))}
			if tc.withCM {
				objs = append(objs, restrictedConfigMap(t, mode))
			}
			c, kube := newGatekeeperTestClient(t, tc.key, objs...)
			c.NodeEgressPolicyEnforced = !tc.nodeOpen
			if tc.builtinMode {
				c.Deployment.RestrictedCompanions = map[string]string{mode: testDeployment().RestrictedCompanions[mode], string(sandbox.CompanionCacheOnly): "companion-cache"}
			}
			template, err := sandbox.EgressSpec{Restricted: tc.mode, CacheOnly: true, MLDSA: true}.Template()
			if err != nil {
				t.Fatal(err)
			}
			_, err = c.EnsureGatekeeperTemplate(ctx, boxID, template, neonEnv(""), sandbox.Fence{Epoch: 1, Token: "a"})
			if errors.Is(err, ErrRestrictedUnavailable) != tc.unavailable {
				t.Errorf("err = %v, want ErrRestrictedUnavailable %v", err, tc.unavailable)
			}
			deps, lerr := kube.AppsV1().Deployments(testDeployment().Gatekeeper.Namespace).List(ctx, metav1.ListOptions{})
			if lerr != nil {
				t.Fatal(lerr)
			}
			if (err == nil) != tc.want || (len(deps.Items) == 1) != tc.want {
				t.Fatalf("err %v, %d companions; want a companion %v", err, len(deps.Items), tc.want)
			}
			if tc.want {
				if got, _ := companionConfig(t, kube, mustCompanionName(t, boxID)); got != restrictedConfig(mode) {
					t.Errorf("frozen config = %q, want the one of mode %q", got, mode)
				}
				if got := dep(t, kube, boxID).Spec.Template.Labels[testLabels().GatekeeperModeLabel]; got != mode {
					t.Errorf("mode label = %q, want %q", got, mode)
				}
			}
		})
	}
}

// The failure it names: an ensure keeps or rolls a companion of the other mode, even one that a concurrent ensure
// creates, or creates the new one while old pods still serve the box.
func TestEnsureGatekeeperTemplate_DeletesACompanionOfAnotherModeFirst(t *testing.T) {
	for _, mode := range restrictedModes {
		t.Run(mode, func(t *testing.T) {
			deletesACompanionOfAnotherModeFirst(t, sandbox.CompanionTemplate(mode), sandbox.CompanionTemplate(otherRestricted(mode)))
		})
	}
}

func deletesACompanionOfAnotherModeFirst(t *testing.T, restricted, other sandbox.CompanionTemplate) {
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
		racers    int
		wantErr   error
	}{
		{"restricted to default, claimless", restricted, sandbox.CompanionDefault, sandbox.Fence{}, 0, 0, 0, nil},
		{"restricted to default, claimed", restricted, sandbox.CompanionDefault, claimed, 0, 0, 0, nil},
		{"another restricted mode to this one", other, restricted, claimed, 0, 0, 0, nil},
		{"waits while the old pods terminate", sandbox.CompanionDefault, restricted, claimed, 10, 0, 0, nil},
		{"retries a delete that conflicts", sandbox.CompanionDefault, restricted, claimed, 0, 1, 0, nil},
		{"stops, creating nothing, when cancelled while the old pods terminate", sandbox.CompanionDefault, restricted, claimed, 50, 0, 0, context.Canceled},
		{"replaces a default companion that appears at the create, claimless", sandbox.CompanionDefault, restricted, sandbox.Fence{}, 0, 0, 1, nil},
		{"replaces a default companion that appears at the create, claimed", sandbox.CompanionDefault, restricted, claimed, 0, 0, 1, nil},
		{"fails when one appears at every create", sandbox.CompanionDefault, restricted, claimed, 0, 0, raiseDiskAttempts, errOtherModeGatekeeper},
	} {
		t.Run(tc.name, func(t *testing.T) {
			boxID := newBoxID()
			c, kube := newGatekeeperTestClient(t, []byte("gatekeeper-hmac-key"), append(restrictedConfigMaps(t), snapshotChartConfigMap(t, classicConfig))...)
			if _, err := c.EnsureGatekeeperTemplate(ctx, boxID, tc.from, neonEnv(""), sandbox.Fence{Epoch: 1, Token: "a"}); err != nil {
				t.Fatal(err)
			}
			name := mustCompanionName(t, boxID)
			old := dep(t, kube, boxID)
			oldPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name + "-old", Namespace: ns, Labels: old.Spec.Template.Labels}}
			if err := kube.Tracker().Add(oldPod); err != nil {
				t.Fatal(err)
			}
			runCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			depGVR, podGVR := appsv1.SchemeGroupVersion.WithResource("deployments"), corev1.SchemeGroupVersion.WithResource("pods")
			var deletes []metav1.DeleteOptions
			var early, stale []string
			conflicts, pending, racers, terminating := tc.conflicts, tc.pending, tc.racers, false
			kube.PrependReactor("delete", "deployments", func(a ktesting.Action) (bool, runtime.Object, error) {
				o := a.(ktesting.DeleteActionImpl).DeleteOptions
				deletes = append(deletes, o)
				cur, _ := kube.Tracker().Get(depGVR, ns, name)
				d := cur.(*appsv1.Deployment).DeepCopy()
				if p := o.Preconditions; p == nil || p.UID == nil || *p.UID != d.UID || p.ResourceVersion == nil || *p.ResourceVersion != d.ResourceVersion {
					stale = append(stale, fmt.Sprintf("%+v against UID %s resourceVersion %q", p, d.UID, d.ResourceVersion))
				}
				if conflicts > 0 {
					conflicts--
					return true, nil, apierrors.NewConflict(appsv1.Resource("deployments"), name, errors.New("changed"))
				}
				now := metav1.Now()
				d.DeletionTimestamp, terminating = &now, true
				if tc.wantErr == context.Canceled {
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
				if racers == 0 || !apierrors.IsNotFound(depErr) {
					return false, nil, nil
				}
				racers--
				racer := old.DeepCopy()
				racer.UID, racer.Spec.Template.Labels = types.UID(fmt.Sprintf("racer-%d", racers)), map[string]string{}
				return true, nil, errors.Join(kube.Tracker().Add(racer), apierrors.NewAlreadyExists(appsv1.Resource("deployments"), name))
			})
			kube.ClearActions()

			_, err := c.EnsureGatekeeperTemplate(runCtx, boxID, tc.to, neonEnv(""), tc.fence)

			if len(early) > 0 {
				t.Errorf("the new companion was created while %v still ran", early)
			}
			if len(stale) > 0 {
				t.Errorf("delete preconditions %v; want the UID and resourceVersion of the Deployment deleted", stale)
			}
			for _, o := range deletes {
				if o.PropagationPolicy == nil || *o.PropagationPolicy != metav1.DeletePropagationForeground {
					t.Errorf("delete options %+v; want foreground propagation", o)
				}
			}
			for _, a := range kube.Actions() {
				if p, ok := a.(ktesting.PatchAction); ok && a.GetResource().Resource == "deployments" && p.GetPatchType() == "application/json-patch+json" {
					t.Errorf("the companion template was patched in place: %s", p.GetPatch())
				}
			}
			if !errors.Is(err, tc.wantErr) || (tc.wantErr == nil) != (err == nil) {
				t.Fatalf("ensure = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr != nil {
				return
			}
			cur, want := dep(t, kube, boxID), ""
			if tc.to.Restricted() {
				want = string(tc.to)
			}
			if cur.UID == old.UID || cur.Spec.Template.Labels[testLabels().GatekeeperModeLabel] != want {
				t.Errorf("same object %v, mode %q; want a new companion of mode %q", cur.UID == old.UID, cur.Spec.Template.Labels[testLabels().GatekeeperModeLabel], want)
			}
		})
	}
}

// The failure it names: a companion-only box runs where its one egress rule is not the only way out of the pod.
func TestCreateSandbox_ACompanionOnlyBoxFailsClosed(t *testing.T) {
	for _, mode := range restrictedModes {
		t.Run(mode, func(t *testing.T) { companionOnlyFailsClosed(t, mode) })
	}
}

func companionOnlyFailsClosed(t *testing.T, mode string) {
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
		reuse      bool
	}{
		{"a dataplane that leaves the node open", true, nil, true, false},
		{"an allow-all policy with an empty pod selector", false, policy(nil, egress, allowAll), true, false},
		{"an allow-all policy with no policy types", false, policy(nil, nil, allowAll), true, false},
		{"an allow-all policy that selects the box", false, policy(map[string]string{testLabels().PlainSandboxLabel: "true"}, egress, allowAll), true, false},
		{"a policy that only denies egress", false, policy(nil, egress, nil), false, false},
		{"an allow-all policy on an opt-in label", false, policy(map[string]string{"opt-in": "public"}, egress, allowAll), false, false},
		{"a pod of the same attempt that carries an opt-in label", false, policy(map[string]string{"opt-in": "public"}, egress, allowAll), true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := bootSpec(t, myToken)
			spec.GatekeeperEgressPort, spec.CompanionOnly = 9080, mode
			objs := []runtime.Object{buildPVC(spec.DiskRef, testNamespace, "", 1)}
			if tc.other != nil {
				objs = append(objs, tc.other)
			}
			c, _, kube := newTestClient(t, nil, objs)
			c.NodeEgressPolicyEnforced = !tc.unenforced
			pods := kube.CoreV1().Pods(testNamespace)
			var held *corev1.Pod
			if tc.reuse {
				first := spec
				first.CompanionOnly, first.PodLabels = "", mergeStrings(spec.PodLabels, map[string]string{"opt-in": "public"})
				if _, err := c.CreateSandbox(ctx, first); err != nil {
					t.Fatal(err)
				}
				p, err := pods.Get(ctx, spec.Name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: testLabels().AttachLeaseAnnotation}}
				if held, err = pods.Update(ctx, p, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			}

			if _, err := c.CreateSandbox(ctx, spec); errors.Is(err, ErrCompanionOnlyUnenforced) != tc.wantErr {
				t.Fatalf("CreateSandbox = %v; want refused %v", err, tc.wantErr)
			}
			if !tc.wantErr {
				return
			}
			list, err := pods.List(ctx, metav1.ListOptions{})
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case held == nil && len(list.Items) != 0:
				t.Errorf("a refused create left %d pods", len(list.Items))
			case held == nil:
				if secrets, err := kube.CoreV1().Secrets(testNamespace).List(ctx, metav1.ListOptions{}); err != nil || len(secrets.Items) != 0 {
					t.Errorf("a refused create left secrets %v (err %v)", secrets, err)
				}
			case held != nil && (len(list.Items) != 1 || list.Items[0].UID != held.UID || len(list.Items[0].Spec.SchedulingGates) == 0):
				t.Errorf("a refused reuse left %d pods, the first %v; want only the held pod %s, still gated", len(list.Items), podUIDAndGates(list.Items), held.UID)
			}
		})
	}
}

func podUIDAndGates(pods []corev1.Pod) string {
	if len(pods) == 0 {
		return "none"
	}
	return fmt.Sprintf("UID %q gates %v", pods[0].UID, pods[0].Spec.SchedulingGates)
}

// The failure it names: a create for a mode that the client does not register, or under a registry that names a
// built-in template, makes an object before it is refused.
func TestCreateSandbox_RefusesAnUnregisteredModeBeforeAnyObject(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		mode     string
		registry map[string]string
	}{
		{"an unregistered mode", "unregistered", testDeployment().RestrictedCompanions},
		{"a built-in template name", string(sandbox.CompanionCacheOnly), testDeployment().RestrictedCompanions},
		{"a registry that names a built-in template", restrictedModes[0], map[string]string{restrictedModes[0]: "companion-model", string(sandbox.CompanionMLDSA): "companion-mldsa"}},
		{"a registry with a mode that is not a label value", restrictedModes[0], map[string]string{restrictedModes[0]: "companion-model", "not a label": "companion-other"}},
		{"a registry with a mode that names no ConfigMap", restrictedModes[0], map[string]string{restrictedModes[0]: ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := bootSpec(t, myToken)
			spec.GatekeeperEgressPort, spec.CompanionOnly = 9080, tc.mode
			c, _, kube := newTestClient(t, nil, []runtime.Object{buildPVC(spec.DiskRef, testNamespace, "", 1)})
			c.Deployment.RestrictedCompanions = tc.registry
			kube.ClearActions()

			if _, err := c.CreateSandbox(ctx, spec); !errors.Is(err, ErrRestrictedUnavailable) {
				t.Fatalf("CreateSandbox = %v, want ErrRestrictedUnavailable", err)
			}
			for _, a := range kube.Actions() {
				if v := a.GetVerb(); v != "get" && v != "list" && v != "watch" {
					t.Errorf("a refused create made a %s of %s", v, a.GetResource().Resource)
				}
			}
		})
	}
}
