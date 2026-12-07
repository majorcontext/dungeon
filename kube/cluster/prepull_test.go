package cluster

import (
	"context"
	"fmt"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stesting "k8s.io/client-go/testing"
)

const (
	validPrepullDigest1 = "us-central1-docker.pkg.dev/example-project/box-images/web@sha256:" +
		"1111111111111111111111111111111111111111111111111111111111111111"
	validPrepullDigest2 = "us-central1-docker.pkg.dev/example-project/box-images/api@sha256:" +
		"2222222222222222222222222222222222222222222222222222222222222222"
	validPrepullDigest3 = "us-central1-docker.pkg.dev/example-project/box-images/docs@sha256:" +
		"3333333333333333333333333333333333333333333333333333333333333333"
)

const testPriorityClass = "example-warm-low"

func TestBuildPrepullDaemonSet_Shape(t *testing.T) {
	target := PrepullTarget{Repo: "example/frontend", Digest: validPrepullDigest1}
	ds := testLabels().buildPrepullDaemonSet(testNamespace, target, testPriorityClass)

	if ds.Namespace != testNamespace {
		t.Errorf("Namespace = %q, want %q", ds.Namespace, testNamespace)
	}
	if got := ds.Labels[testLabels().PrepullOwnerLabelKey]; got != prepullOwnerLabelValue {
		t.Errorf("owner label = %q, want %q", got, prepullOwnerLabelValue)
	}
	if got := ds.Annotations[testLabels().PrepullDigestAnnotationKey]; got != validPrepullDigest1 {
		t.Errorf("digest annotation = %q, want %q", got, validPrepullDigest1)
	}
	if got := ds.Annotations[testLabels().PrepullRepoAnnotationKey]; got != "example/frontend" {
		t.Errorf("repo annotation = %q, want %q", got, "example/frontend")
	}

	pod := ds.Spec.Template.Spec
	if pod.PriorityClassName != testPriorityClass {
		t.Errorf("PriorityClassName = %q, want %q", pod.PriorityClassName, testPriorityClass)
	}
	if pod.RestartPolicy != corev1.RestartPolicyAlways {
		t.Errorf("RestartPolicy = %q, want %q (required for a DaemonSet pod template)", pod.RestartPolicy, corev1.RestartPolicyAlways)
	}

	if len(pod.InitContainers) != 1 {
		t.Fatalf("InitContainers = %d, want 1", len(pod.InitContainers))
	}
	if pod.InitContainers[0].Image != validPrepullDigest1 {
		t.Errorf("init container image = %q, want the target digest %q", pod.InitContainers[0].Image, validPrepullDigest1)
	}
	if got := pod.InitContainers[0].Command; len(got) != 3 || got[0] != "/bin/sh" || got[1] != "-c" || got[2] != "exit 0" {
		t.Errorf("init container command = %v, want [/bin/sh -c \"exit 0\"]", got)
	}

	if len(pod.Containers) != 1 {
		t.Fatalf("Containers = %d, want 1 (fixed placeholder)", len(pod.Containers))
	}
	if pod.Containers[0].Image == validPrepullDigest1 {
		t.Error("main container image is the target digest; want a fixed placeholder image (a repo_image spawn's image must never run as the DaemonSet's steady-state main container)")
	}
}

func TestEnsurePrepull_RunsUnderRunscOnTheRunscNodes(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	c.Runsc, c.RunscNodeLabels = true, map[string]string{"example/pool": "runsc"}
	spec := PrepullSpec{Targets: []PrepullTarget{{Repo: "example/frontend", Digest: validPrepullDigest1}}, PriorityClassName: testPriorityClass}
	if _, err := c.EnsurePrepull(context.Background(), spec); err != nil {
		t.Fatalf("EnsurePrepull: %v", err)
	}
	live, err := kube.AppsV1().DaemonSets(testNamespace).List(context.Background(), metav1.ListOptions{})
	if err != nil || len(live.Items) != 1 {
		t.Fatalf("list daemonsets: %v, %d items", err, len(live.Items))
	}
	pod := live.Items[0].Spec.Template.Spec
	if pod.RuntimeClassName == nil || *pod.RuntimeClassName != RunscRuntimeClass || pod.NodeSelector["example/pool"] != "runsc" {
		t.Errorf("RuntimeClassName = %v, NodeSelector = %v, want the runsc class on the runsc nodes (the init container runs an untrusted foreign image)", pod.RuntimeClassName, pod.NodeSelector)
	}
}

func TestBuildPrepullDaemonSet_ContainersHardened(t *testing.T) {
	target := PrepullTarget{Repo: "example/frontend", Digest: validPrepullDigest1}
	ds := testLabels().buildPrepullDaemonSet(testNamespace, target, testPriorityClass)
	pod := ds.Spec.Template.Spec

	assertHardened := func(t *testing.T, name string, sc *corev1.SecurityContext) {
		t.Helper()
		if sc == nil {
			t.Fatalf("%s: SecurityContext is nil, want hardened", name)
		}
		if sc.Capabilities == nil || len(sc.Capabilities.Drop) != 1 || sc.Capabilities.Drop[0] != "ALL" {
			t.Errorf("%s: Capabilities = %+v, want Drop=[ALL]", name, sc.Capabilities)
		}
		if sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
			t.Errorf("%s: AllowPrivilegeEscalation = %v, want false", name, sc.AllowPrivilegeEscalation)
		}
		if sc.SeccompProfile == nil || sc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
			t.Errorf("%s: SeccompProfile = %+v, want RuntimeDefault", name, sc.SeccompProfile)
		}
		if sc.RunAsNonRoot != nil {
			t.Errorf("%s: RunAsNonRoot = %v, want unset (a foreign image's declared USER may legitimately be root)", name, *sc.RunAsNonRoot)
		}
	}

	if len(pod.InitContainers) != 1 {
		t.Fatalf("InitContainers = %d, want 1", len(pod.InitContainers))
	}
	assertHardened(t, "init container", pod.InitContainers[0].SecurityContext)

	if len(pod.Containers) != 1 {
		t.Fatalf("Containers = %d, want 1", len(pod.Containers))
	}
	assertHardened(t, "main container", pod.Containers[0].SecurityContext)
}

func TestPrepullObjectName_DeterministicPerDigest(t *testing.T) {
	a1 := testLabels().prepullObjectName(validPrepullDigest1)
	a2 := testLabels().prepullObjectName(validPrepullDigest1)
	if a1 != a2 {
		t.Errorf("prepullObjectName(%q) = %q then %q, want identical", validPrepullDigest1, a1, a2)
	}
	b := testLabels().prepullObjectName(validPrepullDigest2)
	if a1 == b {
		t.Errorf("prepullObjectName collided for two different digests: %q", a1)
	}
}

func TestEnsurePrepull_CreatesOnePerDigest(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	spec := PrepullSpec{
		Targets: []PrepullTarget{
			{Repo: "example/frontend", Digest: validPrepullDigest1},
			{Repo: "example/api", Digest: validPrepullDigest2},
		},
		PriorityClassName: testPriorityClass,
	}

	result, err := c.EnsurePrepull(context.Background(), spec)
	if err != nil {
		t.Fatalf("EnsurePrepull: %v", err)
	}
	if result.Ensured != 2 {
		t.Errorf("result.Ensured = %d, want 2", result.Ensured)
	}
	if result.Pruned != 0 || result.Errors != 0 {
		t.Errorf("result = %+v, want Pruned=0 Errors=0", result)
	}

	live, err := kube.AppsV1().DaemonSets(testNamespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list daemonsets: %v", err)
	}
	if len(live.Items) != 2 {
		t.Fatalf("live DaemonSets = %d, want 2", len(live.Items))
	}
	gotDigests := map[string]bool{}
	for _, ds := range live.Items {
		gotDigests[ds.Annotations[testLabels().PrepullDigestAnnotationKey]] = true
	}
	if !gotDigests[validPrepullDigest1] || !gotDigests[validPrepullDigest2] {
		t.Errorf("live digest annotations = %v, want both targets present", gotDigests)
	}
}

func TestEnsurePrepull_SpecPlacementWinsOverFleet(t *testing.T) {
	c4a := NodePlacement{ComputeClass: computeClassPerformance, MachineFamily: MachineFamilyC4A}
	c, _, kube := newTestClient(t, nil, nil)
	spec := PrepullSpec{
		Targets:           []PrepullTarget{{Repo: "example/frontend", Digest: validPrepullDigest1}},
		PriorityClassName: testPriorityClass,
		Placement:         c4a,
	}

	if _, err := c.EnsurePrepull(context.Background(), spec); err != nil {
		t.Fatalf("EnsurePrepull: %v", err)
	}

	live, err := kube.AppsV1().DaemonSets(testNamespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list daemonsets: %v", err)
	}
	if len(live.Items) != 1 {
		t.Fatalf("live DaemonSets = %d, want 1", len(live.Items))
	}
	selector := live.Items[0].Spec.Template.Spec.NodeSelector
	if got := selector[archNodeSelectorKey]; got != c4a.Arch() {
		t.Errorf("nodeSelector[%s] = %q, want %q (the pre-pull DaemonSet's own placement, not the fleet's)", archNodeSelectorKey, got, c4a.Arch())
	}
}

func TestEnsurePrepull_SpecPlacementUnsetFallsBackToFleet(t *testing.T) {
	c4a := NodePlacement{ComputeClass: computeClassPerformance, MachineFamily: MachineFamilyC4A}
	c, _, kube := newTestClient(t, nil, nil)
	c.Placement = c4a
	spec := PrepullSpec{
		Targets:           []PrepullTarget{{Repo: "example/frontend", Digest: validPrepullDigest1}},
		PriorityClassName: testPriorityClass,
	}

	if _, err := c.EnsurePrepull(context.Background(), spec); err != nil {
		t.Fatalf("EnsurePrepull: %v", err)
	}

	live, err := kube.AppsV1().DaemonSets(testNamespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list daemonsets: %v", err)
	}
	if len(live.Items) != 1 {
		t.Fatalf("live DaemonSets = %d, want 1", len(live.Items))
	}
	selector := live.Items[0].Spec.Template.Spec.NodeSelector
	if got := selector[archNodeSelectorKey]; got != c4a.Arch() {
		t.Errorf("nodeSelector[%s] = %q, want %q (fallback to the fleet's own placement)", archNodeSelectorKey, got, c4a.Arch())
	}
}

func TestEnsurePrepull_DedupesSameDigestAcrossRepos(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	spec := PrepullSpec{
		Targets: []PrepullTarget{
			{Repo: "example/frontend", Digest: validPrepullDigest1},
			{Repo: "example/web-mirror", Digest: validPrepullDigest1},
		},
		PriorityClassName: testPriorityClass,
	}

	result, err := c.EnsurePrepull(context.Background(), spec)
	if err != nil {
		t.Fatalf("EnsurePrepull: %v", err)
	}
	if result.Ensured != 1 {
		t.Errorf("result.Ensured = %d, want 1 (deduped by digest)", result.Ensured)
	}

	live, err := kube.AppsV1().DaemonSets(testNamespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list daemonsets: %v", err)
	}
	if len(live.Items) != 1 {
		t.Fatalf("live DaemonSets = %d, want 1", len(live.Items))
	}
}

func TestEnsurePrepull_SecondCallIsIdempotent(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	spec := PrepullSpec{
		Targets:           []PrepullTarget{{Repo: "example/frontend", Digest: validPrepullDigest1}},
		PriorityClassName: testPriorityClass,
	}

	if _, err := c.EnsurePrepull(context.Background(), spec); err != nil {
		t.Fatalf("first EnsurePrepull: %v", err)
	}
	result, err := c.EnsurePrepull(context.Background(), spec)
	if err != nil {
		t.Fatalf("second EnsurePrepull: %v", err)
	}
	if result.Ensured != 1 {
		t.Errorf("second call result.Ensured = %d, want 1", result.Ensured)
	}

	live, err := kube.AppsV1().DaemonSets(testNamespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list daemonsets: %v", err)
	}
	if len(live.Items) != 1 {
		t.Fatalf("live DaemonSets after two calls = %d, want 1 (no duplicate)", len(live.Items))
	}
}

func TestEnsurePrepull_SecondCallSkipsWriteWhenUnchanged(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	spec := PrepullSpec{
		Targets:           []PrepullTarget{{Repo: "example/frontend", Digest: validPrepullDigest1}},
		PriorityClassName: testPriorityClass,
	}

	if _, err := c.EnsurePrepull(context.Background(), spec); err != nil {
		t.Fatalf("first EnsurePrepull: %v", err)
	}
	kube.ClearActions()

	if _, err := c.EnsurePrepull(context.Background(), spec); err != nil {
		t.Fatalf("second EnsurePrepull: %v", err)
	}

	for _, action := range kube.Actions() {
		if action.GetVerb() == "update" || action.GetVerb() == "patch" {
			t.Errorf("unwanted %s action on unchanged tick: %+v", action.GetVerb(), action)
		}
	}
}

func TestEnsurePrepull_PrunesDigestsNoLongerConfigured(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	first := PrepullSpec{
		Targets: []PrepullTarget{
			{Repo: "example/frontend", Digest: validPrepullDigest1},
			{Repo: "example/api", Digest: validPrepullDigest2},
			{Repo: "example/docs", Digest: validPrepullDigest3},
		},
		PriorityClassName: testPriorityClass,
	}
	if _, err := c.EnsurePrepull(context.Background(), first); err != nil {
		t.Fatalf("first EnsurePrepull: %v", err)
	}

	second := PrepullSpec{
		Targets:           []PrepullTarget{{Repo: "example/frontend", Digest: validPrepullDigest1}},
		PriorityClassName: testPriorityClass,
	}
	result, err := c.EnsurePrepull(context.Background(), second)
	if err != nil {
		t.Fatalf("second EnsurePrepull: %v", err)
	}
	if result.Ensured != 1 {
		t.Errorf("result.Ensured = %d, want 1", result.Ensured)
	}
	if result.Pruned != 2 {
		t.Errorf("result.Pruned = %d, want 2", result.Pruned)
	}

	live, err := kube.AppsV1().DaemonSets(testNamespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list daemonsets: %v", err)
	}
	if len(live.Items) != 1 {
		t.Fatalf("live DaemonSets after prune = %d, want 1", len(live.Items))
	}
	if live.Items[0].Annotations[testLabels().PrepullDigestAnnotationKey] != validPrepullDigest1 {
		t.Errorf("surviving DaemonSet digest = %q, want %q", live.Items[0].Annotations[testLabels().PrepullDigestAnnotationKey], validPrepullDigest1)
	}
}

func TestEnsurePrepull_EmptyTargetsPrunesEverything(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	seed := PrepullSpec{
		Targets:           []PrepullTarget{{Repo: "example/frontend", Digest: validPrepullDigest1}},
		PriorityClassName: testPriorityClass,
	}
	if _, err := c.EnsurePrepull(context.Background(), seed); err != nil {
		t.Fatalf("seed EnsurePrepull: %v", err)
	}

	result, err := c.EnsurePrepull(context.Background(), PrepullSpec{PriorityClassName: testPriorityClass})
	if err != nil {
		t.Fatalf("empty EnsurePrepull: %v", err)
	}
	if result.Pruned != 1 {
		t.Errorf("result.Pruned = %d, want 1", result.Pruned)
	}

	live, err := kube.AppsV1().DaemonSets(testNamespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list daemonsets: %v", err)
	}
	if len(live.Items) != 0 {
		t.Fatalf("live DaemonSets after empty reconcile = %d, want 0", len(live.Items))
	}
}

func TestEnsurePrepull_NeverPrunesUnrelatedDaemonSet(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	otherDS := testLabels().buildPrepullDaemonSet(testNamespace, PrepullTarget{Repo: "x", Digest: validPrepullDigest2}, testPriorityClass)
	otherDS.Name = "unrelated-daemonset"
	delete(otherDS.Labels, testLabels().PrepullOwnerLabelKey)
	delete(otherDS.Spec.Template.Labels, testLabels().PrepullOwnerLabelKey)
	otherDS.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"app": "unrelated"}}
	if _, err := kube.AppsV1().DaemonSets(testNamespace).Create(context.Background(), otherDS, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed unrelated daemonset: %v", err)
	}

	if _, err := c.EnsurePrepull(context.Background(), PrepullSpec{PriorityClassName: testPriorityClass}); err != nil {
		t.Fatalf("EnsurePrepull: %v", err)
	}

	if _, err := kube.AppsV1().DaemonSets(testNamespace).Get(context.Background(), "unrelated-daemonset", metav1.GetOptions{}); err != nil {
		t.Errorf("unrelated daemonset was pruned: %v", err)
	}
}

func TestEnsurePrepull_RejectsTooManyTargets(t *testing.T) {
	c, _, _ := newTestClient(t, nil, nil)
	var targets []PrepullTarget
	for i := 0; i <= MaxPrepullTargets; i++ {
		targets = append(targets, PrepullTarget{Repo: "r", Digest: validPrepullDigest1})
	}

	_, err := c.EnsurePrepull(context.Background(), PrepullSpec{Targets: targets, PriorityClassName: testPriorityClass})
	if err == nil {
		t.Fatal("EnsurePrepull with more than MaxPrepullTargets: err = nil, want an error")
	}
}

func forbiddenErr(verb, resource string) error {
	return apierrors.NewForbidden(schema.GroupResource{Group: "apps", Resource: resource}, "",
		fmt.Errorf("user %q cannot %s resource %q", "system:serviceaccount:example:example-svc", verb, resource))
}

func TestEnsurePrepull_CreateForbidden_SetsForbiddenResult(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	kube.PrependReactor("create", "daemonsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, forbiddenErr("create", "daemonsets")
	})

	result, err := c.EnsurePrepull(context.Background(), PrepullSpec{
		Targets:           []PrepullTarget{{Repo: "example/frontend", Digest: validPrepullDigest1}},
		PriorityClassName: testPriorityClass,
	})
	if err != nil {
		t.Fatalf("EnsurePrepull: %v (a per-object failure must not fail the whole call)", err)
	}
	if !result.Forbidden {
		t.Error("result.Forbidden = false, want true (Create 403'd)")
	}
	if result.Errors != 1 {
		t.Errorf("result.Errors = %d, want 1", result.Errors)
	}
}

func TestEnsurePrepull_ListForbidden_SetsForbiddenResult(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	kube.PrependReactor("list", "daemonsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, forbiddenErr("list", "daemonsets")
	})

	result, err := c.EnsurePrepull(context.Background(), PrepullSpec{PriorityClassName: testPriorityClass})
	if err == nil {
		t.Fatal("EnsurePrepull: err = nil, want the wrapped list error")
	}
	if !result.Forbidden {
		t.Error("result.Forbidden = false, want true (List 403'd)")
	}
}

func TestEnsurePrepull_NonForbiddenErrorLeavesForbiddenFalse(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	kube.PrependReactor("create", "daemonsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewInternalError(fmt.Errorf("etcd unreachable"))
	})

	result, err := c.EnsurePrepull(context.Background(), PrepullSpec{
		Targets:           []PrepullTarget{{Repo: "example/frontend", Digest: validPrepullDigest1}},
		PriorityClassName: testPriorityClass,
	})
	if err != nil {
		t.Fatalf("EnsurePrepull: %v", err)
	}
	if result.Forbidden {
		t.Error("result.Forbidden = true, want false (a non-403 error must not set it)")
	}
	if result.Errors != 1 {
		t.Errorf("result.Errors = %d, want 1", result.Errors)
	}
}
