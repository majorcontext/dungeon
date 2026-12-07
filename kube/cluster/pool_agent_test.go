package cluster

import (
	"context"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	ktesting "k8s.io/client-go/testing"

	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/vocab"
)

func poolAgentSecrets(t *testing.T, kube kubernetes.Interface, pool string) []corev1.Secret {
	t.Helper()
	list, err := kube.CoreV1().Secrets(testNamespace).List(context.Background(), metav1.ListOptions{LabelSelector: testLabels().PoolAgentLabel + "=" + pool})
	if err != nil {
		t.Fatalf("list pool agent secrets: %v", err)
	}
	return list.Items
}

func TestPoolAgentAccess_ReturnsTheAccessItsPodMounts(t *testing.T) {
	ctx := context.Background()
	c, _, kube := newTestClient(t, nil, nil)
	name := poolAgentSecretName("pool1", hex64)
	if err := c.ensurePoolAgentSecret(ctx, "pool1", name); err != nil {
		t.Fatal(err)
	}
	secret := poolAgentSecrets(t, kube, "pool1")[0]
	volume, _ := testPod().poolAgentVolume(secret.Name)
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "replica-1"}, Spec: corev1.PodSpec{Volumes: []corev1.Volume{volume}}}
	access, err := c.poolAgentAccess(ctx, pod)
	if err != nil {
		t.Fatal(err)
	}
	want, err := testPoolAgents{}.Derive(sandbox.Secret(secret.Data["seed"]))
	if err != nil {
		t.Fatal(err)
	}
	if access == nil || access.Pin != want.Access.Pin || string(access.Token.Reveal()) != string(want.Access.Token.Reveal()) {
		t.Error("access is not the access of the secret its pod mounts")
	}
	if access, err := c.poolAgentAccess(ctx, &corev1.Pod{}); err != nil || access != nil {
		t.Errorf("a pod without the pool-agent volume returned access %v, err %v", access, err)
	}
}

func TestFreeWarmPlaceholder_DeletesOnlyAFittingPoolOwnedPlaceholderFenced(t *testing.T) {
	const small, large = "example-warmpool-small", "example-warmpool-large"
	placeholder := func(name, pool, cpu, mem string, mutate func(*corev1.Pod)) *corev1.Pod {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, UID: types.UID(name + "-uid"), ResourceVersion: "5",
				Labels:          map[string]string{testLabels().WarmPoolLabelKey: pool},
				OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: name + "-rs"}}},
			Spec: corev1.PodSpec{NodeName: "node-" + name, Containers: []corev1.Container{{Name: sandboxContainerName, Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}}}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		if mutate != nil {
			mutate(pod)
		}
		return pod
	}
	cases := []struct {
		name  string
		pods  []*corev1.Pod
		class vocab.SizeClass
		want  string
	}{
		{"prefers the first pool that fits", []*corev1.Pod{placeholder("s1", small, "3", "11Gi", nil), placeholder("l1", large, "7", "24Gi", nil)}, vocab.SizeClassSmall, "s1"},
		{"falls through to a larger pool", []*corev1.Pod{placeholder("s1", small, "3", "11Gi", nil), placeholder("l1", large, "7", "24Gi", nil)}, vocab.SizeClassLarge, "l1"},
		{"skips a pod carrying a box ID", []*corev1.Pod{placeholder("s1", small, "3", "11Gi", func(p *corev1.Pod) { p.Labels[testLabels().BoxIDLabel] = "box_1" })}, vocab.SizeClassSmall, ""},
		{"skips a pod that is not running", []*corev1.Pod{placeholder("s1", small, "3", "11Gi", func(p *corev1.Pod) { p.Status.Phase = corev1.PodPending })}, vocab.SizeClassSmall, ""},
		{"skips a pod whose warm disk a box claimed", []*corev1.Pod{placeholder("s1", small, "3", "11Gi", nil)}, vocab.SizeClassSmall, ""},
		{"skips a pod on a node a golden replica cannot use", []*corev1.Pod{placeholder("s1", small, "3", "11Gi", func(p *corev1.Pod) { p.Spec.NodeName = "n-x" })}, vocab.SizeClassSmall, ""},
		{"skips a pod whose pool label differs", []*corev1.Pod{placeholder("s1", small, "3", "11Gi", func(p *corev1.Pod) { p.Labels[testLabels().WarmPoolLabelKey] = "other" })}, vocab.SizeClassSmall, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			objs := make([]runtime.Object, 0, len(tc.pods))
			for _, p := range tc.pods {
				objs = append(objs, p)
			}
			c, _, kube := newTestClient(t, nil, objs)
			c.Runsc, c.RunscNodeLabels = true, map[string]string{"example/pool": "runsc"}
			for _, p := range tc.pods {
				node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: p.Spec.NodeName, Labels: map[string]string{testLabels().RunscReadyLabel: "true", "example/pool": "runsc", archNodeSelectorKey: ArchAmd64}}}
				if p.Spec.NodeName == "n-x" {
					node.Labels = nil
				}
				if _, err := kube.CoreV1().Nodes().Create(context.Background(), node, metav1.CreateOptions{}); err != nil {
					t.Fatalf("seed node: %v", err)
				}
			}
			if strings.Contains(tc.name, "warm disk") {
				ctx := context.Background()
				_, _ = kube.CoreV1().PersistentVolumeClaims(testNamespace).Create(ctx, &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "s1-warmdisk", Namespace: testNamespace}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv1"}}, metav1.CreateOptions{})
				_, _ = kube.CoreV1().PersistentVolumes().Create(ctx, &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv1", Labels: map[string]string{testLabels().WarmDiskClaimedByLabel: "box_1"}}, Spec: corev1.PersistentVolumeSpec{ClaimRef: &corev1.ObjectReference{Name: "s1-warmdisk", Namespace: testNamespace}}}, metav1.CreateOptions{})
			}
			var gotUID, gotRV string
			kube.PrependReactor("delete", "pods", func(action ktesting.Action) (bool, runtime.Object, error) {
				if pre := action.(ktesting.DeleteActionImpl).DeleteOptions.Preconditions; pre != nil {
					gotUID, gotRV = string(*pre.UID), *pre.ResourceVersion
				}
				return false, nil, nil
			})
			got, err := c.FreeWarmPlaceholder(context.Background(), PlaceholderRequest{Pools: []string{small, large}, Class: tc.class})
			if err != nil {
				t.Fatalf("FreeWarmPlaceholder: %v", err)
			}
			if got != tc.want {
				t.Fatalf("freed = %q, want %q", got, tc.want)
			}
			if tc.want != "" && (gotUID != tc.want+"-uid" || gotRV != "5") {
				t.Errorf("delete preconditions = {%q %q}, want {%s-uid 5}", gotUID, gotRV, tc.want)
			}
		})
	}
}

func TestPendingForCapacity(t *testing.T) {
	pending := func(node, reason, msg string) *corev1.Pod {
		return &corev1.Pod{Spec: corev1.PodSpec{NodeName: node}, Status: corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{
			{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: reason, Message: msg}}}}
	}
	cases := []struct {
		name string
		pod  *corev1.Pod
		want bool
	}{
		{"no room", pending("", corev1.PodReasonUnschedulable, "0/15 nodes are available: 3 Insufficient cpu."), true},
		{"pod slots", pending("", corev1.PodReasonUnschedulable, "0/15 nodes are available: 3 Too many pods."), true},
		{"volume wait", pending("", corev1.PodReasonUnschedulable, "0/15 nodes are available: 1 node(s) didn't find available persistent volumes to bind."), false},
		{"already placed", pending("n1", corev1.PodReasonUnschedulable, "Insufficient cpu"), false},
		{"running", &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodRunning}}, false},
	}
	for _, tc := range cases {
		if got := pendingForCapacity(tc.pod); got != tc.want {
			t.Errorf("%s: pendingForCapacity = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestClaimWarmDisk_FencesThePlaceholderPod(t *testing.T) {
	const podName, pvName = "ph-a", "pv-a"
	candidate := WarmDiskCandidate{PodName: podName, NodeName: "node-a", PVCName: podName + "-warmdisk", PVName: pvName, PodUID: "uid-a"}
	deleting := metav1.Now()
	cases := []struct {
		name     string
		mutate   func(*corev1.Pod)
		conflict bool
		want     bool
	}{
		{"patches the pod at its read resourceVersion", nil, false, true},
		{"a conflicting patch loses the candidate", nil, true, false},
		{"a deleting pod loses the candidate", func(p *corev1.Pod) { p.DeletionTimestamp = &deleting }, false, false},
		{"a recreated pod loses the candidate", func(p *corev1.Pod) { p.UID = "uid-b" }, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: testNamespace, UID: "uid-a", ResourceVersion: "9"}}
			if tc.mutate != nil {
				tc.mutate(pod)
			}
			c, _, kube := newTestClient(t, nil, []runtime.Object{pod, newCandidatePVC(candidate.PVCName, pvName, nil), claimedBy(newAttachedPV(pvName), candidate.PVCName)})
			var patch string
			kube.PrependReactor("patch", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
				patch = string(a.(ktesting.PatchAction).GetPatch())
				if tc.conflict {
					return true, nil, apierrors.NewConflict(corev1.Resource("pods"), podName, errors.New("stale"))
				}
				return false, nil, nil
			})
			ok, err := c.ClaimWarmDisk(context.Background(), candidate, "box_a", "bx-a", "example-hyperdisk-balanced", 50)
			if err != nil || ok != tc.want {
				t.Fatalf("ClaimWarmDisk = %v, %v; want %v, nil", ok, err, tc.want)
			}
			if tc.want && !strings.Contains(patch, `"resourceVersion":"9"`) {
				t.Errorf("patch = %s, want it fenced on resourceVersion 9", patch)
			}
			pv, _ := kube.CoreV1().PersistentVolumes().Get(context.Background(), pvName, metav1.GetOptions{})
			if claimed := pv.Labels[testLabels().WarmDiskClaimedByLabel] != ""; claimed != tc.want {
				t.Errorf("pv claimed = %v, want %v", claimed, tc.want)
			}
		})
	}
}
