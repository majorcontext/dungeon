package cluster

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	jsonpatch "gopkg.in/evanphx/json-patch.v4"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/majorcontext/dungeon/sandbox"
)

func versionedPods(t *testing.T, kube *kubefake.Clientset, patches *[]string) {
	podsGVR := corev1.SchemeGroupVersion.WithResource("pods")
	kube.PrependReactor("patch", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		act := a.(ktesting.PatchAction)
		*patches = append(*patches, string(act.GetPatch()))
		cur, err := kube.Tracker().Get(podsGVR, act.GetNamespace(), act.GetName())
		if err != nil {
			return true, nil, err
		}
		raw, _ := json.Marshal(cur)
		patch, err := jsonpatch.DecodePatch(act.GetPatch())
		if err == nil {
			raw, err = patch.Apply(raw)
		}
		if err != nil {
			return true, nil, apierrors.NewInvalid(corev1.SchemeGroupVersion.WithKind("Pod").GroupKind(), act.GetName(), nil)
		}
		pod := &corev1.Pod{}
		if err := json.Unmarshal(raw, pod); err != nil {
			t.Fatal(err)
		}
		pod.ResourceVersion += "1"
		return true, pod, kube.Tracker().Update(podsGVR, pod, act.GetNamespace())
	})
	kube.PrependReactor("delete", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		act := a.(ktesting.DeleteActionImpl)
		cur, err := kube.Tracker().Get(podsGVR, act.GetNamespace(), act.GetName())
		if p := act.DeleteOptions.Preconditions; err == nil && p != nil && p.ResourceVersion != nil && *p.ResourceVersion != cur.(*corev1.Pod).ResourceVersion {
			return true, nil, apierrors.NewConflict(corev1.Resource("pods"), act.GetName(), errors.New("precondition failed"))
		}
		return false, nil, nil
	})
}

func TestRaiseSandboxFence_PatchesOnlyTheReadLabelsAndDefeatsAnEarlierRead(t *testing.T) {
	name, _ := testSandboxName(newBoxID())
	k := testLabels()
	pod := newPodObject(name, "uid-1", corev1.PodRunning, "10.0.0.1")
	pod.ResourceVersion = "10"
	pod.Labels[k.SpawnTokenLabel], pod.Labels[k.ClaimEpochLabel] = "spawn", "3"
	c, _, kube := newTestClient(t, nil, []runtime.Object{pod})
	var patches []string
	versionedPods(t, kube, &patches)

	stale, err := c.getPlainPod(t.Context(), name)
	if err != nil {
		t.Fatal(err)
	}
	gone, err := c.RaiseSandboxFence(t.Context(), name, sandbox.Fence{Epoch: 3, Token: "recovery", Gen: 1})
	if err != nil || gone {
		t.Fatalf("RaiseSandboxFence = %v, %v; want a live pod and no error", gone, err)
	}
	if len(patches) != 1 {
		t.Fatalf("patches = %q; want one", patches)
	}
	var ops []struct {
		Op, Path string
		Value    any
	}
	if err := json.Unmarshal([]byte(patches[0]), &ops); err != nil {
		t.Fatal(err)
	}
	wantLabels := map[string]any{}
	for key, v := range stale.Labels {
		wantLabels[key] = v
	}
	genPath := "/metadata/labels/" + strings.ReplaceAll(k.FenceGenLabel, "/", "~1")
	if len(ops) != 3 || ops[0].Op != "test" || ops[0].Path != "/metadata/uid" || ops[0].Value != string(types.UID("uid-1")) ||
		ops[1].Op != "test" || ops[1].Path != "/metadata/labels" || !reflect.DeepEqual(ops[1].Value, wantLabels) ||
		ops[2].Op != "add" || ops[2].Path != genPath || ops[2].Value != "1" {
		t.Fatalf("patch = %s; want a test of the UID and the read labels, then an add of the generation", patches[0])
	}

	if err := c.deletePlainPod(t.Context(), stale); !apierrors.IsConflict(err) {
		t.Fatalf("delete of the pod read before the raise = %v; want a precondition conflict", err)
	}
	if _, err := c.getPlainPod(t.Context(), name); err != nil {
		t.Fatalf("the pod is gone after a refused delete: %v", err)
	}
}
