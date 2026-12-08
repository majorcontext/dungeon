package cluster

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"

	"github.com/majorcontext/dungeon/sandbox"
)

func TestListPods_ReturnsPhaseAgeAndSchedulingOfThePodsTheSelectorMatches(t *testing.T) {
	created := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	pod := func(name string, labels map[string]string, phase corev1.PodPhase, cond *corev1.PodCondition) *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, Labels: labels, CreationTimestamp: metav1.NewTime(created)}, Status: corev1.PodStatus{Phase: phase}}
		if cond != nil {
			p.Status.Conditions = []corev1.PodCondition{*cond}
		}
		return p
	}
	stuck := &corev1.PodCondition{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: "0/3 nodes are available"}
	c, _, kube := newTestClient(t, nil, []runtime.Object{
		pod("a", map[string]string{"role": "box"}, corev1.PodPending, stuck),
		pod("b", map[string]string{"role": "box"}, corev1.PodRunning, nil),
		pod("c", map[string]string{"role": "other"}, corev1.PodPending, stuck),
	})
	got, err := c.ListPods(context.Background(), "role=box")
	if err != nil {
		t.Fatalf("ListPods: %v", err)
	}
	var lists int
	for _, a := range kube.Actions() {
		switch {
		case a.Matches("list", "pods"):
			lists++
			if sel := a.(ktesting.ListAction).GetListRestrictions().Labels.String(); sel != "role=box" {
				t.Errorf("list selector = %q, want role=box", sel)
			}
		case a.Matches("get", "pods"):
			t.Errorf("per-pod read %v, want one list call only", a)
		}
	}
	if lists != 1 {
		t.Fatalf("pods list actions = %d, want 1", lists)
	}
	if len(got) != 2 {
		t.Fatalf("ListPods = %d pods, want 2 matching the selector", len(got))
	}
	byName := map[string]sandbox.PodState{}
	for _, p := range got {
		byName[p.Name] = p
	}
	a, b := byName["a"], byName["b"]
	if a.Phase != "Pending" || !a.Created.Equal(created) || !a.Unschedulable || a.Message != "0/3 nodes are available" {
		t.Errorf("pending pod = %+v, want Pending, created %v, unschedulable with the message", a, created)
	}
	if b.Phase != "Running" || b.Unschedulable {
		t.Errorf("running pod = %+v, want Running and schedulable", b)
	}
}
