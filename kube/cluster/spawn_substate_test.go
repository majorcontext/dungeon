package cluster

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/majorcontext/dungeon/sandbox"
)

func TestClassifyLiveScheduling_TriggeredScaleUpWins(t *testing.T) {
	events := []corev1.Event{
		newEvent("e1", eventReasonFailedScheduling, time.Now(), time.Now()),
		newEvent("e2", eventReasonTriggeredScaleUp, time.Now(), time.Now()),
	}
	substate, detail := classifyLiveScheduling(events)
	if substate != sandbox.ScheduleOutcomeTriggeredScaleUp {
		t.Errorf("substate = %q, want %q", substate, sandbox.ScheduleOutcomeTriggeredScaleUp)
	}
	if detail != "" {
		t.Errorf("detail = %q, want empty (TriggeredScaleUp carries no message)", detail)
	}
}

func TestClassifyLiveScheduling_FailedSchedulingCarriesMessageAsDetail(t *testing.T) {
	e := newEvent("e1", eventReasonFailedScheduling, time.Now(), time.Now())
	e.Message = "0/3 nodes are available: 3 Insufficient cpu."
	substate, detail := classifyLiveScheduling([]corev1.Event{e})
	if substate != sandbox.ScheduleOutcomePreemptionOrWait {
		t.Errorf("substate = %q, want %q", substate, sandbox.ScheduleOutcomePreemptionOrWait)
	}
	if detail != e.Message {
		t.Errorf("detail = %q, want %q", detail, e.Message)
	}
}

func TestClassifyLiveScheduling_NoInformativeEventsIsUnknown(t *testing.T) {
	substate, detail := classifyLiveScheduling(nil)
	if substate != sandbox.ScheduleOutcomeUnknown {
		t.Errorf("substate = %q, want %q", substate, sandbox.ScheduleOutcomeUnknown)
	}
	if detail != "" {
		t.Errorf("detail = %q, want empty", detail)
	}
}

func TestDiskAttachedAt_FindsSuccessfulAttachVolume(t *testing.T) {
	at := time.Now()
	events := []corev1.Event{
		newEvent("e1", eventReasonScheduled, at.Add(-time.Second), at.Add(-time.Second)),
		newEvent("e2", eventReasonSuccessfulAttachVolume, at, at),
	}
	got, ok := diskAttachedAt(events)
	if !ok {
		t.Fatal("diskAttachedAt: ok = false, want true")
	}
	if !got.Equal(at) {
		t.Errorf("diskAttachedAt = %v, want %v", got, at)
	}
}

func TestDiskAttachedAt_NoneObservedReturnsFalse(t *testing.T) {
	_, ok := diskAttachedAt([]corev1.Event{newEvent("e1", eventReasonScheduled, time.Now(), time.Now())})
	if ok {
		t.Error("diskAttachedAt: ok = true, want false (no SuccessfulAttachVolume event)")
	}
}

func TestPullWindow_ObservesPullingAndPulled(t *testing.T) {
	start := time.Now()
	end := start.Add(3 * time.Second)
	events := []corev1.Event{
		newEvent("e1", eventReasonPulling, start, start),
		newEvent("e2", eventReasonPulled, end, end),
	}
	gotStart, gotEnd, sawPulling, sawPulled := pullWindow(events)
	if !sawPulling || !sawPulled {
		t.Fatalf("sawPulling=%v sawPulled=%v, want true/true", sawPulling, sawPulled)
	}
	if !gotStart.Equal(start) || !gotEnd.Equal(end) {
		t.Errorf("window = [%v, %v], want [%v, %v]", gotStart, gotEnd, start, end)
	}
}

func TestPullWindow_OnlyPullingObservedMeansStillPulling(t *testing.T) {
	events := []corev1.Event{newEvent("e1", eventReasonPulling, time.Now(), time.Now())}
	_, _, sawPulling, sawPulled := pullWindow(events)
	if !sawPulling || sawPulled {
		t.Errorf("sawPulling=%v sawPulled=%v, want true/false", sawPulling, sawPulled)
	}
}

func TestPullWindow_NoEventsObservesNeither(t *testing.T) {
	_, _, sawPulling, sawPulled := pullWindow(nil)
	if sawPulling || sawPulled {
		t.Errorf("sawPulling=%v sawPulled=%v, want false/false", sawPulling, sawPulled)
	}
}

func TestMainContainerRunningState_TrueWithStartedAtWhenRunning(t *testing.T) {
	startedAt := time.Now()
	pod := &corev1.Pod{Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{
		{State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(startedAt)}}},
	}}}
	at, running := mainContainerRunningState(pod)
	if !running {
		t.Fatal("running = false, want true")
	}
	if !at.Equal(startedAt) {
		t.Errorf("at = %v, want %v", at, startedAt)
	}
}

func TestMainContainerRunningState_FalseWhenWaiting(t *testing.T) {
	pod := &corev1.Pod{Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{
		{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}},
	}}}
	if _, running := mainContainerRunningState(pod); running {
		t.Error("running = true, want false")
	}
}

func TestMainContainerRunningState_NilPodIsFalse(t *testing.T) {
	if _, running := mainContainerRunningState(nil); running {
		t.Error("running(nil) = true, want false")
	}
}

func TestPodStatusConditionTransitionTime_FindsTrueCondition(t *testing.T) {
	at := time.Now()
	pod := &corev1.Pod{Status: corev1.PodStatus{Conditions: []corev1.PodCondition{
		podConditionAt(corev1.PodScheduled, corev1.ConditionTrue, at),
	}}}
	got, ok := podStatusConditionTransitionTime(pod, corev1.PodScheduled)
	if !ok || !got.Equal(at) {
		t.Errorf("got (%v, %v), want (%v, true)", got, ok, at)
	}
}

func TestPodStatusConditionTransitionTime_FalseConditionNotFound(t *testing.T) {
	pod := &corev1.Pod{Status: corev1.PodStatus{Conditions: []corev1.PodCondition{
		podCondition(corev1.PodScheduled, corev1.ConditionFalse),
	}}}
	if _, ok := podStatusConditionTransitionTime(pod, corev1.PodScheduled); ok {
		t.Error("ok = true, want false (condition is False, not True)")
	}
}

func TestPodStatusConditionTransitionTime_NilPodIsFalse(t *testing.T) {
	if _, ok := podStatusConditionTransitionTime(nil, corev1.PodScheduled); ok {
		t.Error("ok = true, want false for a nil pod")
	}
}

func TestDeriveSpawnSubstate_NilPodReportsNoSchedulingOrImage(t *testing.T) {
	scheduling, image, steps := testLabels().deriveSpawnSubstate(nil, nil, time.Time{})
	if scheduling.Substate != "" {
		t.Errorf("Scheduling.Substate = %q, want empty (no pod yet)", scheduling.Substate)
	}
	if image.Pulling || image.Cached || image.PullDurationSeconds != nil {
		t.Errorf("Image = %+v, want zero value (no pod yet)", image)
	}
	if len(steps) != 0 {
		t.Errorf("Steps = %+v, want empty", steps)
	}
}

func TestDeriveSpawnSubstate_UnscheduledPodReportsSchedulingSubstate(t *testing.T) {
	pod := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending}}
	events := []corev1.Event{newEvent("e1", eventReasonTriggeredScaleUp, time.Now(), time.Now())}
	scheduling, _, steps := testLabels().deriveSpawnSubstate(pod, events, time.Time{})
	if scheduling.Substate != sandbox.ScheduleOutcomeTriggeredScaleUp {
		t.Errorf("Scheduling.Substate = %q, want %q", scheduling.Substate, sandbox.ScheduleOutcomeTriggeredScaleUp)
	}
	for _, s := range steps {
		if s.Step == StepScheduled {
			t.Errorf("Steps contains StepScheduled, want none (pod not yet scheduled): %+v", steps)
		}
	}
}

func TestDeriveSpawnSubstate_ScheduledPodStopsReportingScheduling(t *testing.T) {
	at := time.Now()
	pod := &corev1.Pod{Status: corev1.PodStatus{
		Phase:      corev1.PodPending,
		Conditions: []corev1.PodCondition{podConditionAt(corev1.PodScheduled, corev1.ConditionTrue, at)},
	}}
	scheduling, _, steps := testLabels().deriveSpawnSubstate(pod, nil, time.Time{})
	if scheduling.Substate != "" {
		t.Errorf("Scheduling.Substate = %q, want empty (already scheduled)", scheduling.Substate)
	}
	if len(steps) != 1 || steps[0].Step != StepScheduled || !steps[0].At.Equal(at) {
		t.Errorf("Steps = %+v, want exactly one StepScheduled at %v", steps, at)
	}
}

func TestDeriveSpawnSubstate_CachedImageWhenRunningWithNoPullEvents(t *testing.T) {
	pod := &corev1.Pod{Status: corev1.PodStatus{
		Phase:             corev1.PodRunning,
		Conditions:        []corev1.PodCondition{podCondition(corev1.PodScheduled, corev1.ConditionTrue)},
		ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
	}}
	_, image, _ := testLabels().deriveSpawnSubstate(pod, nil, time.Time{})
	if !image.Cached {
		t.Error("Image.Cached = false, want true (running, no Pulling event ever observed)")
	}
	if image.Pulling || image.PullDurationSeconds != nil {
		t.Errorf("Image = %+v, want only Cached set", image)
	}
}

func TestDeriveSpawnSubstate_PullingInProgress(t *testing.T) {
	pod := &corev1.Pod{Status: corev1.PodStatus{
		Phase:      corev1.PodPending,
		Conditions: []corev1.PodCondition{podCondition(corev1.PodScheduled, corev1.ConditionTrue)},
	}}
	events := []corev1.Event{newEvent("e1", eventReasonPulling, time.Now(), time.Now())}
	_, image, steps := testLabels().deriveSpawnSubstate(pod, events, time.Time{})
	if !image.Pulling {
		t.Error("Image.Pulling = false, want true")
	}
	if image.Cached {
		t.Error("Image.Cached = true, want false while still pulling")
	}
	for _, s := range steps {
		if s.Step == StepImagePulled {
			t.Errorf("Steps contains StepImagePulled, want none (pull not finished): %+v", steps)
		}
	}
}

func TestDeriveSpawnSubstate_PullFinishedSetsDurationAndStep(t *testing.T) {
	start := time.Now()
	end := start.Add(4 * time.Second)
	pod := &corev1.Pod{Status: corev1.PodStatus{
		Phase:      corev1.PodRunning,
		Conditions: []corev1.PodCondition{podCondition(corev1.PodScheduled, corev1.ConditionTrue)},
	}}
	events := []corev1.Event{
		newEvent("e1", eventReasonPulling, start, start),
		newEvent("e2", eventReasonPulled, end, end),
	}
	_, image, steps := testLabels().deriveSpawnSubstate(pod, events, time.Time{})
	if image.Pulling || image.Cached {
		t.Errorf("Image = %+v, want neither Pulling nor Cached once finished", image)
	}
	if image.PullDurationSeconds == nil || *image.PullDurationSeconds != 4 {
		t.Errorf("PullDurationSeconds = %v, want 4", image.PullDurationSeconds)
	}
	found := false
	for _, s := range steps {
		if s.Step == StepImagePulled {
			found = true
			if !s.At.Equal(end) {
				t.Errorf("StepImagePulled.At = %v, want %v", s.At, end)
			}
		}
	}
	if !found {
		t.Errorf("Steps missing StepImagePulled: %+v", steps)
	}
}

func TestDeriveSpawnSubstate_StepsSortedChronologically(t *testing.T) {
	base := time.Now()
	scheduledAt := base.Add(10 * time.Second)
	readyAt := base // earliest, but StepReady is appended LAST in the function body
	pod := &corev1.Pod{Status: corev1.PodStatus{
		Phase:      corev1.PodPending,
		Conditions: []corev1.PodCondition{podConditionAt(corev1.PodScheduled, corev1.ConditionTrue, scheduledAt)},
	}}
	_, _, steps := testLabels().deriveSpawnSubstate(pod, nil, readyAt)
	if len(steps) != 2 {
		t.Fatalf("Steps = %+v, want 2 entries", steps)
	}
	if steps[0].Step != StepReady || steps[1].Step != StepScheduled {
		t.Errorf("Steps = %+v, want [Ready, Scheduled] once sorted ascending by At", steps)
	}
}

func TestDeriveSpawnSubstate_FullTimelineOrdering(t *testing.T) {
	base := time.Now()
	scheduledAt := base.Add(1 * time.Second)
	attachedAt := base.Add(2 * time.Second)
	pullStart := base.Add(3 * time.Second)
	pulledAt := base.Add(5 * time.Second)
	containerStartedAt := base.Add(6 * time.Second)
	readyAt := base.Add(8 * time.Second)

	pod := &corev1.Pod{Status: corev1.PodStatus{
		Phase: corev1.PodRunning,
		Conditions: []corev1.PodCondition{
			podConditionAt(corev1.PodScheduled, corev1.ConditionTrue, scheduledAt),
		},
		ContainerStatuses: []corev1.ContainerStatus{
			{State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(containerStartedAt)}}},
		},
	}}
	events := []corev1.Event{
		newEvent("e1", eventReasonSuccessfulAttachVolume, attachedAt, attachedAt),
		newEvent("e2", eventReasonPulling, pullStart, pullStart),
		newEvent("e3", eventReasonPulled, pulledAt, pulledAt),
	}

	_, _, steps := testLabels().deriveSpawnSubstate(pod, events, readyAt)
	wantOrder := []SpawnStepKey{StepScheduled, StepDiskAttached, StepImagePulled, StepContainerStarted, StepReady}
	if len(steps) != len(wantOrder) {
		t.Fatalf("Steps = %+v, want %d entries", steps, len(wantOrder))
	}
	for i, want := range wantOrder {
		if steps[i].Step != want {
			t.Errorf("Steps[%d] = %q, want %q (full order: %+v)", i, steps[i].Step, want, steps)
		}
	}
}

func TestSpawnPhase_ScheduledPodOmitsSchedulingButReportsStep(t *testing.T) {
	pod := newPodObject(boxPodName(t), "uid-1", corev1.PodPending, "")
	pod.Status.Conditions = []corev1.PodCondition{podCondition(corev1.PodScheduled, corev1.ConditionTrue)}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}},
	}
	c, _, _ := newTestClient(t, nil, []runtime.Object{pod})

	got := spawnOf(t, c)
	if got.Scheduling != nil {
		t.Errorf("Scheduling = %+v, want nil (already scheduled)", got.Scheduling)
	}
	foundStep := false
	for _, s := range got.Steps {
		if s.Step == StepScheduled {
			foundStep = true
		}
	}
	if !foundStep {
		t.Errorf("Steps missing StepScheduled: %+v", got.Steps)
	}
}

func TestSpawnPhase_UnscheduledPodReportsLiveSchedulingFromEvents(t *testing.T) {
	pod := newPodObject(boxPodName(t), "uid-1", corev1.PodPending, "")
	event := newEvent("evt1", eventReasonFailedScheduling, time.Now(), time.Now())
	event.Message = "0/3 nodes are available: 3 Insufficient cpu."
	event.InvolvedObject = corev1.ObjectReference{UID: "uid-1", Namespace: testNamespace}

	c, _, kube := newTestClient(t, nil, []runtime.Object{pod, &event})
	installEventFieldSelectorFiltering(t, kube)

	got := spawnOf(t, c)
	if got.Scheduling == nil {
		t.Fatal("Scheduling = nil, want non-nil")
	}
	if got.Scheduling.Substate != sandbox.ScheduleOutcomePreemptionOrWait {
		t.Errorf("Scheduling.Substate = %q, want %q", got.Scheduling.Substate, sandbox.ScheduleOutcomePreemptionOrWait)
	}
	if got.Scheduling.Detail != event.Message {
		t.Errorf("Scheduling.Detail = %q, want %q", got.Scheduling.Detail, event.Message)
	}
}

func TestSpawnPhase_ReadyPodIncludesReadyStep(t *testing.T) {
	pod := newPodObject(boxPodName(t), "uid-1", corev1.PodRunning, "10.0.0.5")
	pod.Status.Conditions = []corev1.PodCondition{podCondition(corev1.PodReady, corev1.ConditionTrue)}
	c, _, _ := newTestClient(t, nil, []runtime.Object{pod})

	got := spawnOf(t, c)
	found := false
	for _, s := range got.Steps {
		if s.Step == StepReady {
			found = true
		}
	}
	if !found {
		t.Errorf("Steps missing StepReady: %+v", got.Steps)
	}
}

func TestSpawnPhase_NoPodOmitsImageAndScheduling(t *testing.T) {
	c, _, _ := newTestClient(t, nil, nil)
	got := spawnOf(t, c)
	if got.Scheduling != nil {
		t.Errorf("Scheduling = %+v, want nil (no pod yet)", got.Scheduling)
	}
	if got.Image != nil {
		t.Errorf("Image = %+v, want nil (no pod yet)", got.Image)
	}
}

func boxPodName(t *testing.T) string {
	t.Helper()
	name, err := testSandboxName(contractBoxID)
	if err != nil {
		t.Fatal(err)
	}
	return name
}

func spawnOf(t *testing.T, c *Client) SandboxState {
	t.Helper()
	st, err := c.InspectSandbox(context.Background(), contractBoxID)
	if err != nil {
		t.Fatalf("InspectSandbox: %v", err)
	}
	return st
}
