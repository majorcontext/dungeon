package cluster

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

var restartAt = time.Date(2026, 12, 7, 13, 43, 24, 0, time.UTC)

func evictionEvent(name, reason, msg string) *corev1.Event {
	return &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "ev-" + reason + "-" + msg, Namespace: testNamespace},
		InvolvedObject: corev1.ObjectReference{Kind: "Pod", Name: name},
		Reason:         reason,
		Message:        msg,
	}
}

func TestInspect_LivePodReportsMainContainerRestart(t *testing.T) {
	name := boxPodName(t)
	pod := newPodObject(name, "uid-1", corev1.PodRunning, "10.0.0.1")
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: sandboxContainerName, RestartCount: 2,
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 137, Reason: "OOMKilled", Message: "oom", FinishedAt: metav1.NewTime(restartAt),
		}},
	}}
	c, _, _ := newTestClient(t, nil, []runtime.Object{pod})

	st := spawnOf(t, c)

	if st.Restarts != 2 || st.LastTerminated == nil || st.LastTerminated.Reason != "OOMKilled" || st.LastTerminated.Code != 137 || !st.LastTerminated.At.Equal(restartAt) {
		t.Fatalf("Restarts = %d, LastTerminated = %+v; want 2 and the OOMKilled termination at %s", st.Restarts, st.LastTerminated, restartAt)
	}
	if st.LastEnded != nil {
		t.Fatalf("LastEnded = %+v for a live pod; want nil", st.LastEnded)
	}
}

func TestInspect_InitContainerRestartsAreNotReported(t *testing.T) {
	name := boxPodName(t)
	pod := newPodObject(name, "uid-1", corev1.PodRunning, "10.0.0.1")
	pod.Status.InitContainerStatuses = []corev1.ContainerStatus{{
		Name: "init", RestartCount: 5,
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"}},
	}}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: sandboxContainerName}}
	c, _, _ := newTestClient(t, nil, []runtime.Object{pod})

	st := spawnOf(t, c)

	if st.Restarts != 0 || st.LastTerminated != nil {
		t.Fatalf("Restarts = %d, LastTerminated = %+v; an init container must not count", st.Restarts, st.LastTerminated)
	}
}

func TestInspect_FailedPodExitCarriesTheTimeItEnded(t *testing.T) {
	disrupted := restartAt.Add(-time.Minute)
	name := boxPodName(t)
	finishedPod := newPodObject(name, "uid-1", corev1.PodFailed, "")
	finishedPod.Status.Reason = "Evicted"
	finishedPod.Status.ContainerStatuses = []corev1.ContainerStatus{{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, FinishedAt: metav1.NewTime(restartAt)}}}}
	finishedPod.Status.Conditions = []corev1.PodCondition{podConditionAt(corev1.DisruptionTarget, corev1.ConditionTrue, disrupted)}
	disruptedPod := newPodObject(name, "uid-2", corev1.PodFailed, "")
	disruptedPod.Status.Reason = "Evicted"
	disruptedPod.Status.Conditions = []corev1.PodCondition{podConditionAt(corev1.DisruptionTarget, corev1.ConditionTrue, disrupted)}

	for _, tc := range []struct {
		name string
		pod  *corev1.Pod
		want time.Time
	}{
		{"container finish time", finishedPod, restartAt},
		{"disruption time when no container finished", disruptedPod, disrupted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _, _ := newTestClient(t, nil, []runtime.Object{tc.pod})
			st := spawnOf(t, c)
			if st.Exit == nil || !st.Exit.At.Equal(tc.want) {
				t.Fatalf("Exit = %+v; want At %s", st.Exit, tc.want)
			}
		})
	}
}

func TestInspect_GonePodReadsItsOwnEvents(t *testing.T) {
	name := boxPodName(t)
	ev := evictionEvent(name, "Evicted", `Usage of EmptyDir volume "disk" exceeds the limit "50Gi".`)
	ev.LastTimestamp = metav1.NewTime(restartAt)
	c, _, kube := newTestClient(t, nil, []runtime.Object{ev})
	var selector string
	kube.PrependReactor("list", "events", func(a ktesting.Action) (bool, runtime.Object, error) {
		selector = a.(ktesting.ListAction).GetListRestrictions().Fields.String()
		return false, nil, nil
	})

	st := spawnOf(t, c)

	if st.Found {
		t.Fatal("Found = true for a pod that is gone")
	}
	if st.LastEnded == nil || st.LastEnded.Reason != "Evicted" || !strings.Contains(st.LastEnded.Message, "50Gi") || !st.LastEnded.At.Equal(restartAt) {
		t.Fatalf("LastEnded = %+v; want the Evicted event at %s", st.LastEnded, restartAt)
	}
	for _, want := range []string{"involvedObject.kind=Pod", "involvedObject.name=" + name} {
		if !strings.Contains(selector, want) {
			t.Fatalf("event field selector = %q; want it to contain %q", selector, want)
		}
	}
}

func TestInspect_GonePodWithUnreadableEventsStillAnswers(t *testing.T) {
	c, _, kube := newTestClient(t, nil, nil)
	kube.PrependReactor("list", "events", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("events unavailable")
	})

	st, err := c.InspectSandbox(context.Background(), contractBoxID)

	if err != nil {
		t.Fatalf("InspectSandbox: %v; an events failure must not fail it", err)
	}
	if st.Found || st.LastEnded != nil {
		t.Fatalf("Found = %v, LastEnded = %+v; want gone with no LastEnded", st.Found, st.LastEnded)
	}
}

func TestInspect_GonePodEventTimeFallsBackThroughSeriesTimestampAndEventTime(t *testing.T) {
	series := restartAt.Add(3 * time.Hour)
	last := restartAt.Add(2 * time.Hour)
	eventTime := restartAt.Add(time.Hour)
	name := boxPodName(t)
	for _, tc := range []struct {
		name string
		set  func(*corev1.Event)
		want time.Time
	}{
		{"series wins", func(e *corev1.Event) {
			e.Series = &corev1.EventSeries{LastObservedTime: metav1.NewMicroTime(series)}
			e.LastTimestamp = metav1.NewTime(last)
			e.EventTime = metav1.NewMicroTime(eventTime)
		}, series},
		{"last timestamp next", func(e *corev1.Event) {
			e.LastTimestamp = metav1.NewTime(last)
			e.EventTime = metav1.NewMicroTime(eventTime)
		}, last},
		{"event time last", func(e *corev1.Event) { e.EventTime = metav1.NewMicroTime(eventTime) }, eventTime},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ev := evictionEvent(name, "Preempted", "preempted")
			tc.set(ev)
			c, _, _ := newTestClient(t, nil, []runtime.Object{ev})

			st := spawnOf(t, c)

			if st.LastEnded == nil || !st.LastEnded.At.Equal(tc.want) {
				t.Fatalf("LastEnded = %+v; want At %s", st.LastEnded, tc.want)
			}
		})
	}
}

func TestInspect_GonePodKilledByANodeShutdownIsNamed(t *testing.T) {
	name := boxPodName(t)
	killing := evictionEvent(name, "Killing", "Stopping container box")
	killing.Source.Host = "node-a"
	killing.LastTimestamp = metav1.NewTime(restartAt)
	shutdown := &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "node-shutdown", Namespace: "default"},
		InvolvedObject: corev1.ObjectReference{Kind: "Node", Name: "node-a"},
		Reason:         "Shutdown",
		LastTimestamp:  metav1.NewTime(restartAt.Add(-3 * time.Second)),
	}
	c, _, kube := newTestClient(t, nil, []runtime.Object{killing, shutdown})
	var selectors, namespaces []string
	kube.PrependReactor("list", "events", func(a ktesting.Action) (bool, runtime.Object, error) {
		namespaces = append(namespaces, a.GetNamespace())
		selectors = append(selectors, a.(ktesting.ListAction).GetListRestrictions().Fields.String())
		return false, nil, nil
	})

	st := spawnOf(t, c)

	if st.LastEnded == nil || st.LastEnded.Reason != "NodeShutdown" || !st.LastEnded.At.Equal(restartAt) {
		t.Fatalf("LastEnded = %+v; want NodeShutdown at %s", st.LastEnded, restartAt)
	}
	if got := selectors[len(selectors)-1]; !strings.Contains(got, "involvedObject.kind=Node") || !strings.Contains(got, "involvedObject.name=node-a") {
		t.Fatalf("last event field selector = %q; want the node's", got)
	}
	if got := namespaces[len(namespaces)-1]; got != "default" {
		t.Fatalf("node events listed in namespace %q; want default", got)
	}
}
