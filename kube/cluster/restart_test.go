package cluster

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestPodRestarts_ReportsTheContainerThatRestartedMost(t *testing.T) {
	at := time.Date(2026, 12, 7, 13, 43, 24, 0, time.UTC)
	pod := &corev1.Pod{Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{
		{RestartCount: 1, LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "Error", ExitCode: 1}}},
		{RestartCount: 2, LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			Reason: "OOMKilled", ExitCode: 137, Message: "killed", FinishedAt: metav1.NewTime(at),
		}}},
	}}}

	count, last := podRestarts(pod)

	if count != 2 || last == nil || last.Reason != "OOMKilled" || last.Code != 137 || last.Message != "killed" || !last.At.Equal(at) {
		t.Fatalf("podRestarts = %d, %+v; want 2 with the OOMKilled termination at %s", count, last, at)
	}
}

func TestPodRestarts_NoRestartReportsNothing(t *testing.T) {
	pod := &corev1.Pod{Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{}}}}
	if count, last := podRestarts(pod); count != 0 || last != nil {
		t.Fatalf("podRestarts = %d, %+v; want 0 and nil", count, last)
	}
}

func TestPodExit_TimeComesFromTheContainerThenTheDisruption(t *testing.T) {
	finished := time.Date(2026, 12, 7, 4, 15, 37, 0, time.UTC)
	disrupted := finished.Add(-time.Minute)
	withContainer := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodFailed, Reason: "Evicted",
		ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, FinishedAt: metav1.NewTime(finished)}}}},
		Conditions:        []corev1.PodCondition{{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(disrupted)}},
	}}
	disruptionOnly := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodFailed, Reason: "Evicted",
		Conditions: []corev1.PodCondition{{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(disrupted)}},
	}}

	if got := podExit(withContainer).At; !got.Equal(finished) {
		t.Errorf("At with a terminated container = %s; want %s", got, finished)
	}
	if got := podExit(disruptionOnly).At; !got.Equal(disrupted) {
		t.Errorf("At with only a disruption = %s; want %s", got, disrupted)
	}
}

func TestNewestPodEnding_PicksTheNewestEvictionLikeEvent(t *testing.T) {
	older := time.Date(2026, 12, 7, 4, 15, 37, 0, time.UTC)
	newer := older.Add(9 * time.Hour)
	events := []corev1.Event{
		{Reason: "Evicted", Message: "older", LastTimestamp: metav1.NewTime(older)},
		{Reason: "Killing", Message: "Stopping container", LastTimestamp: metav1.NewTime(newer.Add(time.Second))},
		{Reason: "Evicted", Message: `Usage of EmptyDir volume "disk" exceeds the limit "50Gi".`, LastTimestamp: metav1.NewTime(newer)},
	}

	got := newestPodEnding(events)

	if got == nil || got.Reason != "Evicted" || got.Message != events[2].Message || !got.At.Equal(newer) {
		t.Fatalf("newestPodEnding = %+v; want the newer Evicted event", got)
	}
	if newestPodEnding(events[1:2]) != nil {
		t.Fatal("newestPodEnding of a Killing event alone must be nil")
	}
}

func TestNewestPodEnding_CancelledDeletionIsNotAnEnding(t *testing.T) {
	at := time.Date(2026, 12, 7, 4, 15, 37, 0, time.UTC)
	events := []corev1.Event{
		{Reason: "TaintManagerEviction", Message: "Marking for deletion Pod ns/bx-1", LastTimestamp: metav1.NewTime(at)},
		{Reason: "TaintManagerEviction", Message: "Cancelling deletion of Pod ns/bx-1", LastTimestamp: metav1.NewTime(at.Add(time.Minute))},
	}

	got := newestPodEnding(events)

	if got == nil || !got.At.Equal(at) || got.Message != events[0].Message {
		t.Fatalf("newestPodEnding = %+v; want the Marking for deletion event", got)
	}
	if newestPodEnding(events[1:]) != nil {
		t.Fatal("a Cancelling deletion event alone must not be a pod ending")
	}
}

func TestNodeShutdownEnding_NamesAShutdownOfTheNodeThatKilledThePod(t *testing.T) {
	at := time.Date(2026, 12, 13, 9, 0, 0, 0, time.UTC)
	podEvents := []corev1.Event{
		{Reason: "Killing", Message: "Stopping container box", Source: corev1.EventSource{Host: "node-a"}, LastTimestamp: metav1.NewTime(at)},
	}
	shutdown := []corev1.Event{{Reason: "Shutdown", LastTimestamp: metav1.NewTime(at.Add(-5 * time.Second))}}
	stale := []corev1.Event{{Reason: "Shutdown", LastTimestamp: metav1.NewTime(at.Add(-6 * time.Hour))}}

	host, killed := newestKilling(podEvents)
	if host != "node-a" || !killed.Equal(at) {
		t.Fatalf("newestKilling = %q, %s; want node-a at %s", host, killed, at)
	}
	got := nodeShutdownEnding(killed, shutdown)
	if got == nil || got.Reason != "NodeShutdown" || !got.At.Equal(at) || got.Message == "" {
		t.Fatalf("nodeShutdownEnding = %+v; want NodeShutdown at %s", got, at)
	}
	if nodeShutdownEnding(killed, stale) != nil {
		t.Fatal("a Shutdown event hours away must not explain the Killing")
	}
	if nodeShutdownEnding(killed, []corev1.Event{{Reason: "NodeNotSchedulable", LastTimestamp: metav1.NewTime(at)}}) != nil {
		t.Fatal("a node event other than Shutdown must not explain the Killing")
	}
}
