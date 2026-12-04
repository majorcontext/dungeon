package cluster

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func podWithMainContainerCrashLoop(lastTerminated *corev1.ContainerStateTerminated) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{
				{
					State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
					LastTerminationState: corev1.ContainerState{Terminated: lastTerminated},
				},
			},
		},
	}
}

func TestMainContainerCrashLoopDetail_PrefersMessageOverReason(t *testing.T) {
	pod := podWithMainContainerCrashLoop(&corev1.ContainerStateTerminated{
		ExitCode: 1, Reason: "Error",
		Message: "gatekeeper_identity_missing: no credential grant for octocat-self@example.com",
	})
	detail, ok := mainContainerCrashLoopDetail(pod)
	if !ok {
		t.Fatal("mainContainerCrashLoopDetail: ok = false, want true")
	}
	if detail != "gatekeeper_identity_missing: no credential grant for octocat-self@example.com" {
		t.Errorf("detail = %q, want the Message, not the generic Reason", detail)
	}
}

func TestMainContainerCrashLoopDetail_FallsBackToReason(t *testing.T) {
	pod := podWithMainContainerCrashLoop(&corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"})
	detail, ok := mainContainerCrashLoopDetail(pod)
	if !ok {
		t.Fatal("mainContainerCrashLoopDetail: ok = false, want true")
	}
	if detail != "Error" {
		t.Errorf("detail = %q, want %q", detail, "Error")
	}
}

func TestMainContainerCrashLoopDetail_NoLastState_StillNamesTheFailure(t *testing.T) {
	pod := podWithMainContainerCrashLoop(nil)
	detail, ok := mainContainerCrashLoopDetail(pod)
	if !ok {
		t.Fatal("mainContainerCrashLoopDetail: ok = false, want true")
	}
	if detail != "" {
		t.Errorf("detail = %q, want empty (nothing to report yet)", detail)
	}
}

func TestMainContainerCrashLoopDetail_OrdinaryWaiting_NotAFailure(t *testing.T) {
	pod := waitingPod("p", corev1.PodPending, "ContainerCreating", true)
	_, ok := mainContainerCrashLoopDetail(pod)
	if ok {
		t.Fatal("mainContainerCrashLoopDetail: ok = true for ContainerCreating, want false")
	}
}

func TestMainContainerCrashLoopDetail_NoContainerStatuses_NotAFailure(t *testing.T) {
	pod := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending}}
	_, ok := mainContainerCrashLoopDetail(pod)
	if ok {
		t.Fatal("mainContainerCrashLoopDetail: ok = true with no container statuses, want false")
	}
}

func TestPodToSpawnPhase_CrashLoopWinsOverPodPhaseFallback(t *testing.T) {
	pod := podWithMainContainerCrashLoop(&corev1.ContainerStateTerminated{
		ExitCode: 1, Message: "gatekeeper_identity_missing: no credential grant for octocat-self@example.com",
	})
	got := podToSpawnPhase(pod, false)
	if got.Phase != PhaseContainerCrashLoop {
		t.Errorf("Phase = %q, want %q (crash loop must win over the generic Running/not-ready fallback)", got.Phase, PhaseContainerCrashLoop)
	}
	if got.Detail != "gatekeeper_identity_missing: no credential grant for octocat-self@example.com" {
		t.Errorf("Detail = %q, want the crash-looping container's own Message", got.Detail)
	}
}

func podWithMainContainerTerminated(terminated *corev1.ContainerStateTerminated, restartCount int32) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{
				{
					State:        corev1.ContainerState{Terminated: terminated},
					RestartCount: restartCount,
				},
			},
		},
	}
}

func TestMainContainerCrashLoopDetail_TerminatedNonZero_ReportsMessage(t *testing.T) {
	pod := podWithMainContainerTerminated(&corev1.ContainerStateTerminated{
		ExitCode: 1,
		Message:  "repo_not_found: repository example/other was not found or is not accessible to this box's credentials",
	}, 1)
	detail, ok := mainContainerCrashLoopDetail(pod)
	if !ok {
		t.Fatal("mainContainerCrashLoopDetail: ok = false, want true for a terminated non-zero exit")
	}
	want := "repo_not_found: repository example/other was not found or is not accessible to this box's credentials"
	if detail != want {
		t.Errorf("detail = %q, want %q", detail, want)
	}
}

func TestMainContainerCrashLoopDetail_TerminatedNonZero_FallsBackToLastTerminationMessage(t *testing.T) {
	pod := podWithMainContainerTerminated(&corev1.ContainerStateTerminated{ExitCode: 1}, 2)
	pod.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1,
			Message:  "repo_not_found: repository example/other was not found or is not accessible to this box's credentials",
		},
	}
	detail, ok := mainContainerCrashLoopDetail(pod)
	if !ok {
		t.Fatal("mainContainerCrashLoopDetail: ok = false, want true for a terminated non-zero exit")
	}
	want := "repo_not_found: repository example/other was not found or is not accessible to this box's credentials"
	if detail != want {
		t.Errorf("detail = %q, want %q (from LastTerminationState, not the empty current Message)", detail, want)
	}
}

func TestMainContainerCrashLoopDetail_TerminatedZero_NotAFailure(t *testing.T) {
	pod := podWithMainContainerTerminated(&corev1.ContainerStateTerminated{ExitCode: 0, Reason: "Completed"}, 1)
	_, ok := mainContainerCrashLoopDetail(pod)
	if ok {
		t.Fatal("mainContainerCrashLoopDetail: ok = true for a clean exit, want false")
	}
}

func TestMainContainerCrashLoopDetail_TerminatedNonZero_FirstExit_FallsBackToReason(t *testing.T) {
	pod := podWithMainContainerTerminated(&corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"}, 0)
	detail, ok := mainContainerCrashLoopDetail(pod)
	if !ok {
		t.Fatal("mainContainerCrashLoopDetail: ok = false, want true for a first, unrestarted terminated exit")
	}
	if detail != "Error" {
		t.Errorf("detail = %q, want %q", detail, "Error")
	}
}

func TestMainContainerCrashLoopDetail_TerminatedNonZero_FirstExit_ReportsMessage(t *testing.T) {
	pod := podWithMainContainerTerminated(&corev1.ContainerStateTerminated{
		ExitCode: 1,
		Message:  "repo_not_found: repository example/other was not found or is not accessible to this box's credentials",
	}, 0)
	detail, ok := mainContainerCrashLoopDetail(pod)
	if !ok {
		t.Fatal("mainContainerCrashLoopDetail: ok = false, want true for a first, unrestarted terminated exit")
	}
	want := "repo_not_found: repository example/other was not found or is not accessible to this box's credentials"
	if detail != want {
		t.Errorf("detail = %q, want %q", detail, want)
	}
}

func TestPodToSpawnPhase_TerminatedMainContainer_ReportsCrashLoop(t *testing.T) {
	pod := podWithMainContainerTerminated(&corev1.ContainerStateTerminated{
		ExitCode: 1,
		Message:  "repo_not_found: repository example/other was not found or is not accessible to this box's credentials",
	}, 1)
	got := podToSpawnPhase(pod, false)
	if got.Phase != PhaseContainerCrashLoop {
		t.Errorf("Phase = %q, want %q", got.Phase, PhaseContainerCrashLoop)
	}
	want := "repo_not_found: repository example/other was not found or is not accessible to this box's credentials"
	if got.Detail != want {
		t.Errorf("Detail = %q, want %q", got.Detail, want)
	}
}

func TestPodToSpawnPhase_RunningMainContainer_NoTerminatedState_StillStarting(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{
				{State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			},
		},
	}
	got := podToSpawnPhase(pod, false)
	if got.Phase != PhaseStarting {
		t.Errorf("Phase = %q, want %q", got.Phase, PhaseStarting)
	}
}

func TestPodToSpawnPhase_ReadyWinsOverCrashLoop(t *testing.T) {
	pod := podWithMainContainerCrashLoop(&corev1.ContainerStateTerminated{ExitCode: 1, Message: "stale"})
	got := podToSpawnPhase(pod, true)
	if got.Phase != PhaseReady {
		t.Errorf("Phase = %q, want %q", got.Phase, PhaseReady)
	}
}
