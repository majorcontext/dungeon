package cluster

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func podWithInitContainer(waitingReason string, terminated *corev1.ContainerStateTerminated) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p"},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			ContainerStatuses: []corev1.ContainerStatus{
				{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "PodInitializing"}}},
			},
		},
	}
	cs := corev1.ContainerStatus{Name: testLabels().RuntimeInitContainerName}
	if waitingReason != "" {
		cs.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: waitingReason}}
	}
	if terminated != nil {
		cs.State = corev1.ContainerState{Terminated: terminated}
	}
	pod.Status.InitContainerStatuses = []corev1.ContainerStatus{cs}
	return pod
}

func TestInitContainerFailure_ImagePullBackOff(t *testing.T) {
	for _, reason := range []string{"ImagePullBackOff", "ErrImagePull"} {
		t.Run(reason, func(t *testing.T) {
			pod := podWithInitContainer(reason, nil)
			phase, detail, ok := initContainerFailure(pod)
			if !ok {
				t.Fatal("initContainerFailure: ok = false, want true")
			}
			if phase != PhaseImageError {
				t.Errorf("phase = %q, want %q", phase, PhaseImageError)
			}
			if detail != "init:"+reason {
				t.Errorf("detail = %q, want %q", detail, "init:"+reason)
			}
		})
	}
}

func podWithInitContainerCrashLoop(lastTerminated *corev1.ContainerStateTerminated) *corev1.Pod {
	pod := podWithInitContainer("CrashLoopBackOff", nil)
	pod.Status.InitContainerStatuses[0].LastTerminationState = corev1.ContainerState{Terminated: lastTerminated}
	return pod
}

func TestInitContainerFailure_CrashLoopBackOff(t *testing.T) {
	pod := podWithInitContainerCrashLoop(&corev1.ContainerStateTerminated{
		ExitCode: 1, Reason: "Error",
		Message: "cp: cannot stat '/opt/example/bin/harness': No such file or directory",
	})
	phase, detail, ok := initContainerFailure(pod)
	if !ok {
		t.Fatal("initContainerFailure: ok = false, want true")
	}
	if phase != PhaseInitContainerError {
		t.Errorf("phase = %q, want %q", phase, PhaseInitContainerError)
	}
	if detail != "Error" {
		t.Errorf("detail = %q, want %q", detail, "Error")
	}
}

func TestInitContainerFailure_CrashLoopBackOff_FallsBackToMessage(t *testing.T) {
	pod := podWithInitContainerCrashLoop(&corev1.ContainerStateTerminated{
		ExitCode: 1,
		Message:  "cp: cannot stat '/opt/example/bin/harness': No such file or directory",
	})
	_, detail, ok := initContainerFailure(pod)
	if !ok {
		t.Fatal("initContainerFailure: ok = false, want true")
	}
	if detail != "cp: cannot stat '/opt/example/bin/harness': No such file or directory" {
		t.Errorf("detail = %q, want the fallback Message", detail)
	}
}

func TestInitContainerFailure_CrashLoopBackOff_NoLastState_FallsBackToReason(t *testing.T) {
	pod := podWithInitContainerCrashLoop(nil)
	phase, detail, ok := initContainerFailure(pod)
	if !ok {
		t.Fatal("initContainerFailure: ok = false, want true")
	}
	if phase != PhaseInitContainerError {
		t.Errorf("phase = %q, want %q", phase, PhaseInitContainerError)
	}
	if detail != "CrashLoopBackOff" {
		t.Errorf("detail = %q, want %q", detail, "CrashLoopBackOff")
	}
}

func TestInitContainerFailure_TerminatedNonZero(t *testing.T) {
	pod := podWithInitContainer("", &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", Message: "cp: cannot stat '/usr/local/bin/harness'"})
	phase, detail, ok := initContainerFailure(pod)
	if !ok {
		t.Fatal("initContainerFailure: ok = false, want true")
	}
	if phase != PhaseInitContainerError {
		t.Errorf("phase = %q, want %q", phase, PhaseInitContainerError)
	}
	if detail != "Error" {
		t.Errorf("detail = %q, want %q", detail, "Error")
	}
}

func TestInitContainerFailure_TerminatedNonZero_FallsBackToMessage(t *testing.T) {
	pod := podWithInitContainer("", &corev1.ContainerStateTerminated{ExitCode: 1, Message: "cp: cannot stat '/usr/local/bin/harness'"})
	_, detail, ok := initContainerFailure(pod)
	if !ok {
		t.Fatal("initContainerFailure: ok = false, want true")
	}
	if detail != "cp: cannot stat '/usr/local/bin/harness'" {
		t.Errorf("detail = %q, want the fallback Message", detail)
	}
}

func TestInitContainerFailure_TerminatedZero_NotAFailure(t *testing.T) {
	pod := podWithInitContainer("", &corev1.ContainerStateTerminated{ExitCode: 0, Reason: "Completed"})
	_, _, ok := initContainerFailure(pod)
	if ok {
		t.Fatal("initContainerFailure: ok = true for a clean (exit 0) init container, want false")
	}
}

func TestInitContainerFailure_OrdinaryWaiting_NotAFailure(t *testing.T) {
	pod := podWithInitContainer("PodInitializing", nil)
	_, _, ok := initContainerFailure(pod)
	if ok {
		t.Fatal("initContainerFailure: ok = true for an ordinary PodInitializing init container, want false")
	}
}

func TestInitContainerFailure_NoInitContainers_NotAFailure(t *testing.T) {
	pod := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending}}
	_, _, ok := initContainerFailure(pod)
	if ok {
		t.Fatal("initContainerFailure: ok = true with no init containers at all, want false")
	}
}

func TestPodToSpawnPhase_InitContainerFailureWinsOverMainContainerState(t *testing.T) {
	pod := podWithInitContainer("ImagePullBackOff", nil)
	got := podToSpawnPhase(pod, false)
	if got.Phase != PhaseImageError {
		t.Errorf("Phase = %q, want %q (init container failure must win over the main container's PodInitializing state)", got.Phase, PhaseImageError)
	}
	if got.Detail != "init:ImagePullBackOff" {
		t.Errorf("Detail = %q, want %q", got.Detail, "init:ImagePullBackOff")
	}
}

func TestPodToSpawnPhase_ReadyWinsOverInitContainerFailure(t *testing.T) {
	pod := podWithInitContainer("ImagePullBackOff", nil)
	got := podToSpawnPhase(pod, true)
	if got.Phase != PhaseReady {
		t.Errorf("Phase = %q, want %q", got.Phase, PhaseReady)
	}
}
