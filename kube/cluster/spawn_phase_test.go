package cluster

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func waitingPod(name string, phase corev1.PodPhase, waitingReason string, scheduled bool) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status:     corev1.PodStatus{Phase: phase},
	}
	if waitingReason != "" {
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: waitingReason}}},
		}
	}
	if scheduled {
		pod.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
		}
	}
	return pod
}

func TestPodToSpawnPhase(t *testing.T) {
	tests := []struct {
		name       string
		pod        *corev1.Pod
		ready      bool
		wantPhase  SpawnPhase
		wantDetail string
		wantPod    string
	}{
		{
			name:      "nil pod is provisioning",
			pod:       nil,
			wantPhase: PhaseProvisioning,
		},
		{
			name:      "pending unscheduled is provisioning",
			pod:       waitingPod("p", corev1.PodPending, "", false),
			wantPhase: PhaseProvisioning,
			wantPod:   "p",
		},
		{
			name:      "pending container-creating is preparing",
			pod:       waitingPod("p", corev1.PodPending, "ContainerCreating", true),
			wantPhase: PhasePreparing,
			wantPod:   "p",
		},
		{
			name:      "pod-initializing is preparing",
			pod:       waitingPod("p", corev1.PodPending, "PodInitializing", true),
			wantPhase: PhasePreparing,
			wantPod:   "p",
		},
		{
			name:       "image-pull-backoff is image_error with detail",
			pod:        waitingPod("p", corev1.PodPending, "ImagePullBackOff", true),
			wantPhase:  PhaseImageError,
			wantDetail: "ImagePullBackOff",
			wantPod:    "p",
		},
		{
			name:       "err-image-pull is image_error with detail",
			pod:        waitingPod("p", corev1.PodPending, "ErrImagePull", true),
			wantPhase:  PhaseImageError,
			wantDetail: "ErrImagePull",
			wantPod:    "p",
		},
		{
			name:      "running not-ready is starting",
			pod:       waitingPod("p", corev1.PodRunning, "", true),
			ready:     false,
			wantPhase: PhaseStarting,
			wantPod:   "p",
		},
		{
			name:      "claim ready is ready",
			pod:       waitingPod("p", corev1.PodRunning, "", true),
			ready:     true,
			wantPhase: PhaseReady,
			wantPod:   "p",
		},
		{
			name:      "crash-loop-back-off is container_crash_loop",
			pod:       waitingPod("p", corev1.PodRunning, "CrashLoopBackOff", true),
			wantPhase: PhaseContainerCrashLoop,
			wantPod:   "p",
		},
		{
			name:      "ready wins even with a nil pod",
			pod:       nil,
			ready:     true,
			wantPhase: PhaseReady,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := podToSpawnPhase(tt.pod, tt.ready)
			if got.Phase != tt.wantPhase {
				t.Errorf("Phase = %q, want %q", got.Phase, tt.wantPhase)
			}
			if got.Detail != tt.wantDetail {
				t.Errorf("Detail = %q, want %q", got.Detail, tt.wantDetail)
			}
			if got.PodName != tt.wantPod {
				t.Errorf("PodName = %q, want %q", got.PodName, tt.wantPod)
			}
			if got.Ready != tt.ready {
				t.Errorf("Ready = %v, want %v", got.Ready, tt.ready)
			}
			if got.Phase != PhaseProvisioning && got.Phase != PhasePreparing &&
				got.Phase != PhaseStarting && got.Phase != PhaseReady &&
				got.Phase != PhaseImageError && got.Phase != PhaseUnknown &&
				got.Phase != PhaseContainerCrashLoop {
				t.Errorf("Phase = %q is not one of the seven documented values", got.Phase)
			}
		})
	}
}
