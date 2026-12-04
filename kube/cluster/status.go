package cluster

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// podTerminationReason prefers the pod-level status.reason (an eviction) over
// the first terminated container's state.
func podTerminationReason(pod *corev1.Pod) string {
	if pod.Status.Phase != corev1.PodFailed && pod.Status.Phase != corev1.PodSucceeded {
		return ""
	}
	if pod.Status.Reason != "" {
		reason := pod.Status.Reason
		if pod.Status.Message != "" {
			reason += ": " + pod.Status.Message
		}
		return reason
	}
	for _, cs := range slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses) {
		term := cs.State.Terminated
		if term == nil || term.ExitCode == 0 {
			continue
		}
		reason := term.Reason
		if reason == "" {
			reason = "Error"
		}
		result := fmt.Sprintf("container %s terminated: %s (exit %d)", cs.Name, reason, term.ExitCode)
		if term.Message != "" {
			result += ": " + term.Message
		}
		return result
	}
	return ""
}

// withGoldenVolume reads the golden-volume outcome back; it is best-effort and
// never turns a good phase read into an error.
func (c *Client) withGoldenVolume(ctx context.Context, name string, res SpawnResult) SpawnResult {
	outcome, bound, gErr := c.goldenVolumeDiskState(ctx, name)
	if gErr != nil {
		return res
	}
	res.GoldenVolume = outcome
	// PhaseRestoringVolume overrides Provisioning and Preparing only while a
	// golden-sourced PVC has not Bound.
	if outcome == "used" && !bound && (res.Phase == PhaseProvisioning || res.Phase == PhasePreparing) {
		res.Phase = PhaseRestoringVolume
	}
	return res
}

// goldenVolumeDiskState reads name's PVC once and returns its outcome annotation
// and whether it is Bound. A missing PVC is ("", false, nil).
func (c *Client) goldenVolumeDiskState(ctx context.Context, name string) (outcome string, bound bool, err error) {
	pvcClient := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	pvc, getErr := pvcClient.Get(ctx, name, metav1.GetOptions{})
	if getErr != nil {
		if apierrors.IsNotFound(getErr) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("sandbox: get pvc %q for golden volume state: %w", name, getErr)
	}
	return pvc.Annotations[c.labels.GoldenVolumeOutcomeAnnotationKey], pvc.Status.Phase == corev1.ClaimBound, nil
}

// podToSpawnPhase maps a box's backing pod (nil when none exists yet) and its
// claim's Ready condition to a SpawnResult.
// Precedence: Ready claim; nil pod (Provisioning); init-container failure (it
// blocks the main container, so it beats Preparing); main container waiting
// reason (image-pull failure beats ContainerCreating); main-container crash loop
// (the pod reads Running throughout); then pod phase. Any other phase is
// PhaseUnknown, never a failed value.
func podToSpawnPhase(pod *corev1.Pod, ready bool) SpawnResult {
	res := SpawnResult{Ready: ready}
	if pod != nil {
		res.PodName = pod.Name
	}
	if ready {
		res.Phase = PhaseReady
		return res
	}
	if pod == nil {
		res.Phase = PhaseProvisioning
		return res
	}
	if phase, detail, ok := initContainerFailure(pod); ok {
		res.Phase = phase
		res.Detail = detail
		return res
	}
	switch containerWaitingReason(pod) {
	case "ImagePullBackOff", "ErrImagePull":
		res.Phase = PhaseImageError
		res.Detail = containerWaitingReason(pod)
		return res
	case "ContainerCreating", "PodInitializing":
		res.Phase = PhasePreparing
		return res
	}
	if detail, ok := mainContainerCrashLoopDetail(pod); ok {
		res.Phase = PhaseContainerCrashLoop
		res.Detail = detail
		return res
	}
	switch pod.Status.Phase {
	case corev1.PodPending:
		if podScheduled(pod) {
			res.Phase = PhasePreparing
		} else {
			res.Phase = PhaseProvisioning
		}
	case corev1.PodRunning:
		res.Phase = PhaseStarting
	default:
		res.Phase = PhaseUnknown
	}
	return res
}

// containerWaitingReason returns the most informative Waiting reason across the
// main containers. An image-pull failure beats ContainerCreating or
// PodInitializing. Empty means nothing actionable.
func containerWaitingReason(pod *corev1.Pod) string {
	var creating string
	for _, cs := range pod.Status.ContainerStatuses {
		w := cs.State.Waiting
		if w == nil {
			continue
		}
		switch w.Reason {
		case "ImagePullBackOff", "ErrImagePull":
			return w.Reason
		case "ContainerCreating", "PodInitializing":
			creating = w.Reason
		}
	}
	return creating
}

// initContainerFailure reports whether any init container is stuck in an image
// pull (Detail prefixed "init:"), crash-looping, or exited non-zero. A
// crash-looping container loses State.Terminated, so the exit info comes from
// LastTerminationState. The scan does not assume index 0, because status order
// is not documented to match spec.
func initContainerFailure(pod *corev1.Pod) (phase SpawnPhase, detail string, ok bool) {
	for _, cs := range pod.Status.InitContainerStatuses {
		if w := cs.State.Waiting; w != nil {
			switch w.Reason {
			case "ImagePullBackOff", "ErrImagePull":
				return PhaseImageError, "init:" + w.Reason, true
			case "CrashLoopBackOff":
				reason := w.Reason
				if t := cs.LastTerminationState.Terminated; t != nil {
					if t.Reason != "" {
						reason = t.Reason
					} else if t.Message != "" {
						reason = t.Message
					}
				}
				return PhaseInitContainerError, reason, true
			}
		}
		if t := cs.State.Terminated; t != nil && t.ExitCode != 0 {
			reason := t.Reason
			if reason == "" {
				reason = t.Message
			}
			return PhaseInitContainerError, reason, true
		}
	}
	return "", "", false
}

// mainContainerCrashLoopDetail reports whether the main container is in
// CrashLoopBackOff or terminated non-zero. Message beats Reason, the reverse of
// initContainerFailure: the entrypoint writes an actionable string to
// /dev/termination-log, while Reason is a generic "Error". The terminated case
// falls back to LastTerminationState.Message. ok is true even with no detail,
// because the classified-failure contract requires PhaseContainerCrashLoop.
func mainContainerCrashLoopDetail(pod *corev1.Pod) (detail string, ok bool) {
	for _, cs := range pod.Status.ContainerStatuses {
		if w := cs.State.Waiting; w != nil && w.Reason == "CrashLoopBackOff" {
			if t := cs.LastTerminationState.Terminated; t != nil {
				if t.Message != "" {
					return t.Message, true
				}
				return t.Reason, true
			}
			return "", true
		}
		if t := cs.State.Terminated; t != nil && t.ExitCode != 0 {
			if t.Message != "" {
				return t.Message, true
			}
			if last := cs.LastTerminationState.Terminated; last != nil && last.Message != "" {
				return last.Message, true
			}
			return t.Reason, true
		}
	}
	return "", false
}

// podScheduled reports whether pod has a PodScheduled condition with status True.
func podScheduled(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}
