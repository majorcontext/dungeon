package cluster

import (
	"context"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/majorcontext/motte/volume"

	"github.com/majorcontext/dungeon/sandbox"
)

const (
	eventReasonSuccessfulAttachVolume = "SuccessfulAttachVolume"
	eventReasonFailedAttachVolume     = "FailedAttachVolume"
)

// SpawnStepKey names a spawn milestone read from a real Kubernetes timestamp, never
// from when a poll saw it, so two pollers compute the same boundaries.
type SpawnStepKey string

const (
	// StepScheduled is the PodScheduled condition going True.
	StepScheduled SpawnStepKey = "scheduled"
	// StepDiskAttached is the SuccessfulAttachVolume event.
	StepDiskAttached SpawnStepKey = "disk_attached"
	// StepImagePulled appears only when a Pulling event was also seen. A
	// cached image emits no Pulled event; SpawnImagePull.Cached reports it.
	StepImagePulled SpawnStepKey = "image_pulled"
	// StepContainerStarted is the main container entering State.Running.
	StepContainerStarted SpawnStepKey = "container_started"
	// StepReady is the claim Ready condition going True.
	StepReady           SpawnStepKey = "ready"
	StepReadyToStart    SpawnStepKey = "ready_to_start"
	StepInitStarted     SpawnStepKey = "init_started"
	StepInitFinished    SpawnStepKey = "init_finished"
	StepInitialized     SpawnStepKey = "initialized"
	StepContainersReady SpawnStepKey = "containers_ready"
	StepPodCreated      SpawnStepKey = "pod_created"
)

// SpawnStepEvent is a completed milestone. Steps sort ascending by At.
type SpawnStepEvent struct {
	Step SpawnStepKey
	At   time.Time
}

// SpawnScheduling.Substate cannot tell preemption from a plain capacity wait:
// the Preempted event lands on the victim pod, never on this pod. Callers
// must show PreemptionOrWait as one waiting state.
type SpawnScheduling = sandbox.SpawnSubstate

// SpawnImagePull is the live image-pull sub-state, read from Pulling and Pulled events.
type SpawnImagePull struct {
	Pulling bool
	// Cached is true when the container runs and no Pulling event ever
	// appeared: the kubelet emits none for an image already on the node.
	Cached    bool
	Streaming bool
	// PullDurationSeconds stays nil while the pull runs, and when the
	// short-lived Events expired before the read.
	PullDurationSeconds *float64
}

// podStatusConditionTransitionTime returns false for a nil pod or a condition that
// is absent or not True; it never errors.
func podStatusConditionTransitionTime(pod *corev1.Pod, condType corev1.PodConditionType) (time.Time, bool) {
	if pod == nil {
		return time.Time{}, false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == condType && cond.Status == corev1.ConditionTrue {
			return cond.LastTransitionTime.Time, true
		}
	}
	return time.Time{}, false
}

// mainContainerRunningState keys on State.Running, not PodInitialized:
// PodInitialized fires when init containers end, before the main image pull.
func mainContainerRunningState(pod *corev1.Pod) (time.Time, bool) {
	if pod == nil {
		return time.Time{}, false
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Running != nil {
			return cs.State.Running.StartedAt.Time, true
		}
	}
	return time.Time{}, false
}

// classifyLiveScheduling never returns ExistingCapacity: callers use it only
// before PodScheduled is True.
func classifyLiveScheduling(events []corev1.Event) (substate, detail string) {
	sawTriggeredScaleUp := false
	sawFailedScheduling := false
	for _, e := range events {
		switch e.Reason {
		case eventReasonFailedScaleUp:
			if strings.Contains(e.Message, gceOutOfResources) {
				return sandbox.ScheduleOutcomeStockout, detail
			}
		case eventReasonTriggeredScaleUp:
			sawTriggeredScaleUp = true
		case eventReasonFailedScheduling:
			sawFailedScheduling = true
			if e.Message != "" {
				detail = e.Message
			}
		}
	}
	switch {
	case sawTriggeredScaleUp:
		return sandbox.ScheduleOutcomeTriggeredScaleUp, detail
	case scaleUpBackedOff(events):
		return sandbox.ScheduleOutcomeStockout, detail
	case sawFailedScheduling:
		return sandbox.ScheduleOutcomePreemptionOrWait, detail
	default:
		return sandbox.ScheduleOutcomeUnknown, detail
	}
}

// diskAttachedAt takes the latest attach event; LastTimestamp can be unset.
func diskAttachedAt(events []corev1.Event) (time.Time, bool) {
	var at time.Time
	found := false
	for _, e := range events {
		if e.Reason != eventReasonSuccessfulAttachVolume {
			continue
		}
		t := e.LastTimestamp.Time
		if t.IsZero() {
			t = e.FirstTimestamp.Time
		}
		if !found || t.After(at) {
			at = t
			found = true
		}
	}
	return at, found
}

func multiAttachWindow(events []corev1.Event) *sandbox.Window {
	var w *sandbox.Window
	for _, e := range events {
		if e.Reason != eventReasonFailedAttachVolume || !strings.Contains(e.Message, "Multi-Attach") {
			continue
		}
		from, to := e.FirstTimestamp.Time, e.LastTimestamp.Time
		if from.IsZero() {
			from = to
		}
		if from.IsZero() {
			continue
		}
		if to.Before(from) {
			to = from
		}
		if w == nil {
			w = &sandbox.Window{From: from, To: to}
			continue
		}
		if from.Before(w.From) {
			w.From = from
		}
		if to.After(w.To) {
			w.To = to
		}
	}
	return w
}

// pullWindow reports whether each reason was seen, so callers can tell
// "still pulling" from "finished" and "never started".
func pullWindow(events []corev1.Event) (pullStart, pullEnd time.Time, sawPulling, sawPulled bool) {
	for _, e := range events {
		switch e.Reason {
		case eventReasonPulling:
			sawPulling = true
			if pullStart.IsZero() || e.FirstTimestamp.Time.Before(pullStart) {
				pullStart = e.FirstTimestamp.Time
			}
		case eventReasonPulled:
			sawPulled = true
			if e.LastTimestamp.Time.After(pullEnd) {
				pullEnd = e.LastTimestamp.Time
			}
		}
	}
	return pullStart, pullEnd, sawPulling, sawPulled
}

// deriveSpawnSubstate leaves the pod-scoped fields zero for a nil pod, which has no
// event stream to read.
func (k LabelKeys) deriveSpawnSubstate(pod *corev1.Pod, events []corev1.Event, claimReadyAt time.Time) (SpawnScheduling, SpawnImagePull, []SpawnStepEvent) {
	var steps []SpawnStepEvent
	var scheduling SpawnScheduling
	var pull SpawnImagePull

	if pod != nil {
		if at, ok := podStatusConditionTransitionTime(pod, corev1.PodScheduled); ok {
			steps = append(steps, SpawnStepEvent{Step: StepScheduled, At: at})
		} else {
			scheduling.Substate, scheduling.Detail = classifyLiveScheduling(events)
		}

		if at, ok := diskAttachedAt(events); ok {
			steps = append(steps, SpawnStepEvent{Step: StepDiskAttached, At: at})
		}

		containerStartedAt, containerRunning := mainContainerRunningState(pod)

		pullStart, pullEnd, sawPulling, sawPulled := pullWindow(events)
		switch {
		case sawPulled && !pullStart.IsZero() && !pullEnd.IsZero() && pullEnd.After(pullStart):
			secs := pullEnd.Sub(pullStart).Seconds()
			pull.PullDurationSeconds = &secs
			steps = append(steps, SpawnStepEvent{Step: StepImagePulled, At: pullEnd})
		case sawPulling && !sawPulled:
			pull.Pulling = true
		case !sawPulling && !sawPulled && containerRunning:
			pull.Cached = true
		}

		if containerRunning {
			steps = append(steps, SpawnStepEvent{Step: StepContainerStarted, At: containerStartedAt})
		}

		if !pod.CreationTimestamp.IsZero() {
			steps = append(steps, SpawnStepEvent{Step: StepPodCreated, At: pod.CreationTimestamp.Time})
		}
		_, pull.Streaming = pullTelemetry(events)
		for _, c := range []struct {
			step SpawnStepKey
			cond corev1.PodConditionType
		}{{StepReadyToStart, corev1.PodReadyToStartContainers}, {StepInitialized, corev1.PodInitialized}, {StepContainersReady, corev1.ContainersReady}} {
			if at, ok := podStatusConditionTransitionTime(pod, c.cond); ok {
				steps = append(steps, SpawnStepEvent{Step: c.step, At: at})
			}
		}
		if started, finished := podInitContainerTimes(pod, k.RuntimeInitContainerName); !started.IsZero() {
			steps = append(steps, SpawnStepEvent{Step: StepInitStarted, At: started})
			if !finished.IsZero() {
				steps = append(steps, SpawnStepEvent{Step: StepInitFinished, At: finished})
			}
		}
	}

	if !claimReadyAt.IsZero() {
		steps = append(steps, SpawnStepEvent{Step: StepReady, At: claimReadyAt})
	}

	sort.SliceStable(steps, func(i, j int) bool { return steps[i].At.Before(steps[j].At) })
	return scheduling, pull, steps
}

// eventsForPod is best effort: any failure returns nil and must not turn a
// good phase read into an error.
func (c *Client) eventsForPod(ctx context.Context, pod *corev1.Pod) []corev1.Event {
	if pod == nil || pod.GetUID() == "" {
		return nil
	}
	listCtx, cancel := context.WithTimeout(ctx, bootTimingsEventReadTimeout)
	defer cancel()
	events, err := c.kubeClient.CoreV1().Events(c.namespace).List(listCtx, metav1.ListOptions{
		FieldSelector: "involvedObject.uid=" + string(pod.GetUID()),
	})
	if err != nil {
		return nil
	}
	return events.Items
}

// withWorkspaceRefusal sets PhaseWorkspaceRefused on a pod that is not ready when one of its FailedMount events
// carries volume.GrantRefused. The kubelet retries that mount forever, and no retry passes.
func withWorkspaceRefusal(res SpawnResult, events []corev1.Event) SpawnResult {
	if res.Ready {
		return res
	}
	for _, e := range events {
		if e.Reason == "FailedMount" && strings.Contains(e.Message, volume.GrantRefused) {
			res.Phase, res.Detail = PhaseWorkspaceRefused, e.Message
			return res
		}
	}
	return res
}

// newestSpawnEvents keeps the n newest events, oldest first.
func newestSpawnEvents(events []corev1.Event, n int) []sandbox.ScheduleEvent {
	var out []sandbox.ScheduleEvent
	for _, e := range events {
		at := e.LastTimestamp.Time
		if e.Series != nil && !e.Series.LastObservedTime.IsZero() {
			at = e.Series.LastObservedTime.Time
		}
		if at.IsZero() {
			at = e.EventTime.Time
		}
		out = append(out, sandbox.ScheduleEvent{Reason: e.Reason, Message: e.Message, At: at})
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].At.Before(out[j].At) })
	if len(out) > n {
		out = out[len(out)-n:]
	}
	return out
}
