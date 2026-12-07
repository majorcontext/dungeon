package cluster

import (
	"context"
	"errors"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/majorcontext/dungeon/sandbox"
)

func podReadyCondition(p *corev1.Pod) (bool, time.Time) {
	for _, cond := range p.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue, cond.LastTransitionTime.Time
		}
	}
	return false, time.Time{}
}

// inspectPlain reads the Pod of a box as a
// claim. The Pod is both claim and compute, so a state is never unclaimed and
// never lacks a pod.
func (c *Client) inspectPlain(ctx context.Context, boxID string) (SandboxState, error) {
	name, err := c.sandboxName(boxID)
	if err != nil {
		return SandboxState{}, err
	}
	before, err := c.readReplaceMark(ctx, name)
	if err != nil {
		return SandboxState{}, err
	}
	pod, err := c.getPlainPod(ctx, name)
	if errors.Is(err, ErrNotFound) {
		after, rerr := c.readReplaceMark(ctx, name)
		if rerr != nil {
			return SandboxState{}, rerr
		}
		if before.inflight > 0 || after != before {
			return c.withUnclaimedSpawnState(ctx, name, SandboxState{Found: true}, nil)
		}
		gone, gerr := c.withUnclaimedSpawnState(ctx, name, SandboxState{}, nil)
		gone.LastEnded = c.lastPodEnding(ctx, name)
		return gone, gerr
	}
	if err != nil {
		return SandboxState{}, err
	}
	ready, readyAt := podReadyCondition(pod)
	res := podToSpawnPhase(pod, ready)
	res = c.withGoldenVolume(ctx, name, res)
	events := c.eventsForPod(ctx, pod)
	res = withWorkspaceRefusal(res, events)
	scheduling, image, steps := c.labels.deriveSpawnSubstate(pod, events, readyAt)
	if scheduling.Substate != "" {
		res.Scheduling = &scheduling
	}
	res.Image = &image
	st := SandboxState{
		Found:        true,
		Claimed:      true,
		Fence:        c.labels.podIdentity(pod).fence(),
		PodUID:       string(pod.UID),
		Ready:        ready,
		Phase:        res.Phase,
		Detail:       res.Detail,
		Since:        pod.CreationTimestamp.Time,
		Scheduling:   res.Scheduling,
		Image:        res.Image,
		Steps:        steps,
		GoldenVolume: res.GoldenVolume,
		Node:         pod.Spec.NodeName,
		DetachWait:   multiAttachWindow(events),
		Disk:         podDisk(pod.Spec),
		PodPhase:     pod.Status.Phase,
		Running:      podContainersRunning(pod),
		Scheduled:    podScheduled(pod),
		Exit:         podExit(pod),

		Pinned:         podPinnedToNode(pod),
		ScheduleClass:  classifyScheduleOutcome(events),
		ScheduleEvents: newestSpawnEvents(events, sandbox.MaxScheduleEvents),
	}
	st.Restarts, st.LastTerminated = podRestarts(pod)
	if !st.Scheduled {
		st.Schedule = ScheduleObservation{Outcome: classifyScheduleOutcome(events), Zones: scaleUpZones(events), FailedZones: failedStockoutZones(events)}
	} else {
		st.Schedule.Zones = scaleUpZones(events)
	}
	return st, nil
}
