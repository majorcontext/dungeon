package cluster

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var podEndingReasons = map[string]bool{
	"Evicted":              true,
	"Preempted":            true,
	"TaintManagerEviction": true,
}

func podRestarts(pod *corev1.Pod) (int32, *Termination) {
	var count int32
	var last *Termination
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.RestartCount <= count {
			continue
		}
		count, last = cs.RestartCount, nil
		if t := cs.LastTerminationState.Terminated; t != nil {
			last = &Termination{Code: t.ExitCode, Reason: t.Reason, Message: t.Message, At: t.FinishedAt.Time}
		}
	}
	return count, last
}

func disruptionTime(pod *corev1.Pod) time.Time {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.DisruptionTarget && cond.Status == corev1.ConditionTrue {
			return cond.LastTransitionTime.Time
		}
	}
	return time.Time{}
}

func eventTime(e corev1.Event) time.Time {
	if e.Series != nil && !e.Series.LastObservedTime.IsZero() {
		return e.Series.LastObservedTime.Time
	}
	if !e.LastTimestamp.IsZero() {
		return e.LastTimestamp.Time
	}
	return e.EventTime.Time
}

func newestPodEnding(events []corev1.Event) *Termination {
	var best *Termination
	for _, e := range events {
		if !podEndingReasons[e.Reason] {
			continue
		}
		if at := eventTime(e); best == nil || at.After(best.At) {
			best = &Termination{Reason: e.Reason, Message: e.Message, At: at}
		}
	}
	return best
}

func (c *Client) lastPodEnding(ctx context.Context, name string) *Termination {
	listCtx, cancel := context.WithTimeout(ctx, bootTimingsEventReadTimeout)
	defer cancel()
	events, err := c.kubeClient.CoreV1().Events(c.namespace).List(listCtx, metav1.ListOptions{
		FieldSelector: "involvedObject.kind=Pod,involvedObject.name=" + name,
	})
	if err != nil {
		return nil
	}
	return newestPodEnding(events.Items)
}
