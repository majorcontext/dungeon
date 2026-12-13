package cluster

import (
	"context"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var podEndingReasons = map[string]bool{
	"Evicted":              true,
	"Preempted":            true,
	"TaintManagerEviction": true,
}

const (
	nodeShutdownWindow = 2 * time.Minute
	nodeEventNamespace = "default"
)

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
	var cancelledAt time.Time
	for _, e := range events {
		if e.Reason == "TaintManagerEviction" && strings.HasPrefix(e.Message, "Cancelling deletion") && eventTime(e).After(cancelledAt) {
			cancelledAt = eventTime(e)
		}
	}
	var best *Termination
	for _, e := range events {
		at := eventTime(e)
		if !podEndingReasons[e.Reason] || e.Reason == "TaintManagerEviction" && !at.After(cancelledAt) {
			continue
		}
		if best == nil || at.After(best.At) {
			best = &Termination{Reason: e.Reason, Message: e.Message, At: at}
		}
	}
	return best
}

func newestKilling(events []corev1.Event) (string, time.Time) {
	var host string
	var newest time.Time
	for _, e := range events {
		if e.Reason != "Killing" || e.Source.Host == "" {
			continue
		}
		if at := eventTime(e); at.After(newest) {
			host, newest = e.Source.Host, at
		}
	}
	return host, newest
}

func nodeShutdownEnding(killedAt time.Time, nodeEvents []corev1.Event) *Termination {
	for _, e := range nodeEvents {
		if e.Reason != "Shutdown" {
			continue
		}
		if d := eventTime(e).Sub(killedAt); d >= -nodeShutdownWindow && d <= nodeShutdownWindow {
			return &Termination{Reason: "NodeShutdown", Message: "the node of the box shut down (a node upgrade, repair or scale-down)", At: killedAt}
		}
	}
	return nil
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
	if ending := newestPodEnding(events.Items); ending != nil {
		return ending
	}
	host, killedAt := newestKilling(events.Items)
	if host == "" {
		return nil
	}
	nodeEvents, err := c.kubeClient.CoreV1().Events(nodeEventNamespace).List(listCtx, metav1.ListOptions{
		FieldSelector: "involvedObject.kind=Node,involvedObject.name=" + host,
	})
	if err != nil {
		return nil
	}
	return nodeShutdownEnding(killedAt, nodeEvents.Items)
}
