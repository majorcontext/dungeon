package cluster

import (
	"context"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/majorcontext/dungeon/sandbox"
)

// bootTimingsEventReadTimeout bounds the pod-events List call.
const bootTimingsEventReadTimeout = 5 * time.Second

// BootFileReader reads a named box file through the box agent.
type BootFileReader interface {
	ReadFile(ctx context.Context, boxID, name string) (data []byte, viaAgent bool, err error)
}

// SetBootFiles wires the reader that ReadFile uses.
func (c *Client) SetBootFiles(r BootFileReader) { c.bootFiles = r }

// ReadFile reads a named box file through the wired BootFileReader.
func (c *Client) ReadFile(ctx context.Context, boxID, name string) ([]byte, bool, error) {
	if c.bootFiles == nil {
		return nil, false, nil
	}
	return c.bootFiles.ReadFile(ctx, boxID, name)
}

const (
	eventReasonScheduled        = "Scheduled"
	eventReasonFailedScheduling = "FailedScheduling"
	eventReasonTriggeredScaleUp = "TriggeredScaleUp"
	// FailedScaleUp and NotTriggerScaleUp are cluster-autoscaler reasons.
	eventReasonFailedScaleUp     = "FailedScaleUp"
	eventReasonNotTriggerScaleUp = "NotTriggerScaleUp"
	eventReasonPulling           = "Pulling"
	eventReasonPulled            = "Pulled"
	// GKE Image Streaming reports BackedByGCFS on older versions, ImageStreaming on newer.
	eventReasonImageStreaming = "ImageStreaming"
	eventReasonBackedByGCFS   = "BackedByGCFS"
)

// A scale-up that fails with this fragment is a GCE capacity refusal, not a
// fault in fleet quota or node config.
const gceOutOfResources = "GCE out of resources"

// The autoscaler skips a node group that failed a scale-up and says so in
// NotTriggerScaleUp, naming no cause.
const scaleUpBackoff = "in backoff after failed scale-up"

// scaleUpBackedOff is true when the autoscaler reports a backed-off node group
// and no FailedScaleUp on the pod names another cause.
func scaleUpBackedOff(events []corev1.Event) bool {
	backedOff := false
	for _, e := range events {
		switch {
		case e.Reason == eventReasonNotTriggerScaleUp && strings.Contains(e.Message, scaleUpBackoff):
			backedOff = true
		case e.Reason == eventReasonFailedScaleUp && !strings.Contains(e.Message, gceOutOfResources):
			return false
		}
	}
	return backedOff
}

func failedStockoutZones(events []corev1.Event) []string {
	var zones []string
	for _, e := range events {
		if e.Reason == eventReasonFailedScaleUp && strings.Contains(e.Message, gceOutOfResources) {
			zones = append(zones, zonesFromFailedScaleUp(e.Message)...)
		}
	}
	slices.Sort(zones)
	return slices.Compact(zones)
}

func scaleUpZones(events []corev1.Event) []string {
	var zones []string
	for _, e := range events {
		switch e.Reason {
		case eventReasonTriggeredScaleUp:
			zones = append(zones, zonesFromInstanceGroupURLs(e.Message)...)
		case eventReasonFailedScaleUp:
			zones = append(zones, zonesFromFailedScaleUp(e.Message)...)
		}
	}
	slices.Sort(zones)
	return slices.Compact(zones)
}

// zonesFromInstanceGroupURLs extracts zones from the instance-group URLs in a
// TriggeredScaleUp message.
func zonesFromInstanceGroupURLs(message string) []string {
	const marker = "/zones/"
	var zones []string
	for rest := message; ; {
		_, after, ok := strings.Cut(rest, marker)
		if !ok {
			return zones
		}
		zone, remainder, ok := strings.Cut(after, "/")
		if ok && validZone(zone) {
			zones = append(zones, zone)
		}
		rest = remainder
	}
}

// zonesFromFailedScaleUp reads the zone list out of FailedScaleUp's prose, which
// names them between "in zones " and " associated".
func zonesFromFailedScaleUp(message string) []string {
	_, after, ok := strings.Cut(message, "in zones ")
	if !ok {
		return nil
	}
	list, _, ok := strings.Cut(after, " associated")
	if !ok {
		list, _, _ = strings.Cut(after, " ")
	}
	var zones []string
	for _, zone := range strings.Split(list, ",") {
		if zone = strings.TrimSpace(zone); validZone(zone) {
			zones = append(zones, zone)
		}
	}
	return zones
}

// validZone limits what the zone parsers accept, so an unexpected message
// shape cannot put arbitrary text on a telemetry attribute.
func validZone(zone string) bool {
	if len(zone) == 0 || len(zone) > 63 || strings.Count(zone, "-") < 2 {
		return false
	}
	for _, c := range zone {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

// classifyScheduleOutcome is a heuristic over pod events. A GCE refusal
// outranks TriggeredScaleUp. FailedScheduling without TriggeredScaleUp maps to
// preemption_or_wait because the Preempted event lands on the victim pod, not
// on this pod. NotTriggerScaleUp also fires for an unsatisfiable node
// selector, so it proves only that the pod waited.
func classifyScheduleOutcome(events []corev1.Event) string {
	sawScheduled := false
	sawFailedScheduling := false
	sawTriggeredScaleUp := false
	for _, e := range events {
		switch e.Reason {
		case eventReasonFailedScaleUp:
			if strings.Contains(e.Message, gceOutOfResources) {
				return sandbox.ScheduleOutcomeStockout
			}
		case eventReasonTriggeredScaleUp:
			sawTriggeredScaleUp = true
		case eventReasonFailedScheduling, eventReasonNotTriggerScaleUp:
			sawFailedScheduling = true
		case eventReasonScheduled:
			sawScheduled = true
		}
	}
	switch {
	case sawTriggeredScaleUp:
		return sandbox.ScheduleOutcomeTriggeredScaleUp
	case scaleUpBackedOff(events):
		return sandbox.ScheduleOutcomeStockout
	case sawFailedScheduling:
		return sandbox.ScheduleOutcomePreemptionOrWait
	case sawScheduled:
		return sandbox.ScheduleOutcomeExistingCapacity
	default:
		return sandbox.ScheduleOutcomeUnknown
	}
}

func pullTelemetry(events []corev1.Event) (dur time.Duration, streaming bool) {
	var pullStart, pullEnd time.Time
	for _, e := range events {
		switch e.Reason {
		case eventReasonPulling:
			if pullStart.IsZero() || e.FirstTimestamp.Time.Before(pullStart) {
				pullStart = e.FirstTimestamp.Time
			}
		case eventReasonPulled:
			if e.LastTimestamp.Time.After(pullEnd) {
				pullEnd = e.LastTimestamp.Time
			}
		case eventReasonImageStreaming, eventReasonBackedByGCFS:
			streaming = true
		}
	}
	if !pullStart.IsZero() && !pullEnd.IsZero() && pullEnd.After(pullStart) {
		dur = pullEnd.Sub(pullStart)
	}
	return dur, streaming
}

func podInitContainerTimes(pod *corev1.Pod, containerName string) (started, finished time.Time) {
	for _, s := range pod.Status.InitContainerStatuses {
		if s.Name != containerName || s.State.Terminated == nil {
			continue
		}
		return s.State.Terminated.StartedAt.Time, s.State.Terminated.FinishedAt.Time
	}
	return time.Time{}, time.Time{}
}

// ScheduleObservation is how this pod's scheduling went. Zones separates a region out of capacity from the zone a box disk is
// pinned to.
type ScheduleObservation struct {
	Outcome     string
	Zones       []string
	FailedZones []string
}
