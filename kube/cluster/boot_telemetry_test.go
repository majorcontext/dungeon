package cluster

import (
	"slices"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/majorcontext/dungeon/sandbox"
)

func newEvent(name, reason string, first, last time.Time) corev1.Event {
	return corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: name, Namespace: testNamespace},
		Reason:         reason,
		FirstTimestamp: metav1.NewTime(first),
		LastTimestamp:  metav1.NewTime(last),
	}
}

func TestClassifyScheduleOutcome_ExistingCapacity(t *testing.T) {
	events := []corev1.Event{
		newEvent("e1", eventReasonScheduled, time.Now(), time.Now()),
	}
	if got := classifyScheduleOutcome(events); got != sandbox.ScheduleOutcomeExistingCapacity {
		t.Errorf("classifyScheduleOutcome = %q, want %q", got, sandbox.ScheduleOutcomeExistingCapacity)
	}
}

func TestClassifyScheduleOutcome_TriggeredScaleUpWinsEvenWithFailedScheduling(t *testing.T) {
	events := []corev1.Event{
		newEvent("e1", eventReasonFailedScheduling, time.Now(), time.Now()),
		newEvent("e2", eventReasonTriggeredScaleUp, time.Now(), time.Now()),
		newEvent("e3", eventReasonScheduled, time.Now(), time.Now()),
	}
	if got := classifyScheduleOutcome(events); got != sandbox.ScheduleOutcomeTriggeredScaleUp {
		t.Errorf("classifyScheduleOutcome = %q, want %q", got, sandbox.ScheduleOutcomeTriggeredScaleUp)
	}
}

func TestClassifyScheduleOutcome_FailedSchedulingWithoutScaleUpIsPreemptionOrWait(t *testing.T) {
	events := []corev1.Event{
		newEvent("e1", eventReasonFailedScheduling, time.Now(), time.Now()),
		newEvent("e2", eventReasonScheduled, time.Now(), time.Now()),
	}
	if got := classifyScheduleOutcome(events); got != sandbox.ScheduleOutcomePreemptionOrWait {
		t.Errorf("classifyScheduleOutcome = %q, want %q", got, sandbox.ScheduleOutcomePreemptionOrWait)
	}
}

func TestClassifyScheduleOutcome_NoSchedulingEventsIsUnknown(t *testing.T) {
	events := []corev1.Event{
		newEvent("e1", eventReasonPulling, time.Now(), time.Now()),
	}
	if got := classifyScheduleOutcome(events); got != sandbox.ScheduleOutcomeUnknown {
		t.Errorf("classifyScheduleOutcome = %q, want %q", got, sandbox.ScheduleOutcomeUnknown)
	}
}

func newEventMsg(name, reason, message string) corev1.Event {
	e := newEvent(name, reason, time.Now(), time.Now())
	e.Message = message
	return e
}

const (
	liveFailedScaleUpMsg     = "Node scale up in zones us-central1-f associated with this pod failed: GCE out of resources. Pod is at risk of not being scheduled."
	liveTriggeredScaleUpMsg  = "Pod triggered scale-up: [{https://www.googleapis.com/compute/v1/projects/example-project/zones/us-central1-f/instanceGroups/gk3-example-nap-example-grp 0->3 (max: 1000)}]"
	liveTriggeredTwoZonesMsg = "Pod triggered scale-up: [{https://www.googleapis.com/compute/v1/projects/example-project/zones/us-central1-f/instanceGroups/nap-example-temporary-mig-example-async-1 0->1 (max: 1000)} {https://www.googleapis.com/compute/v1/projects/example-project/zones/us-central1-a/instanceGroups/nap-example-temporary-mig-example-async-2 0->1 (max: 1000)}]"
	liveNotTriggerScaleUpMsg = "Pod didn't trigger scale-up: 16 node(s) didn't match Pod's node affinity/selector, 1 node(s) had untolerated taint(s), 6 in backoff after failed scale-up"
)

func TestClassifyScheduleOutcome_StockoutOutranksTriggeredScaleUp(t *testing.T) {
	tests := []struct {
		name   string
		events []corev1.Event
		want   string
	}{
		{
			name: "failed scale up after a triggered one",
			events: []corev1.Event{
				newEventMsg("e1", eventReasonFailedScheduling, "0/14 nodes are available"),
				newEventMsg("e2", eventReasonTriggeredScaleUp, liveTriggeredScaleUpMsg),
				newEventMsg("e3", eventReasonFailedScaleUp, liveFailedScaleUpMsg),
			},
			want: sandbox.ScheduleOutcomeStockout,
		},
		{
			name: "failed scale up alone",
			events: []corev1.Event{
				newEventMsg("e1", eventReasonFailedScaleUp, liveFailedScaleUpMsg),
			},
			want: sandbox.ScheduleOutcomeStockout,
		},
		{
			name: "a scale up that failed for some other reason is not a stockout",
			events: []corev1.Event{
				newEventMsg("e1", eventReasonTriggeredScaleUp, liveTriggeredScaleUpMsg),
				newEventMsg("e2", eventReasonFailedScaleUp, "Node scale up in zones us-central1-f associated with this pod failed: quota exceeded."),
			},
			want: sandbox.ScheduleOutcomeTriggeredScaleUp,
		},
		{
			name: "declined scale-up with a backed-off node group reports a stockout",
			events: []corev1.Event{
				newEventMsg("e1", eventReasonNotTriggerScaleUp, liveNotTriggerScaleUpMsg),
			},
			want: sandbox.ScheduleOutcomeStockout,
		},
		{
			name: "a declined scale-up never outranks a real one",
			events: []corev1.Event{
				newEventMsg("e1", eventReasonNotTriggerScaleUp, liveNotTriggerScaleUpMsg),
				newEventMsg("e2", eventReasonTriggeredScaleUp, liveTriggeredScaleUpMsg),
			},
			want: sandbox.ScheduleOutcomeTriggeredScaleUp,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := classifyScheduleOutcome(tt.events); got != tt.want {
				t.Errorf("classifyScheduleOutcome = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestScaleUpZones(t *testing.T) {
	tests := []struct {
		name   string
		events []corev1.Event
		want   []string
	}{
		{
			name:   "zone from a failed scale up message",
			events: []corev1.Event{newEventMsg("e1", eventReasonFailedScaleUp, liveFailedScaleUpMsg)},
			want:   []string{"us-central1-f"},
		},
		{
			name:   "zone from a triggered scale up instance group URL",
			events: []corev1.Event{newEventMsg("e1", eventReasonTriggeredScaleUp, liveTriggeredScaleUpMsg)},
			want:   []string{"us-central1-f"},
		},
		{
			name:   "both zones of a two-MIG scale up, deduped and sorted",
			events: []corev1.Event{newEventMsg("e1", eventReasonTriggeredScaleUp, liveTriggeredTwoZonesMsg)},
			want:   []string{"us-central1-a", "us-central1-f"},
		},
		{
			name: "one zone named by both event kinds collapses to one entry",
			events: []corev1.Event{
				newEventMsg("e1", eventReasonTriggeredScaleUp, liveTriggeredScaleUpMsg),
				newEventMsg("e2", eventReasonFailedScaleUp, liveFailedScaleUpMsg),
			},
			want: []string{"us-central1-f"},
		},
		{
			name:   "no zone in a backoff message",
			events: []corev1.Event{newEventMsg("e1", eventReasonNotTriggerScaleUp, liveNotTriggerScaleUpMsg)},
			want:   nil,
		},
		{
			name:   "an unrelated event names no zone",
			events: []corev1.Event{newEventMsg("e1", eventReasonPulling, "Pulling image")},
			want:   nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := scaleUpZones(tt.events); !slices.Equal(got, tt.want) {
				t.Errorf("scaleUpZones = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestPullTelemetry_ComputesDurationFromPullingToPulled(t *testing.T) {
	start := time.Now()
	end := start.Add(3 * time.Second)
	events := []corev1.Event{
		newEvent("e1", eventReasonPulling, start, start),
		newEvent("e2", eventReasonPulled, end, end),
	}
	dur, streaming := pullTelemetry(events)
	if dur != 3*time.Second {
		t.Errorf("pull duration = %v, want 3s", dur)
	}
	if streaming {
		t.Errorf("streaming = true, want false (no ImageStreaming event)")
	}
}

func TestPullTelemetry_DetectsImageStreamingEitherReason(t *testing.T) {
	for _, reason := range []string{eventReasonImageStreaming, eventReasonBackedByGCFS} {
		events := []corev1.Event{newEvent("e1", reason, time.Now(), time.Now())}
		if _, streaming := pullTelemetry(events); !streaming {
			t.Errorf("reason %q: streaming = false, want true", reason)
		}
	}
}

func TestPullTelemetry_MissingPullEventsYieldsZeroDuration(t *testing.T) {
	dur, streaming := pullTelemetry(nil)
	if dur != 0 || streaming {
		t.Errorf("pullTelemetry(nil) = (%v, %v), want (0, false)", dur, streaming)
	}
}

func installEventFieldSelectorFiltering(t *testing.T, kube *kubefake.Clientset) {
	t.Helper()
	kube.PrependReactor("list", "events", func(action clienttesting.Action) (bool, runtime.Object, error) {
		listAction, ok := action.(clienttesting.ListAction)
		if !ok {
			return false, nil, nil
		}
		obj, err := kube.Tracker().List(
			corev1.SchemeGroupVersion.WithResource("events"),
			corev1.SchemeGroupVersion.WithKind("Event"),
			listAction.GetNamespace(),
		)
		if err != nil {
			return true, nil, err
		}
		all, ok := obj.(*corev1.EventList)
		if !ok {
			return true, obj, nil
		}
		sel := listAction.GetListRestrictions().Fields
		if sel == nil || sel.Empty() {
			return true, all, nil
		}
		filtered := &corev1.EventList{TypeMeta: all.TypeMeta, ListMeta: all.ListMeta}
		for _, e := range all.Items {
			if sel.Matches(fields.Set{"involvedObject.uid": string(e.InvolvedObject.UID)}) {
				filtered.Items = append(filtered.Items, e)
			}
		}
		return true, filtered, nil
	})
}

var (
	sharedSpanOnce     sync.Once
	sharedSpanRecorder *tracetest.SpanRecorder
)

func spanRecorder(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	sharedSpanOnce.Do(func() {
		sharedSpanRecorder = tracetest.NewSpanRecorder()
		otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sharedSpanRecorder)))
	})
	return sharedSpanRecorder
}
