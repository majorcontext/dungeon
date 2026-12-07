package cluster

import (
	"context"
	"fmt"
	"strconv"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/majorcontext/dungeon/sandbox"
)

// replaceMarkerTTL ends a count that a crashed Create left behind.
const replaceMarkerTTL = 15 * time.Minute

// NewWithClients builds a Client over existing client-go interfaces.
func NewWithClients(dyn dynamic.Interface, kube kubernetes.Interface, namespace string, naming sandbox.Naming) *Client {
	return &Client{dynamicClient: dyn, kubeClient: kube, namespace: namespace, naming: naming, labels: NewLabelKeys(naming)}
}

// EffectivePlacement is the placement that CreateSandbox applies for override.
func (c *Client) EffectivePlacement(override NodePlacement) NodePlacement {
	return resolvePlacement(override, c.Placement)
}

// PodExit is how the main container of an ended pod terminated.
type PodExit struct {
	Code int32
	// Reason is the pod's own reason (an eviction) when it has one, else the container's.
	Reason string
	// Message is the container's termination message.
	Message string

	Termination string
	// At is when the container ended; zero when the pod does not say.
	At time.Time
}

// Termination is how a container or a pod ended.
type Termination struct {
	Code    int32
	Reason  string
	Message string
	At      time.Time
}

// SandboxState is the provider state of one box's sandbox, read from the
// claim, its template, its pods and the replace markers. It never calls into the box.
type SandboxState struct {
	// Found is false when nothing of the sandbox exists and no replace is in flight.
	Found bool
	// Claimed is false while only a replace marker exists.
	Claimed bool
	Fence   sandbox.Fence
	// PodUID is the UID of the pod; empty when no pod exists.
	PodUID string
	// Disk is the PVC that the sandbox mounts; empty when none is known.
	Disk string
	// Running reports the main container running.
	Running bool
	// Ready reports the Ready condition of the claim, whose probe is the harness.
	Ready bool
	// Scheduled reports the PodScheduled condition True.
	Scheduled bool
	Phase     SpawnPhase
	Detail    string
	PodPhase  corev1.PodPhase
	// Exit is set for a pod in Failed or Succeeded.
	Exit *PodExit
	// Restarts and LastTerminated are the restart count of the main container of a live pod and how it last ended.
	Restarts       int32
	LastTerminated *Termination
	// LastEnded is how a pod that is gone last ended, from its events.
	LastEnded      *Termination
	Since          time.Time
	Schedule       ScheduleObservation
	ScheduleClass  string
	Pinned         bool
	ScheduleEvents []sandbox.ScheduleEvent
	// Scheduling, Image, Steps and GoldenVolume are the spawn substate of the pod.
	Scheduling   *SpawnScheduling
	Image        *SpawnImagePull
	Steps        []SpawnStepEvent
	GoldenVolume string
	Node         string
	DetachWait   *sandbox.Window
}

// InspectSandbox reads the state of the sandbox of box boxID within MaxInspectDuration.
// A read that ran longer cannot answer gone.
func (c *Client) InspectSandbox(ctx context.Context, boxID string) (SandboxState, error) {
	started := c.now()
	ctx, cancel := context.WithTimeout(ctx, MaxInspectDuration)
	defer cancel()
	st, err := c.inspectPlain(ctx, boxID)
	if err == nil && !st.Found && (ctx.Err() != nil || c.now().Sub(started) > MaxInspectDuration) {
		return SandboxState{}, fmt.Errorf("sandbox: inspect of %s ran longer than %s and cannot answer gone", boxID, MaxInspectDuration)
	}
	return st, err
}

// withUnclaimedSpawnState gives a state with no claim the spawn key and golden
// volume outcome.
func (c *Client) withUnclaimedSpawnState(ctx context.Context, name string, st SandboxState, err error) (SandboxState, error) {
	if err != nil {
		return st, err
	}
	res := c.withGoldenVolume(ctx, name, SpawnResult{Phase: PhaseProvisioning})
	st.Phase, st.GoldenVolume = res.Phase, res.GoldenVolume
	return st, nil
}

func podDisk(spec corev1.PodSpec) string {
	for _, v := range spec.Volumes {
		if v.PersistentVolumeClaim != nil {
			return v.PersistentVolumeClaim.ClaimName
		}
	}
	return ""
}

func podContainersRunning(pod *corev1.Pod) bool {
	if pod.Status.Phase != corev1.PodRunning || len(pod.Status.ContainerStatuses) == 0 {
		return false
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Running == nil {
			return false
		}
	}
	return true
}

func podExit(pod *corev1.Pod) *PodExit {
	if pod.Status.Phase != corev1.PodFailed && pod.Status.Phase != corev1.PodSucceeded {
		return nil
	}
	exit := &PodExit{Reason: pod.Status.Reason, Termination: podTerminationReason(pod)}
	for _, cs := range pod.Status.ContainerStatuses {
		if t := cs.State.Terminated; t != nil {
			exit.Code, exit.Message, exit.At = t.ExitCode, t.Message, t.FinishedAt.Time
			if exit.Reason == "" {
				exit.Reason = t.Reason
			}
			break
		}
	}
	if exit.At.IsZero() {
		exit.At = disruptionTime(pod)
	}
	return exit
}

// replaceMark is the replace seqlock of one box: a Lease that every Create of
// the box counts itself into and out of. Its resourceVersion changes with each
// count, so a reader that finds it unchanged and idle at both ends of a read
// knows that no replace overlapped the read. Only RepairReplaceLeases deletes a
// Lease, after ReplaceLeaseIdleAfter: an earlier delete would let a Create begin
// and end unseen.
type replaceMark struct {
	version  string
	inflight int
}

const (
	maxMarkRetries = 50
)

func replaceMarkName(sandboxName string) string { return sandboxName + "-replace" }

func (c *Client) readReplaceMark(ctx context.Context, name string) (replaceMark, error) {
	l, err := c.kubeClient.CoordinationV1().Leases(c.namespace).Get(ctx, replaceMarkName(name), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return replaceMark{}, nil
	}
	if err != nil {
		return replaceMark{}, fmt.Errorf("sandbox: read replace mark of %s: %w", name, err)
	}
	return c.markOf(l), nil
}

func (c *Client) markOf(l *coordinationv1.Lease) replaceMark {
	n, _ := strconv.Atoi(l.Annotations[c.labels.ReplaceInflightAnnotation])
	since, _ := time.Parse(time.RFC3339Nano, l.Annotations[c.labels.ReplaceSinceAnnotation])
	if n > 0 && c.now().Sub(since) > replaceMarkerTTL {
		n = 0
	}
	return replaceMark{version: l.ResourceVersion, inflight: n}
}

// MarkReplace counts a Create of boxID into the replace seqlock. The returned
// function counts it out. A Create must finish within MaxReplaceDuration, or
// the count expires.
func (c *Client) MarkReplace(ctx context.Context, boxID string) (func(), error) {
	name, err := c.sandboxName(boxID)
	if err != nil {
		return nil, err
	}
	if err := c.addInflight(ctx, boxID, name, 1); err != nil {
		return nil, err
	}
	return func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_ = c.addInflight(ctx, boxID, name, -1)
	}, nil
}

// MaxReplaceDuration bounds a Create that holds a count; the count expires after replaceMarkerTTL.
const MaxReplaceDuration = replaceMarkerTTL / 3

func (c *Client) addInflight(ctx context.Context, boxID, name string, delta int) error {
	leases := c.kubeClient.CoordinationV1().Leases(c.namespace)
	mark := replaceMarkName(name)
	for range maxMarkRetries {
		l, err := leases.Get(ctx, mark, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			if delta < 0 {
				return nil
			}
			l = &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{
				Name: mark, Labels: map[string]string{c.labels.ReplaceMarkerLabel: "true", c.labels.BoxIDLabel: boxID},
				Annotations: map[string]string{c.labels.ReplaceInflightAnnotation: "1", c.labels.ReplaceSinceAnnotation: c.now().UTC().Format(time.RFC3339Nano)},
			}}
			if _, err = leases.Create(ctx, l, metav1.CreateOptions{}); err == nil || !apierrors.IsAlreadyExists(err) {
				return wrapMarkErr(boxID, err)
			}
			continue
		}
		if err != nil {
			return wrapMarkErr(boxID, err)
		}
		n := max(c.markOf(l).inflight+delta, 0)
		if l.Annotations == nil {
			l.Annotations = map[string]string{}
		}
		l.Annotations[c.labels.ReplaceInflightAnnotation] = strconv.Itoa(n)
		if delta > 0 {
			l.Annotations[c.labels.ReplaceSinceAnnotation] = c.now().UTC().Format(time.RFC3339Nano)
		}
		if _, err = leases.Update(ctx, l, metav1.UpdateOptions{}); err == nil || !(apierrors.IsConflict(err) || apierrors.IsNotFound(err)) {
			return wrapMarkErr(boxID, err)
		}
	}
	return fmt.Errorf("sandbox: replace mark of %s: too many conflicts", boxID)
}

func wrapMarkErr(boxID string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("sandbox: replace mark of %s: %w", boxID, err)
}

// DiskUser is a live pod that mounts a box disk.
type DiskUser struct {
	Pod   string
	BoxID string
	// Job names the Job that controls the pod, from its job-name label; empty for a pod of no Job.
	Job         string
	Terminating bool
}

// DiskUsers lists the pods that mount the PVC pvc and have not ended.
func (c *Client) DiskUsers(ctx context.Context, pvc string) ([]DiskUser, error) {
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	var users []DiskUser
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
			continue
		}
		for _, v := range pod.Spec.Volumes {
			if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == pvc {
				users = append(users, DiskUser{Pod: pod.Name, BoxID: pod.Labels[c.labels.BoxIDLabel], Job: pod.Labels[jobNameLabel], Terminating: pod.DeletionTimestamp != nil})
				break
			}
		}
	}
	return users, nil
}

// ReplaceLeaseIdleAfter is how long a replace Lease must have gone without a
// count-in before RepairReplaceLeases deletes it. It is far longer than any
// Inspect read, which the Gone proof needs.
const ReplaceLeaseIdleAfter = 24 * time.Hour

// RepairReplaceLeases deletes each replace Lease that is idle and whose last
// count-in is older than idleAfter, fenced on the resourceVersion it read, so a
// Create that counts in meanwhile keeps its Lease. It returns the number deleted.
func (c *Client) RepairReplaceLeases(ctx context.Context, idleAfter time.Duration) (int, error) {
	leases := c.kubeClient.CoordinationV1().Leases(c.namespace)
	list, err := leases.List(ctx, metav1.ListOptions{LabelSelector: c.labels.ReplaceMarkerLabel + "=true"})
	if err != nil {
		return 0, fmt.Errorf("sandbox: list replace leases: %w", err)
	}
	deleted := 0
	for i := range list.Items {
		l := &list.Items[i]
		since, err := time.Parse(time.RFC3339Nano, l.Annotations[c.labels.ReplaceSinceAnnotation])
		if err != nil {
			c.stampReplaceSince(ctx, l)
			continue
		}
		if c.now().Sub(since) < idleAfter || c.markOf(l).inflight > 0 {
			continue
		}
		rv := l.ResourceVersion
		err = leases.Delete(ctx, l.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{ResourceVersion: &rv}})
		switch {
		case err == nil:
			deleted++
		case apierrors.IsNotFound(err) || apierrors.IsConflict(err):
		default:
			return deleted, fmt.Errorf("sandbox: delete replace lease %q: %w", l.Name, err)
		}
	}
	return deleted, nil
}

// stampReplaceSince gives a Lease with no readable since annotation one, and a
// count of 0, so a later repair deletes it. A count-in meanwhile fails the update.
func (c *Client) stampReplaceSince(ctx context.Context, l *coordinationv1.Lease) {
	if l.Annotations == nil {
		l.Annotations = map[string]string{}
	}
	l.Annotations[c.labels.ReplaceInflightAnnotation] = "0"
	l.Annotations[c.labels.ReplaceSinceAnnotation] = c.now().UTC().Format(time.RFC3339Nano)
	_, _ = c.kubeClient.CoordinationV1().Leases(c.namespace).Update(ctx, l, metav1.UpdateOptions{})
}

func (c *Client) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

// MaxInspectDuration bounds one InspectSandbox read, far below ReplaceLeaseIdleAfter,
// so an absent Lease that the read saw cannot have been deleted and recreated unseen.
const MaxInspectDuration = 2 * time.Minute
