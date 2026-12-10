package cluster

import (
	"context"
	"fmt"
	"maps"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	batchv1client "k8s.io/client-go/kubernetes/typed/batch/v1"

	"go.majorcontext.com/dungeon/sandbox"
	"go.majorcontext.com/dungeon/sandbox/vocab"
)

// pvcJobContainerName is the name given to every PVC-mounted archive Job's
// single container.
const pvcJobContainerName = "run"

// PVCJobSpec is a one-off, bounded Job that mounts a box's PVC and runs one
// command against it. The mount is read-only.
// JobWorkspace is an extra workspace of a job and the path it is mounted at.
type JobWorkspace struct {
	Mount *WorkspaceMount
	Path  string
}

type PVCJobSpec struct {
	// Name must be deterministic per (box, kind), so a retry of the whole
	// workflow finds the same Job and does not collide on a new Create.
	Name string

	Image   string
	Command []string
	Env     map[string]string

	ServiceAccountName string

	CPUMillis           int
	MemoryMiB           int
	EphemeralStorageGiB int

	// An empty PVCName runs the Job with no volume. The export Job needs this
	// for a box with no disk, where mounting a missing PVC leaves the pod Pending.
	PVCName string
	// MountPath is the path a live box mounts its disk at, so scripts need no
	// path translation. It is ignored when PVCName is empty.
	MountPath string
	// Workspace mounts a virtual workspace read-only at sandbox.WorkspacePath.
	Workspace *WorkspaceMount
	// Extra mounts more virtual workspaces read-only at their own paths. It needs Workspace, in the same mode.
	Extra []JobWorkspace
	// Class selects only the node pool of that size class on a runsc site that has a small-box pool. Empty selects every runsc pool. It changes placement only, never the resource requests.
	Class vocab.SizeClass
	// Timeout bounds the Job. Zero means pvcJobTimeout.
	Timeout time.Duration

	TTLSecondsAfterFinished int32

	BootEnv map[string]string

	// Labels go on the Job and its pod, so a task is found by its box, name and claim.
	Labels map[string]string

	// A non-zero Placement wins. An unset one resolves to the fleet placement.
	Placement NodePlacement
}

func podJobLabels(spec PVCJobSpec) map[string]string {
	labels := maps.Clone(spec.Labels)
	if labels == nil {
		labels = map[string]string{}
	}
	labels[jobNameLabel] = spec.Name
	return labels
}

// A background-propagation delete returns before the old name is free, so the
// recreate loop polls for it. The pod is already terminal, so the wait is short.
const (
	pvcJobRecreatePollInterval = 500 * time.Millisecond
	pvcJobRecreateMaxAttempts  = 10
)

// recreateFailedPVCJob deletes a failed Job and recreates it, so a retry gets a
// new attempt and does not re-observe one stale failure.
func (c *Client) recreateFailedPVCJob(ctx context.Context, jobClient batchv1client.JobInterface, name string, job *batchv1.Job) error {
	propagation := metav1.DeletePropagationBackground
	if err := jobClient.Delete(ctx, name, metav1.DeleteOptions{PropagationPolicy: &propagation}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("sandbox: delete stale failed pvc job %q: %w", name, err)
	}

	for attempt := 0; attempt < pvcJobRecreateMaxAttempts; attempt++ {
		_, err := jobClient.Create(ctx, job, metav1.CreateOptions{})
		if err == nil {
			return nil
		}
		if !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("sandbox: recreate pvc job %q after stale failure: %w", name, err)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("sandbox: recreate pvc job %q after stale failure: %w", name, ctx.Err())
		case <-time.After(pvcJobRecreatePollInterval):
		}
	}
	return fmt.Errorf("sandbox: recreate pvc job %q after stale failure: old job did not free up after %d attempts", name, pvcJobRecreateMaxAttempts)
}

// pvcJobTimeout bounds every PVC job.
const pvcJobTimeout = 10 * time.Minute

// buildPVCBatchJob sets BackoffLimit 0 because retry belongs to the caller's
// resume in StartPVCJob. ActiveDeadlineSeconds is the cluster-side backstop. It
// omits the volume and mount when PVCName is empty.
func buildPVCBatchJob(spec PVCJobSpec, volumeName, namespace string, timeout time.Duration) *batchv1.Job {
	cpu := resource.NewMilliQuantity(int64(spec.CPUMillis), resource.DecimalSI)
	mem := resource.NewQuantity(int64(spec.MemoryMiB)*1024*1024, resource.BinarySI)
	resources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: *cpu, corev1.ResourceMemory: *mem},
		Limits:   corev1.ResourceList{corev1.ResourceCPU: *cpu, corev1.ResourceMemory: *mem},
	}
	if spec.EphemeralStorageGiB > 0 {
		eph := resource.NewQuantity(int64(spec.EphemeralStorageGiB)*1024*1024*1024, resource.BinarySI)
		resources.Requests[corev1.ResourceEphemeralStorage] = *eph
		resources.Limits[corev1.ResourceEphemeralStorage] = *eph
	}

	container := corev1.Container{
		Name:      pvcJobContainerName,
		Image:     spec.Image,
		Command:   spec.Command,
		Resources: resources,
	}
	if len(spec.BootEnv) > 0 {
		container.EnvFrom = []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: spec.Name}}}}
	}
	for _, k := range sortedKeys(spec.Env) {
		container.Env = append(container.Env, corev1.EnvVar{Name: k, Value: spec.Env[k]})
	}

	var volumes []corev1.Volume
	if spec.PVCName != "" {
		container.VolumeMounts = []corev1.VolumeMount{
			{Name: volumeName, MountPath: spec.MountPath, ReadOnly: true},
		}
		volumes = []corev1.Volume{
			{
				Name: volumeName,
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: spec.PVCName,
						ReadOnly:  true,
					},
				},
			},
		}
	}

	var initContainers []corev1.Container
	if spec.Workspace != nil {
		initContainers, volumes = addJobWorkspace(spec, &container, volumes)
	}

	backoffLimit := int32(0)
	ttl := spec.TTLSecondsAfterFinished
	d := int64(timeout.Seconds())
	if d < 1 {
		d = 1
	}

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: spec.Name, Namespace: namespace, Labels: maps.Clone(spec.Labels)},
		Spec: batchv1.JobSpec{
			ActiveDeadlineSeconds:   &d,
			TTLSecondsAfterFinished: &ttl,
			BackoffLimit:            &backoffLimit,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podJobLabels(spec),
				},
				Spec: corev1.PodSpec{
					InitContainers:     initContainers,
					Containers:         []corev1.Container{container},
					RestartPolicy:      corev1.RestartPolicyNever,
					ServiceAccountName: spec.ServiceAccountName,
					Volumes:            volumes,
				},
			},
		},
	}
	return job
}

func (c *Client) plainJob(job *batchv1.Job, spec PVCJobSpec) {
	podSpec := &job.Spec.Template.Spec
	podSpec.AutomountServiceAccountToken = boolPtr(false)
	podSpec.SecurityContext = &corev1.PodSecurityContext{
		RunAsNonRoot:        boolPtr(true),
		RunAsUser:           int64Ptr(sandboxRunAsUID),
		FSGroup:             int64Ptr(fsGroupVolumeGID),
		FSGroupChangePolicy: fsGroupChangePolicyPtr(corev1.FSGroupChangeOnRootMismatch),
	}
	podSpec.Containers[0].SecurityContext = sandboxSecurityContext()
	if spec.Class != "" && c.RunscProfile() && len(c.RunscSmallNodeLabels) > 0 {
		c.plainRuntimeOf(spec.Class).apply(podSpec, spec.Placement.Arch())
	} else {
		c.applyAnyRunscPool(podSpec, spec.Placement.Arch())
	}
	if w := spec.Workspace; w != nil && w.Mode == sandbox.WorkspaceMount {
		addPreferredNodeTerms(podSpec, w.Preferred)
	}
	if spec.PVCName != "" {
		job.Spec.Suspend = boolPtr(true)
	}
}
