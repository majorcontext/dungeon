package cluster

import (
	"context"
	"errors"
	"fmt"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/majorcontext/motte/volume"

	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/vocab"
)

// PVCJobState is the observed state of a PVC Job. Logs is set only for a failed Job.
type PVCJobState struct {
	Found     bool
	Running   bool
	Succeeded bool
	Failed    bool
	// FailReason is the Failed condition's reason, such as "DeadlineExceeded".
	FailReason string
	// ExitCode is the exit status of the task container of a failed Job, and -1 when no pod holds a terminated task container.
	ExitCode int
	Started  time.Time
	// Stockout is set while the pod cannot schedule for lack of capacity.
	Stockout bool
	// Zones are the zones that the autoscaler events of a stocked-out pod name.
	Zones []string
	// PullError is the container waiting reason while the node cannot pull the image.
	PullError string
	Logs      string
}

// StartPVCJob creates the Job and returns without waiting. A running or
// succeeded Job of the same name is kept; a failed one is deleted and
// recreated. A non-empty spec.BootEnv is delivered as a Secret of the Job's
// name that the container reads as environment variables.
func (c *Client) StartPVCJob(ctx context.Context, spec PVCJobSpec) error {
	if spec.ServiceAccountName == "" {
		return fmt.Errorf("sandbox: pvc job %q: ServiceAccountName is required (refusing to run under the namespace-default service account)", spec.Name)
	}
	if _, known := vocab.ShapeByClass[spec.Class]; spec.Class != "" && !known {
		return fmt.Errorf("sandbox: pvc job %q: unknown size class %q", spec.Name, spec.Class)
	}
	if spec.Placement == (NodePlacement{}) {
		spec.Placement = c.Placement
	}
	if err := validateJobWorkspace(spec); err != nil {
		return err
	}
	timeout := pvcJobTimeout
	if spec.Timeout > 0 {
		timeout = spec.Timeout
	}
	jobClient := c.kubeClient.BatchV1().Jobs(c.namespace)
	job := buildPVCBatchJob(spec, c.labels.DiskVolumeName, c.namespace, timeout)
	c.plainJob(job, spec)
	existing, err := jobClient.Get(ctx, spec.Name, metav1.GetOptions{})
	var created *batchv1.Job
	switch {
	case err == nil && (!jobDone(existing) || jobSucceeded(existing)):
		return c.finishJobStart(ctx, spec, existing)
	case err == nil:
		if err := c.deleteTaskSecret(ctx, spec.Name); err != nil {
			return err
		}
		if err := c.recreateFailedPVCJob(ctx, jobClient, spec.Name, job); err != nil {
			return err
		}
		created, err = jobClient.Get(ctx, spec.Name, metav1.GetOptions{})
	case apierrors.IsNotFound(err):
		if err := c.deleteTaskSecret(ctx, spec.Name); err != nil {
			return err
		}
		created, err = jobClient.Create(ctx, job, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			created, err = jobClient.Get(ctx, spec.Name, metav1.GetOptions{})
		}
	}
	if err != nil {
		return fmt.Errorf("sandbox: start pvc job %q: %w", spec.Name, err)
	}
	return c.finishJobStart(ctx, spec, created)
}

func (c *Client) finishJobStart(ctx context.Context, spec PVCJobSpec, job *batchv1.Job) error {
	if err := c.ensureTaskSecret(ctx, spec, job); err != nil {
		return err
	}
	if err := c.ensureGrantSecret(ctx, spec, job); err != nil {
		return err
	}
	return c.startPlainJob(ctx, job, spec.PVCName)
}

// ensureTaskSecret creates the Secret owned by the Job, so the Job's removal removes it.
func (c *Client) ensureTaskSecret(ctx context.Context, spec PVCJobSpec, job *batchv1.Job) error {
	if len(spec.BootEnv) == 0 {
		return nil
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: spec.Name, Namespace: c.namespace,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: job.UID}},
		},
		StringData: spec.BootEnv,
	}
	_, err := c.kubeClient.CoreV1().Secrets(c.namespace).Create(ctx, secret, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("sandbox: write pvc job %q boot secret: %w", spec.Name, err)
	}
	return nil
}

func (c *Client) deleteTaskSecret(ctx context.Context, name string) error {
	for _, secret := range []string{name, grantSecretName(name)} {
		err := c.kubeClient.CoreV1().Secrets(c.namespace).Delete(ctx, secret, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("sandbox: delete pvc job %q secret %q: %w", name, secret, err)
		}
	}
	return nil
}

// PVCJobState reads the Job and its pod. A missing Job is Found false.
func (c *Client) PVCJobState(ctx context.Context, name string) (PVCJobState, error) {
	job, err := c.kubeClient.BatchV1().Jobs(c.namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return PVCJobState{}, nil
	}
	if err != nil {
		return PVCJobState{}, fmt.Errorf("sandbox: get pvc job %q: %w", name, err)
	}
	st := PVCJobState{Found: true, Started: job.CreationTimestamp.Time}
	switch {
	case jobSucceeded(job):
		st.Succeeded = true
		return st, nil
	case jobDone(job):
		st.Failed = true
		st.FailReason = jobFailReason(job)
		st.ExitCode = c.jobExitCode(ctx, job)
		if st.Logs, err = c.jobLogs(ctx, name, pvcJobContainerName); err != nil {
			st.Logs = "logs unavailable: " + err.Error()
		}
		return st, nil
	}
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: jobNameLabel + "=" + name})
	if err != nil {
		return PVCJobState{}, fmt.Errorf("sandbox: list pods of pvc job %q: %w", name, err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if owner := metav1.GetControllerOf(pod); owner == nil || owner.UID != job.UID {
			continue
		}
		switch {
		case pod.Spec.NodeName == "":
			events := c.eventsForPod(ctx, pod)
			if st.Stockout = classifyScheduleOutcome(events) == sandbox.ScheduleOutcomeStockout; st.Stockout {
				st.Zones = scaleUpZones(events)
			}
		case pod.Status.Phase == corev1.PodPending:
			if reason := containerWaitingReason(pod); reason == "ImagePullBackOff" || reason == "ErrImagePull" {
				st.PullError = reason
			}
		default:
			st.Running = true
		}
	}
	return st, nil
}

func (c *Client) jobExitCode(ctx context.Context, job *batchv1.Job) int {
	const unknown = -1
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: jobNameLabel + "=" + job.Name})
	if err != nil {
		return unknown
	}
	for i := range pods.Items {
		if owner := metav1.GetControllerOf(&pods.Items[i]); owner == nil || owner.UID != job.UID {
			continue
		}
		for _, cs := range pods.Items[i].Status.ContainerStatuses {
			if cs.Name == pvcJobContainerName && cs.State.Terminated != nil {
				return int(cs.State.Terminated.ExitCode)
			}
		}
	}
	return unknown
}

func jobFailReason(job *batchv1.Job) string {
	for _, cond := range job.Status.Conditions {
		if cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue {
			return cond.Reason
		}
	}
	return ""
}

// PVCJobVersion is the object version of a Job that a delete is fenced on.
// The zero value fences nothing.
type PVCJobVersion struct {
	UID             types.UID
	ResourceVersion string
}

// ErrPVCJobChanged means the Job was replaced or changed since it was read.
var ErrPVCJobChanged = errors.New("sandbox: pvc job changed since it was read")

// DeletePVCJob removes the Job and its pods. A missing Job is not an error. A
// version removes only that Job version, fails ErrPVCJobChanged for any other,
// and removes the boot Secret only when that Job owns it, so the Job of a newer
// attempt under the same name survives.
func (c *Client) DeletePVCJob(ctx context.Context, name string, v PVCJobVersion) error {
	propagation := metav1.DeletePropagationBackground
	opts := metav1.DeleteOptions{PropagationPolicy: &propagation}
	if v.UID != "" {
		opts.Preconditions = &metav1.Preconditions{UID: &v.UID}
		if v.ResourceVersion != "" {
			opts.Preconditions.ResourceVersion = &v.ResourceVersion
		}
	}
	err := c.kubeClient.BatchV1().Jobs(c.namespace).Delete(ctx, name, opts)
	switch {
	case apierrors.IsConflict(err):
		return fmt.Errorf("%w: %q", ErrPVCJobChanged, name)
	case err != nil && !apierrors.IsNotFound(err):
		return fmt.Errorf("sandbox: delete pvc job %q: %w", name, err)
	}
	if v.UID == "" {
		return c.deleteTaskSecret(ctx, name)
	}
	return c.deleteTaskSecretOf(ctx, name, v.UID)
}

// deleteTaskSecretOf deletes the Secret name when the Job uid owns it. It lists
// by name, because the control plane may not get a Secret.
func (c *Client) deleteTaskSecretOf(ctx context.Context, name string, uid types.UID) error {
	secrets := c.kubeClient.CoreV1().Secrets(c.namespace)
	list, err := secrets.List(ctx, metav1.ListOptions{FieldSelector: "metadata.name=" + name})
	if err != nil {
		return fmt.Errorf("sandbox: list pvc job %q boot secret: %w", name, redactedAPIError(err))
	}
	for i := range list.Items {
		s := &list.Items[i]
		if s.Name != name {
			continue
		}
		for _, ref := range s.OwnerReferences {
			if ref.UID == uid {
				err = secrets.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &s.UID}})
				if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
					return fmt.Errorf("sandbox: delete pvc job %q boot secret: %w", name, redactedAPIError(err))
				}
				return nil
			}
		}
	}
	return nil
}

const jobWorkspaceVolumeName = "workspace"

func validateJobWorkspace(spec PVCJobSpec) error {
	if err := validateJobWorkspaceMount(spec, spec.Workspace); err != nil {
		return err
	}
	if len(spec.Extra) > 0 && spec.Workspace == nil {
		return fmt.Errorf("%w: a job takes extra workspaces only with a workspace", sandbox.ErrWorkspaceInvalid)
	}
	if len(spec.Extra) > sandbox.MaxExtraWorkspaces {
		return fmt.Errorf("%w: a job takes at most %d extra workspaces", sandbox.ErrWorkspaceInvalid, sandbox.MaxExtraWorkspaces)
	}
	for _, e := range spec.Extra {
		if e.Mount == nil || e.Mount.Mode != spec.Workspace.Mode {
			return fmt.Errorf("%w: an extra workspace is served in another mode than the workspace", sandbox.ErrWorkspaceInvalid)
		}
		if err := validateJobWorkspaceMount(spec, e.Mount); err != nil {
			return err
		}
	}
	return nil
}

func validateJobWorkspaceMount(spec PVCJobSpec, w *WorkspaceMount) error {
	switch {
	case w == nil:
		return nil
	case spec.PVCName != "":
		return fmt.Errorf("%w: a job takes a workspace or a disk, not both", sandbox.ErrWorkspaceInvalid)
	case w.Mode == sandbox.WorkspaceMount:
		if w.CSIDriver == "" {
			return fmt.Errorf("%w: a mounted workspace needs the node plugin driver", sandbox.ErrWorkspaceInvalid)
		}
	case w.Mode != sandbox.WorkspaceMaterialize:
		return fmt.Errorf("%w: a task serves the mount and materialize modes, not %q", sandbox.ErrWorkspaceInvalid, w.Mode)
	case !isDigestPinned(w.Image):
		return notDigestError(w.Image)
	case len(w.Grant) == 0:
		return fmt.Errorf("%w: a materialized workspace needs a store grant", sandbox.ErrWorkspaceInvalid)
	}
	return nil
}

func addJobWorkspace(spec PVCJobSpec, main *corev1.Container, volumes []corev1.Volume) ([]corev1.Container, []corev1.Volume) {
	inits, volumes := addJobWorkspaceAt(spec, spec.Workspace, jobWorkspaceVolumeName, volume.GrantEnv, sandbox.WorkspacePath, main, volumes)
	for i, e := range spec.Extra {
		var init []corev1.Container
		init, volumes = addJobWorkspaceAt(spec, e.Mount, extraVolumeName(i), extraGrantKey(i), e.Path, main, volumes)
		inits = append(inits, init...)
	}
	return inits, volumes
}

func extraVolumeName(i int) string { return fmt.Sprintf("%s-extra-%d", jobWorkspaceVolumeName, i) }

func extraGrantKey(i int) string { return fmt.Sprintf("%s-extra-%d", volume.GrantEnv, i) }

func addJobWorkspaceAt(spec PVCJobSpec, w *WorkspaceMount, name, grantKey, path string, main *corev1.Container, volumes []corev1.Volume) ([]corev1.Container, []corev1.Volume) {
	if w.Mode == sandbox.WorkspaceMount {
		readOnly := true
		volumes = append(volumes, corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{
			CSI: &corev1.CSIVolumeSource{Driver: w.CSIDriver, ReadOnly: &readOnly, VolumeAttributes: w.Attributes},
		}})
		main.VolumeMounts = append(main.VolumeMounts, corev1.VolumeMount{Name: name, MountPath: path, ReadOnly: true})
		return nil, volumes
	}
	volumes = append(volumes, corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
	main.VolumeMounts = append(main.VolumeMounts, corev1.VolumeMount{Name: name, MountPath: path, SubPath: WorkspaceDiskDir, ReadOnly: true})
	grant := &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: grantSecretName(spec.Name)}, Key: grantKey}
	init := corev1.Container{
		Name:            name,
		Image:           w.Image,
		Args:            append([]string{"materialize"}, w.Args...),
		Env:             []corev1.EnvVar{{Name: volume.GrantEnv, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: grant}}},
		EnvFrom:         envFromSecret(w.EnvSecret),
		SecurityContext: sandboxSecurityContext(),
		VolumeMounts:    []corev1.VolumeMount{{Name: name, MountPath: WorkspaceDiskAt}},
		Resources:       corev1.ResourceRequirements{Requests: workspaceInitResources, Limits: workspaceInitResources},
	}
	return []corev1.Container{init}, volumes
}

func grantSecretName(job string) string { return job + "-grant" }

func (c *Client) ensureGrantSecret(ctx context.Context, spec PVCJobSpec, job *batchv1.Job) error {
	if spec.Workspace == nil || spec.Workspace.Mode != sandbox.WorkspaceMaterialize {
		return nil
	}
	grants := map[string]string{volume.GrantEnv: string(spec.Workspace.Grant)}
	for i, e := range spec.Extra {
		grants[extraGrantKey(i)] = string(e.Mount.Grant)
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: grantSecretName(spec.Name), Namespace: c.namespace,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: job.UID}},
		},
		StringData: grants,
	}
	_, err := c.kubeClient.CoreV1().Secrets(c.namespace).Create(ctx, secret, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("sandbox: write pvc job %q grant secret: %w", spec.Name, err)
	}
	return nil
}
