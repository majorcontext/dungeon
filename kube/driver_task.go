package kube

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"regexp"
	"strconv"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/vocab"
)

var taskNamePattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

// maxJobName is the longest Job name whose pods keep a valid label value.
const maxJobName = 63

func (d *Driver) taskJobName(b sandbox.Key, name, token string) (string, error) {
	if !taskNamePattern.MatchString(name) {
		return "", fmt.Errorf("kube: task name %q is not a DNS label", name)
	}
	boxName, err := d.sandboxName(string(b))
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(token))
	job := name + "-" + boxName + "-" + hex.EncodeToString(sum[:8])
	if len(job) > maxJobName {
		return "", fmt.Errorf("kube: job name %q is longer than %d", job, maxJobName)
	}
	return job, nil
}

func (d *Driver) taskLabels(spec sandbox.TaskSpec) map[string]string {
	labels := map[string]string{
		d.Client.Labels().TaskBoxLabel:    string(spec.Box),
		d.Client.Labels().TaskNameLabel:   spec.Name,
		d.Client.Labels().SpawnTokenLabel: spec.Fence.Token,
	}
	if spec.Fence.Epoch != 0 {
		labels[d.Client.Labels().ClaimEpochLabel] = strconv.FormatUint(spec.Fence.Epoch, 10)
	}
	return labels
}

func (d *Driver) taskFence(labels map[string]string) sandbox.Fence {
	epoch, _ := strconv.ParseUint(labels[d.Client.Labels().ClaimEpochLabel], 10, 64)
	return sandbox.Fence{Epoch: epoch, Token: labels[d.Client.Labels().SpawnTokenLabel]}
}

// RunTask runs the task as a Job. Boot is a JSON object of strings that the
// container reads as environment variables.
func (d *Driver) RunTask(ctx context.Context, spec sandbox.TaskSpec) error {
	if spec.Fence.Token == "" {
		return fmt.Errorf("%w: the fence has no token", sandbox.ErrSuperseded)
	}
	if _, known := vocab.ShapeByClass[spec.Class]; spec.Class != "" && !known {
		return fmt.Errorf("kube: task %q has unknown size class %q", spec.Name, spec.Class)
	}
	job, err := d.taskJobName(spec.Box, spec.Name, spec.Fence.Token)
	if err != nil {
		return err
	}
	var bootEnv map[string]string
	if len(spec.Boot) > 0 {
		if err := json.Unmarshal(spec.Boot, &bootEnv); err != nil {
			return fmt.Errorf("kube: task %q boot is not a JSON object of strings: %w", spec.Name, err)
		}
	}
	if err := spec.ValidateExtra(); err != nil {
		return err
	}
	ws, err := d.taskWorkspace(spec)
	if err != nil {
		return err
	}
	extra, err := d.taskExtra(spec)
	if err != nil {
		return err
	}
	pj := cluster.PVCJobSpec{
		Name:                    job,
		Image:                   spec.Image,
		Command:                 spec.Command,
		Env:                     map[string]string{"SANDBOX_SESSION_DIR": durableSessionDir},
		BootEnv:                 bootEnv,
		ServiceAccountName:      d.TaskServiceAccount,
		CPUMillis:               cmp.Or(spec.CPUMillis, archiveJobCPUMillis),
		MemoryMiB:               cmp.Or(spec.MemoryMiB, archiveJobMemoryMiB),
		EphemeralStorageGiB:     cmp.Or(spec.EphemeralGiB, archiveJobEphemeralStorageGiB),
		TTLSecondsAfterFinished: archiveJobTTLSeconds,
		Timeout:                 spec.Deadline,
		Labels:                  d.taskLabels(spec),
		Workspace:               ws,
		Extra:                   extra,
		Class:                   spec.Class,
	}
	switch len(spec.Mounts) {
	case 0:
	case 1:
		ref, err := d.volumeRef(spec.Mounts[0])
		if err != nil {
			return err
		}
		if err := d.checkTaskMount(ctx, ref, job); err != nil {
			return err
		}
		if err := d.Client.MarkDiskMounted(ctx, ref); err != nil {
			return err
		}
		pj.PVCName, pj.MountPath = ref, diskMountPath
	default:
		return fmt.Errorf("kube: task %q mounts %d volumes, at most one is supported", spec.Name, len(spec.Mounts))
	}
	return d.Client.StartPVCJob(ctx, pj)
}

func (d *Driver) taskWorkspace(spec sandbox.TaskSpec) (*cluster.WorkspaceMount, error) {
	if spec.Workspace.Volume.IsZero() {
		return nil, nil
	}
	if len(spec.Mounts) > 0 {
		return nil, fmt.Errorf("%w: task %q takes a workspace or a disk, not both", sandbox.ErrWorkspaceInvalid, spec.Name)
	}
	return d.workspaceMount(sandbox.Spec{Workspace: spec.Workspace, Fence: spec.Fence})
}

func (d *Driver) taskExtra(spec sandbox.TaskSpec) ([]cluster.JobWorkspace, error) {
	var out []cluster.JobWorkspace
	for _, e := range spec.Extra {
		m, err := d.workspaceMount(sandbox.Spec{Workspace: e.Workspace, Fence: spec.Fence})
		if err != nil {
			return nil, err
		}
		out = append(out, cluster.JobWorkspace{Mount: m, Path: e.Path})
	}
	return out, nil
}

// checkTaskMount refuses a volume that a pod other than this task's holds.
func (d *Driver) checkTaskMount(ctx context.Context, ref, job string) error {
	users, err := d.Client.DiskUsers(ctx, ref)
	if err != nil {
		return err
	}
	for _, u := range users {
		if u.Job != job {
			return fmt.Errorf("%w: %s is mounted by pod %s", sandbox.ErrInUse, ref, u.Pod)
		}
	}
	return nil
}

func (d *Driver) TaskStatus(ctx context.Context, b sandbox.Key, name, token string) (sandbox.Status, error) {
	job, err := d.taskJobName(b, name, token)
	if err != nil {
		return sandbox.Status{}, err
	}
	st, err := d.Client.PVCJobState(ctx, job)
	if err != nil {
		return sandbox.Status{}, err
	}
	out := sandbox.Status{Since: st.Started}
	switch {
	case !st.Found:
		out.Phase = sandbox.PhaseGone
	case st.Succeeded:
		out.Phase, out.Exit = sandbox.PhaseExited, &sandbox.Exit{}
	case st.Failed:
		d.logger().WarnContext(ctx, "task failed", "box_id", string(b), "task", name, "reason", st.FailReason, "logs", st.Logs)
		out.Phase, out.Exit = sandbox.PhaseExited, &sandbox.Exit{Code: cmp.Or(st.ExitCode, 1), Reason: st.FailReason, NoStatus: st.ExitCode <= 0}
	case st.PullError != "":
		out.Phase, out.Detail = sandbox.PhaseImageError, st.PullError
	case st.Stockout:
		out.Phase, out.Schedule = sandbox.PhasePending, &sandbox.Schedule{Outcome: "stockout", Zones: st.Zones}
	case st.Running:
		out.Phase = sandbox.PhaseRunning
	default:
		out.Phase = sandbox.PhasePending
	}
	return out, nil
}

// DeleteTask removes the Jobs of the task that f may act on. A Job of a later
// or unprovable holder stays and fails ErrFenced. A Job with no fence labels
// is a legacy survivor and counts as an earlier holder's. A Job that changed
// since it was read is read again, a few times.
func (d *Driver) DeleteTask(ctx context.Context, b sandbox.Key, name string, f sandbox.Fence) error {
	legacy, err := d.taskJobName(b, name, f.Token)
	if err != nil {
		return err
	}
	for range deleteTaskAttempts {
		err = d.deleteTaskOnce(ctx, b, name, legacy, f)
		if !errors.Is(err, cluster.ErrPVCJobChanged) {
			return err
		}
	}
	return fmt.Errorf("%w: task %s of %s kept changing: %w", sandbox.ErrFenced, name, b, err)
}

const deleteTaskAttempts = 5

func (d *Driver) deleteTaskOnce(ctx context.Context, b sandbox.Key, name, legacy string, f sandbox.Fence) error {
	jobs, err := d.Client.ListPVCJobs(ctx, d.Client.Labels().TaskBoxLabel+"="+string(b)+","+d.Client.Labels().TaskNameLabel+"="+name)
	if err != nil {
		return err
	}
	if !hasJob(jobs, legacy) {
		if st, err := d.Client.PVCJobState(ctx, legacy); err != nil {
			return err
		} else if st.Found {
			jobs = append(jobs, cluster.PVCJobInfo{Name: legacy})
		}
	}
	for _, j := range jobs {
		if !sandbox.Acts(d.taskFence(j.Labels), f, sandbox.ForDelete) {
			return fmt.Errorf("%w: task %s of %s belongs to a later or unprovable holder", sandbox.ErrFenced, name, b)
		}
	}
	for _, j := range jobs {
		if err := d.Client.DeletePVCJob(ctx, j.Name, cluster.PVCJobVersion{UID: j.UID, ResourceVersion: j.ResourceVersion}); err != nil {
			return err
		}
	}
	return nil
}

func hasJob(jobs []cluster.PVCJobInfo, name string) bool {
	for _, j := range jobs {
		if j.Name == name {
			return true
		}
	}
	return false
}

func (d *Driver) listTasks(ctx context.Context) iter.Seq2[sandbox.Object, error] {
	return func(yield func(sandbox.Object, error) bool) {
		jobs, err := d.Client.ListPVCJobs(ctx, d.Client.Labels().TaskBoxLabel)
		if err != nil {
			yield(sandbox.Object{}, err)
			return
		}
		for _, j := range jobs {
			o := sandbox.Object{Kind: sandbox.KindTask, Box: sandbox.Key(j.Labels[d.Client.Labels().TaskBoxLabel]), Name: j.Labels[d.Client.Labels().TaskNameLabel], Fence: d.taskFence(j.Labels), Since: j.Created}
			if !yield(o, nil) {
				return
			}
		}
	}
}
