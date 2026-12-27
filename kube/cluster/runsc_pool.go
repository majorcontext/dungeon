package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"

	"go.majorcontext.com/dungeon/sandbox"
)

const (
	runscReplicaPrefix = "gp-"
	// RunscReplicaStaleAfter is how long a replica may stay unready before the reconcile replaces it.
	RunscReplicaStaleAfter = 15 * time.Minute
	// JJReplicaClaimMaxAge keeps a jj replica claimable for less time than the workspace sweep waits, so the
	// sweep never meets a workspace that a box can still adopt.
	JJReplicaClaimMaxAge = 23 * time.Hour
	runscOrphanPVCAge    = time.Hour
	runscClaimCandidates = 3
	// runscClaimTTL bounds a claim; a claim Lease older than it belongs to a claimer that died.
	runscClaimTTL = 2 * time.Minute
)

// RunscReplicaName names a new replica of pool.
func RunscReplicaName(pool string) string {
	return runscReplicaPrefix + pool + "-" + utilrand.String(5)
}

func runscPoolPolicyName(pool string) string { return runscReplicaPrefix + pool }

// EnsureRunscGoldenPool writes the pool NetworkPolicy and the pool agent Secret of
// the current replica revision, and returns spec with that Secret named.
func (c *Client) EnsureRunscGoldenPool(ctx context.Context, spec GoldenPoolSpec) (GoldenPoolSpec, error) {
	if spec.Name == "" || spec.Workspace == nil && (spec.SnapshotName == "" || spec.DiskSizeGiB <= 0 || spec.DiskStorageClass == "") {
		return spec, fmt.Errorf("sandbox: golden pool %q: name, snapshot, disk size and storage class are required", spec.Name)
	}
	pod, pvc, err := c.runscReplica(spec, spec.Name)
	if err != nil {
		return spec, err
	}
	var pvcSpec any
	if pvc != nil {
		pvcSpec = pvc.Spec
	}
	raw, err := json.Marshal([]any{pod.Spec, pvcSpec})
	if err != nil {
		return spec, err
	}
	sum := sha256.Sum256(raw)
	spec.poolAgentSecret = poolAgentSecretName(spec.Name, hex.EncodeToString(sum[:]))
	if err := c.ensurePoolAgentSecret(ctx, spec.Name, spec.poolAgentSecret); err != nil {
		return spec, err
	}
	return spec, c.ensureRunscPoolPolicy(ctx, spec)
}

func (c *Client) ensureRunscPoolPolicy(ctx context.Context, spec GoldenPoolSpec) error {
	pol, err := c.plainPolicy(BoxSpec{Name: runscPoolPolicyName(spec.Name), GatekeeperEgressPort: spec.GatekeeperEgressPort, ControlPlanePodCIDRs: spec.ControlPlanePodCIDRs, NoPublicEgress: spec.NoPublicEgress})
	if err != nil {
		return err
	}
	pol.Labels = map[string]string{c.labels.GoldenPoolLabelKey: spec.Name}
	pol.Spec.PodSelector = metav1.LabelSelector{MatchLabels: map[string]string{c.labels.GoldenPoolLabelKey: spec.Name, c.labels.PlainSandboxLabel: "true"}}
	policies := c.kubeClient.NetworkingV1().NetworkPolicies(c.namespace)
	cur, err := policies.Get(ctx, pol.Name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		_, err = policies.Create(ctx, pol, metav1.CreateOptions{})
	case err == nil:
		pol.ResourceVersion = cur.ResourceVersion
		_, err = policies.Update(ctx, pol, metav1.UpdateOptions{})
	}
	if err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("sandbox: write pool network policy %q: %w", pol.Name, err)
	}
	return nil
}

// runscReplica builds the bare Pod and PVC of a replica named name.
func (c *Client) runscReplica(spec GoldenPoolSpec, name string) (*corev1.Pod, *corev1.PersistentVolumeClaim, error) {
	bs := c.labels.goldenPoolBoxSpec(spec)
	bs.Name, bs.runtime, bs.Readiness = name, c.plainRuntimeOf(spec.Class), c.readiness
	bs.Workspace, bs.MountPath = spec.workspaceFor(name), goldenPoolDiskMountPath
	if spec.EnvSecret {
		bs.EnvFromSecret = ReplicaEnvSecretName(name)
	}
	if bs.Workspace == nil {
		bs.DiskRef = name
	}
	bs.PodLabels = mergeStrings(bs.PodLabels, map[string]string{c.labels.PlainSandboxLabel: "true"})
	ps, err := c.podShape().buildPodSpec(bs)
	if err != nil {
		return nil, nil, err
	}
	c.podShape().addPoolAgent(&ps, spec.poolAgentSecret)
	client := spec.EgressClient
	if client == "" {
		client = NewEgressClient()
	}
	// The spec selects on bs.PodLabels, so a label of one Pod must stay out of them.
	podLabels := mergeStrings(bs.PodLabels, map[string]string{c.labels.EgressClientLabel: client})
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.namespace, Labels: podLabels}, Spec: ps}
	if spec.Workspace != nil {
		return pod, nil, nil
	}
	pvc := buildPVC(name, c.namespace, spec.DiskStorageClass, spec.DiskSizeGiB)
	pvc.Labels = map[string]string{c.labels.GoldenPoolLabelKey: spec.Name}
	pvc.Spec.DataSource = goldenDataSourceRef(spec.SnapshotName)
	return pod, pvc, nil
}

// CreateRunscGoldenReplica creates the PVC and the Pod of the replica name and
// releases the Pod once it holds the attach lease. It does not wait for the restore.
func (c *Client) CreateRunscGoldenReplica(ctx context.Context, spec GoldenPoolSpec, name string) error {
	pod, pvc, err := c.runscReplica(spec, name)
	if err != nil {
		return err
	}
	return c.startRunscReplica(ctx, pod, pvc)
}

func ReplicaEnvSecretName(replica string) string { return replica + "-env" }

func (c *Client) PutReplicaEnvSecret(ctx context.Context, pool, replica string, env map[string]string) error {
	data := make(map[string][]byte, len(env))
	for k, v := range env {
		data[k] = []byte(v)
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: ReplicaEnvSecretName(replica), Namespace: c.namespace, Labels: map[string]string{c.labels.GoldenPoolLabelKey: pool}},
		Type:       corev1.SecretTypeOpaque,
		Data:       data,
	}
	secrets := c.kubeClient.CoreV1().Secrets(c.namespace)
	_, err := secrets.Create(ctx, secret, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		_, err = secrets.Update(ctx, secret, metav1.UpdateOptions{})
	}
	if err != nil {
		return fmt.Errorf("sandbox: write env secret of replica %q: %w", replica, redactedAPIError(err))
	}
	return nil
}

func (c *Client) ReplicaEnvSecrets(ctx context.Context, pool string) ([]string, error) {
	list, err := c.kubeClient.CoreV1().Secrets(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.GoldenPoolLabelKey + "=" + pool})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list env secrets of pool %q: %w", pool, redactedAPIError(err))
	}
	var replicas []string
	for _, s := range list.Items {
		if replica, ok := strings.CutSuffix(s.Name, "-env"); ok {
			replicas = append(replicas, replica)
		}
	}
	return replicas, nil
}

func (c *Client) DeleteReplicaEnvSecret(ctx context.Context, replica string) error {
	err := c.kubeClient.CoreV1().Secrets(c.namespace).Delete(ctx, ReplicaEnvSecretName(replica), metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("sandbox: delete env secret of replica %q: %w", replica, redactedAPIError(err))
	}
	return nil
}

// startRunscReplica takes a PVC of its name only while it is an unadopted
// replica PVC of the same pool, so a name that collides never mounts box data.
func (c *Client) startRunscReplica(ctx context.Context, pod *corev1.Pod, pvc *corev1.PersistentVolumeClaim) error {
	if pvc == nil {
		if _, err := c.kubeClient.CoreV1().Pods(c.namespace).Create(ctx, pod, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("sandbox: create replica pod %q: %w", pod.Name, err)
		}
		return nil
	}
	pvcs := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	_, err := pvcs.Create(ctx, pvc, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		cur, gerr := pvcs.Get(ctx, pvc.Name, metav1.GetOptions{})
		switch {
		case gerr != nil:
			err = gerr
		case cur.DeletionTimestamp != nil || !c.labels.unadoptedReplica(cur.Labels, pvc.Labels[c.labels.GoldenPoolLabelKey]):
			err = fmt.Errorf("%w: pvc %q is not an unadopted replica of pool %q", ErrExistingMismatch, pvc.Name, pvc.Labels[c.labels.GoldenPoolLabelKey])
		default:
			err = nil
		}
	}
	if err != nil {
		return fmt.Errorf("sandbox: create replica pvc %q: %w", pvc.Name, err)
	}
	pod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: c.labels.AttachLeaseAnnotation}}
	pods := c.kubeClient.CoreV1().Pods(c.namespace)
	created, err := pods.Create(ctx, pod, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		created, err = pods.Get(ctx, pod.Name, metav1.GetOptions{})
		if err == nil && (created.Labels[c.labels.GoldenPoolLabelKey] == "" || len(created.Spec.SchedulingGates) == 0) {
			return nil
		}
	}
	if err != nil {
		return fmt.Errorf("sandbox: create replica pod %q: %w", pod.Name, err)
	}
	return c.startPlainPod(ctx, created, pvc.Name)
}

// RunscReplica is a replica of the runsc profile with the pool agent Secret that
// its Pod mounts, which names the revision of the replica.
type RunscReplica struct {
	GoldenPoolReplica
	AgentSecret string
	// Terminating marks a replica whose delete has not finished, as on a lost node.
	Terminating bool
	ShapeDrift  bool
	// Crashed marks a jj replica whose boot exited non-zero.
	Crashed bool
}

// RunscGoldenReplicas lists the unadopted replicas of pool, terminating ones too.
func (c *Client) RunscGoldenReplicas(ctx context.Context, pool string) ([]RunscReplica, error) {
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.GoldenPoolLabelKey + "=" + pool + ",!" + c.labels.BoxIDLabel})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list replicas of %q: %w", pool, err)
	}
	var out []RunscReplica
	for i := range pods.Items {
		r, err := c.runscReplicaOf(ctx, &pods.Items[i])
		if err != nil {
			return nil, err
		}
		out = append(out, RunscReplica{GoldenPoolReplica: r, AgentSecret: poolAgentSecretOf(&pods.Items[i]), Terminating: pods.Items[i].DeletionTimestamp != nil, ShapeDrift: !c.replicaMeetsShape(pool, &pods.Items[i]), Crashed: jjReplica(&pods.Items[i]) && bootExitedNonZero(&pods.Items[i])})
	}
	return out, nil
}

func (c *Client) runscReplicaOf(ctx context.Context, pod *corev1.Pod) (GoldenPoolReplica, error) {
	r := GoldenPoolReplica{SandboxName: pod.Name, PVCName: pod.Name, EgressClient: pod.Labels[c.labels.EgressClientLabel], Ready: pod.Status.Phase == corev1.PodRunning, Unschedulable: pendingForCapacity(pod), Created: pod.CreationTimestamp.Time}
	if container := boxContainer(&pod.Spec); container != nil {
		r.Image = container.Image
	}
	if jjReplica(pod) {
		r.PVCName, r.Bound, r.Ready, r.Workspace = "", true, podReady(pod), podWorkspace(pod.Spec)
		r.RestoredSnapshot = podWorkspaceCommit(pod.Spec)
		return r, nil
	}
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return r, nil
	}
	if err != nil {
		return r, fmt.Errorf("sandbox: get replica pvc %q: %w", pod.Name, err)
	}
	r.PVCUID, r.Bound = pvc.UID, pvc.Status.Phase == corev1.ClaimBound && pvc.DeletionTimestamp == nil && (pod.Labels[c.labels.BoxIDLabel] != "" || pvc.Labels[c.labels.BoxIDLabel] == "")
	r.RestoredSnapshot, _ = goldenDataSourceSnapshotName(pvc)
	return r, nil
}

// RetireRunscGoldenReplica deletes the replica name of pool and its PVC, each on
// the UID and resourceVersion of the object that it read, while that object still
// carries the pool label and no box label. It reports false when a box adopted the
// replica or it is gone.
func (c *Client) RetireRunscGoldenReplica(ctx context.Context, pool, name string) (bool, error) {
	pods := c.kubeClient.CoreV1().Pods(c.namespace)
	pod, err := pods.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("sandbox: get replica %q: %w", name, err)
	}
	if !c.labels.unadoptedReplica(pod.Labels, pool) {
		return false, nil
	}
	err = pods.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion}})
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("sandbox: retire replica %q: %w", name, err)
	}
	return true, c.deleteUnadoptedReplicaPVC(ctx, pool, name)
}

func (k LabelKeys) unadoptedReplica(labels map[string]string, pool string) bool {
	_, boxed := labels[k.BoxIDLabel]
	return labels[k.GoldenPoolLabelKey] == pool && !boxed
}

func (c *Client) deleteUnadoptedReplicaPVC(ctx context.Context, pool, name string) error {
	pvcs := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	pvc, err := pvcs.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("sandbox: get replica pvc %q: %w", name, err)
	}
	if !c.labels.unadoptedReplica(pvc.Labels, pool) {
		return nil
	}
	err = deleteDiskFencedBy(ctx, pvcs, name, pvc.UID, pvc.ResourceVersion)
	if errors.Is(err, sandbox.ErrFenced) {
		return nil
	}
	return err
}

// SweepRunscGoldenPVCs deletes each unadopted PVC of pool that no Pod mounts and
// that is older than an hour, or of any age once the pool is drained. It reports
// how many such PVCs remain.
func (c *Client) SweepRunscGoldenPVCs(ctx context.Context, pool string, drained bool) (int, error) {
	pvcs, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.GoldenPoolLabelKey + "=" + pool + ",!" + c.labels.BoxIDLabel})
	if err != nil {
		return 0, fmt.Errorf("sandbox: list replica pvcs of %q: %w", pool, err)
	}
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return 0, fmt.Errorf("sandbox: list pods: %w", err)
	}
	mounted := map[string]bool{}
	for i := range pods.Items {
		for _, v := range pods.Items[i].Spec.Volumes {
			if v.PersistentVolumeClaim != nil {
				mounted[v.PersistentVolumeClaim.ClaimName] = true
			}
		}
	}
	var errs error
	left := 0
	for _, p := range pvcs.Items {
		if mounted[p.Name] || !drained && c.now().Sub(p.CreationTimestamp.Time) < runscOrphanPVCAge {
			continue
		}
		left++
		errs = errors.Join(errs, c.deleteUnadoptedReplicaPVC(ctx, pool, p.Name))
	}
	return left, errs
}

// RunscGoldenPools names the golden pools whose NetworkPolicy exists.
func (c *Client) RunscGoldenPools(ctx context.Context) ([]string, error) {
	list, err := c.kubeClient.NetworkingV1().NetworkPolicies(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.GoldenPoolLabelKey})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list golden pool policies: %w", err)
	}
	var out []string
	for _, p := range list.Items {
		if p.Name == runscPoolPolicyName(p.Labels[c.labels.GoldenPoolLabelKey]) {
			out = append(out, p.Labels[c.labels.GoldenPoolLabelKey])
		}
	}
	slices.Sort(out)
	return out, nil
}

// DeleteRunscGoldenPool deletes the policy of a drained pool and the pool agent
// Secrets that no Pod mounts.
func (c *Client) DeleteRunscGoldenPool(ctx context.Context, pool string) error {
	err := c.kubeClient.NetworkingV1().NetworkPolicies(c.namespace).Delete(ctx, runscPoolPolicyName(pool), metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("sandbox: delete pool network policy of %q: %w", pool, err)
	}
	return c.CollectRunscPoolAgentSecrets(ctx, pool, "")
}

// CollectRunscPoolAgentSecrets deletes the pool agent Secrets of pool other than
// keep that no Pod mounts, on the UID and resourceVersion it listed.
func (c *Client) CollectRunscPoolAgentSecrets(ctx context.Context, pool, keep string) error {
	secrets := c.kubeClient.CoreV1().Secrets(c.namespace)
	list, err := secrets.List(ctx, metav1.ListOptions{LabelSelector: c.labels.PoolAgentLabel + "=" + pool})
	if err != nil {
		return fmt.Errorf("sandbox: list pool agent secrets of %q: %w", pool, redactedAPIError(err))
	}
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("sandbox: list pods: %w", err)
	}
	mounted := map[string]bool{}
	for i := range pods.Items {
		mounted[poolAgentSecretOf(&pods.Items[i])] = true
	}
	var errs error
	for _, s := range list.Items {
		if s.Name == keep || mounted[s.Name] {
			continue
		}
		err := secrets.Delete(ctx, s.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &s.UID, ResourceVersion: &s.ResourceVersion}})
		if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			errs = errors.Join(errs, fmt.Errorf("sandbox: delete pool agent secret %q: %w", s.Name, redactedAPIError(err)))
		}
	}
	return errs
}

// ClaimRunscGoldenReplica adopts a replica of pool for the box of spec: one
// patch of the replica Pod on the resourceVersion that it listed is the commit
// point. A box that already holds an adopted replica returns it with
// ErrGoldenPoolOwnReentry for its own token, else ErrGoldenPoolReentry. No
// candidate is a miss.
func (c *Client) ClaimRunscGoldenReplica(ctx context.Context, pool string, spec BoxSpec) (GoldenPoolReplica, bool, error) {
	boxID := spec.PodLabels[c.labels.BoxIDLabel]
	if r, held, err := c.runscReentry(ctx, pool, spec); held {
		return r, false, err
	}
	lock, err := c.lockRunscClaim(ctx, spec)
	if err != nil {
		return GoldenPoolReplica{}, false, err
	}
	defer c.unlockRunscClaim(ctx, lock)
	if r, held, err := c.runscReentry(ctx, pool, spec); held {
		return r, false, err
	}
	candidates, err := c.runscCandidates(ctx, pool)
	if err != nil {
		return GoldenPoolReplica{}, false, goldenInPool(pool, err)
	}
	if len(candidates) == 0 {
		return c.labels.goldenClaimMiss(ctx, spec.PodLabels, pool, goldenMissNoBoundReplica)
	}
	if err := c.ensurePlainPolicy(ctx, spec); err != nil {
		return GoldenPoolReplica{}, false, goldenInPool(pool, err)
	}
	labels := mergeStrings(spec.Labels, map[string]string{c.labels.BoxIDLabel: boxID, c.labels.AdoptedLabel: "true"})
	for _, cand := range candidates[:min(len(candidates), runscClaimCandidates)] {
		claimed, err := c.patchRunscReplica(ctx, &cand, labels)
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return GoldenPoolReplica{}, false, goldenInPool(pool, err)
		}
		if held, err := c.dedupeRunscClaim(ctx, spec, pool, claimed); err != nil {
			return held, false, goldenInPool(pool, err)
		}
		r, err := c.finishRunscClaim(ctx, spec, claimed)
		if err != nil {
			held := GoldenPoolReplica{SandboxName: claimed.Name, PVCName: podDisk(claimed.Spec), PoolName: pool}
			return held, false, goldenInPool(pool, fmt.Errorf("sandbox: finish claim of %q: %w: %w", claimed.Name, ErrGoldenPoolOwnReentry, err))
		}
		r.PoolName = pool
		c.refillRunscReplica(ctx, pool, &cand)
		return r, true, nil
	}
	return c.labels.goldenClaimMiss(ctx, spec.PodLabels, pool, goldenMissClaimConflict)
}

// lockRunscClaim serializes the claims of one box: the claim Lease of the box is created, or taken over
// when the same token holds it (a retry after a crash) or once it is older than
// runscClaimTTL. A live Lease of another token fails ErrGoldenPoolReentry. It
// carries the replace-mark label so that Repair deletes a Lease a crash left.
func (c *Client) lockRunscClaim(ctx context.Context, spec BoxSpec) (*coordinationv1.Lease, error) {
	leases := c.kubeClient.CoordinationV1().Leases(c.namespace)
	token, now := spec.Labels[c.labels.SpawnTokenLabel], metav1.NewMicroTime(c.now())
	want := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: spec.Name + "-adopt", Namespace: c.namespace, Labels: map[string]string{c.labels.ReplaceMarkerLabel: "true", c.labels.BoxIDLabel: spec.PodLabels[c.labels.BoxIDLabel]}, Annotations: map[string]string{c.labels.ReplaceSinceAnnotation: now.UTC().Format(time.RFC3339Nano)}},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: &token, AcquireTime: &now},
	}
	held, err := leases.Create(ctx, want, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		held, err = leases.Get(ctx, want.Name, metav1.GetOptions{})
		if err == nil && (held.Spec.HolderIdentity != nil && *held.Spec.HolderIdentity == token || held.Spec.AcquireTime == nil || c.now().Sub(held.Spec.AcquireTime.Time) > runscClaimTTL) {
			want.ResourceVersion = held.ResourceVersion
			held, err = leases.Update(ctx, want, metav1.UpdateOptions{})
		} else if err == nil {
			return nil, fmt.Errorf("sandbox: claim %q is in flight: %w", want.Name, ErrGoldenPoolReentry)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("sandbox: lock claim %q: %w: %w", want.Name, ErrGoldenPoolReentry, err)
	}
	return held, nil
}

// dedupeRunscClaim lets at most one claim of a box stay adopted: when the box
// holds another adopted replica after this commit, this claim reverts its own
// patch, or deletes its Pod when the revert fails, since no box data is on it
// yet. It then names the other replica once that one won (its PVC carries the
// box label), as ErrGoldenPoolOwnReentry for the same token and
// ErrGoldenPoolReentry for another; otherwise it is a plain error, so the spawn
// takes the cold path. A Pod that it can neither revert nor delete stays its own.
func (c *Client) dedupeRunscClaim(ctx context.Context, spec BoxSpec, pool string, claimed *corev1.Pod) (GoldenPoolReplica, error) {
	mine := GoldenPoolReplica{SandboxName: claimed.Name, PVCName: podDisk(claimed.Spec), PoolName: pool}
	other, err := c.otherAdoptedPod(ctx, spec, claimed.Name)
	switch {
	case err != nil:
		return mine, fmt.Errorf("%w: %w", ErrGoldenPoolOwnReentry, err)
	case other == nil:
		return mine, nil
	}
	if err := c.revertRunscClaim(ctx, pool, claimed); err != nil {
		if derr := c.deleteClaimedPod(ctx, claimed); derr != nil {
			return mine, fmt.Errorf("sandbox: revert the claim of %q: %w: %w", claimed.Name, ErrGoldenPoolOwnReentry, errors.Join(err, derr))
		}
	}
	if other, err = c.otherAdoptedPod(ctx, spec, claimed.Name); err != nil || other == nil || !c.pvcHeldBy(ctx, podDisk(other.Spec), spec.PodLabels[c.labels.BoxIDLabel]) {
		return GoldenPoolReplica{}, fmt.Errorf("sandbox: two claims of box %q raced and both stood down: %v", spec.PodLabels[c.labels.BoxIDLabel], err)
	}
	held, sentinel := GoldenPoolReplica{SandboxName: other.Name, PVCName: podDisk(other.Spec), PoolName: pool}, ErrGoldenPoolReentry
	if c.labels.podIdentity(other) == c.labels.podIdentity(claimed) {
		sentinel = ErrGoldenPoolOwnReentry
	}
	return held, fmt.Errorf("sandbox: box already holds replica %q: %w", other.Name, sentinel)
}

// pvcHeldBy reports whether the PVC of name carries the box label of box; a
// claim writes it only after its own check passed, so it marks the claim that won.
func (c *Client) pvcHeldBy(ctx context.Context, name, box string) bool {
	if name == "" {
		return true
	}
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, name, metav1.GetOptions{})
	return err == nil && pvc.Labels[c.labels.BoxIDLabel] == box
}

func (c *Client) otherAdoptedPod(ctx context.Context, spec BoxSpec, mine string) (*corev1.Pod, error) {
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.BoxIDLabel + "=" + spec.PodLabels[c.labels.BoxIDLabel] + "," + c.labels.AdoptedLabel + "=true"})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list adopted pods: %w", err)
	}
	for i := range pods.Items {
		if p := &pods.Items[i]; p.Name != mine && p.DeletionTimestamp == nil {
			return p, nil
		}
	}
	return nil, nil
}

// deleteClaimedPod deletes the claimed Pod while it still carries the fence of
// this claim, on the UID and version that it reads.
func (c *Client) deleteClaimedPod(ctx context.Context, claimed *corev1.Pod) error {
	pods := c.kubeClient.CoreV1().Pods(c.namespace)
	pod, err := pods.Get(ctx, claimed.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if pod.UID != claimed.UID || c.labels.podIdentity(pod) != c.labels.podIdentity(claimed) || pod.Labels[c.labels.BoxIDLabel] != claimed.Labels[c.labels.BoxIDLabel] {
		return fmt.Errorf("sandbox: pod %q changed hands", claimed.Name)
	}
	return pods.Delete(ctx, claimed.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion}})
}

// revertRunscClaim returns the replica to its pool while it still carries the
// fence of this claim; a version that a status write moved is read again.
func (c *Client) revertRunscClaim(ctx context.Context, pool string, claimed *corev1.Pod) error {
	set := map[string]any{c.labels.GoldenPoolLabelKey: pool}
	for _, k := range []string{c.labels.BoxIDLabel, c.labels.AdoptedLabel, c.labels.SpawnTokenLabel, c.labels.ClaimEpochLabel} {
		set[k] = nil
	}
	pods := c.kubeClient.CoreV1().Pods(c.namespace)
	pod := claimed
	for attempt := 0; ; attempt++ {
		patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"resourceVersion": pod.ResourceVersion, "labels": set}})
		if err != nil {
			return err
		}
		if _, err = pods.Patch(ctx, pod.Name, types.MergePatchType, patch, metav1.PatchOptions{}); !apierrors.IsConflict(err) || attempt == 2 {
			return err
		}
		if pod, err = pods.Get(ctx, claimed.Name, metav1.GetOptions{}); err != nil {
			return err
		}
		if c.labels.podIdentity(pod) != c.labels.podIdentity(claimed) || pod.Labels[c.labels.BoxIDLabel] != claimed.Labels[c.labels.BoxIDLabel] {
			return fmt.Errorf("sandbox: pod %q changed hands during the revert", claimed.Name)
		}
	}
}

func (c *Client) unlockRunscClaim(ctx context.Context, lock *coordinationv1.Lease) {
	rv := lock.ResourceVersion
	_ = c.kubeClient.CoordinationV1().Leases(c.namespace).Delete(context.WithoutCancel(ctx), lock.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{ResourceVersion: &rv}})
}

func (c *Client) runscReentry(ctx context.Context, pool string, spec BoxSpec) (GoldenPoolReplica, bool, error) {
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.BoxIDLabel + "=" + spec.PodLabels[c.labels.BoxIDLabel] + "," + c.labels.AdoptedLabel + "=true"})
	if err != nil {
		return GoldenPoolReplica{}, true, fmt.Errorf("sandbox: list adopted pods: %w: %w", ErrGoldenPoolReentry, err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp != nil {
			continue
		}
		if classifyOwner(c.labels.podIdentity(pod), c.labels.specIdentity(spec), sandbox.ForCreate) != sandbox.OwnedSelf {
			return GoldenPoolReplica{SandboxName: pod.Name, PVCName: podDisk(pod.Spec)}, true, fmt.Errorf("sandbox: pod %q: %w", pod.Name, ErrGoldenPoolReentry)
		}
		r, err := c.finishRunscClaim(ctx, spec, pod)
		if err != nil {
			return GoldenPoolReplica{}, true, fmt.Errorf("%w: %w", ErrGoldenPoolReentry, err)
		}
		r.PoolName = pool
		return r, true, fmt.Errorf("sandbox: pod %q: %w", pod.Name, ErrGoldenPoolOwnReentry)
	}
	return GoldenPoolReplica{}, false, nil
}

// runscCandidates lists the Running unadopted replicas of pool with a Bound PVC,
// oldest first, so a replica whose disk blocks are still cold is the last choice.
func (c *Client) runscCandidates(ctx context.Context, pool string) ([]corev1.Pod, error) {
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.GoldenPoolLabelKey + "=" + pool + ",!" + c.labels.BoxIDLabel})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list replicas of %q: %w", pool, err)
	}
	var out []corev1.Pod
	for _, pod := range pods.Items {
		if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning || !c.replicaMeetsShape(pool, &pod) {
			continue
		}
		if jjReplica(&pod) {
			if !podReady(&pod) || time.Since(pod.CreationTimestamp.Time) > JJReplicaClaimMaxAge {
				continue
			}
			_, serr := c.kubeClient.CoreV1().Secrets(c.namespace).Get(ctx, ReplicaEnvSecretName(pod.Name), metav1.GetOptions{})
			switch {
			case serr == nil:
			case apierrors.IsNotFound(serr):
				out = append(out, pod)
			default:
				return nil, fmt.Errorf("sandbox: read env secret of replica %q: %w", pod.Name, redactedAPIError(serr))
			}
			continue
		}
		pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		if err == nil && pvc.Status.Phase == corev1.ClaimBound && pvc.DeletionTimestamp == nil && pvc.Labels[c.labels.BoxIDLabel] == "" {
			out = append(out, pod)
		}
	}
	slices.SortFunc(out, func(a, b corev1.Pod) int {
		if c := a.CreationTimestamp.Compare(b.CreationTimestamp.Time); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out, nil
}

func (c *Client) patchRunscReplica(ctx context.Context, cand *corev1.Pod, labels map[string]string) (*corev1.Pod, error) {
	set := map[string]any{c.labels.GoldenPoolLabelKey: nil}
	for k, v := range labels {
		set[k] = v
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"resourceVersion": cand.ResourceVersion, "labels": set}})
	if err != nil {
		return nil, err
	}
	return c.kubeClient.CoreV1().Pods(c.namespace).Patch(ctx, cand.Name, types.MergePatchType, patch, metav1.PatchOptions{})
}

// finishRunscClaim labels the PVC of the adopted pod, owns the box policy and
// reads the pool access. A retry of the same token runs it again.
func (c *Client) finishRunscClaim(ctx context.Context, spec BoxSpec, pod *corev1.Pod) (GoldenPoolReplica, error) {
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"labels": map[string]string{c.labels.BoxIDLabel: spec.PodLabels[c.labels.BoxIDLabel], c.labels.AdoptedLabel: "true"}}})
	if err != nil {
		return GoldenPoolReplica{}, err
	}
	if pvcName := podDisk(pod.Spec); pvcName != "" {
		if _, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Patch(ctx, pvcName, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
			return GoldenPoolReplica{}, fmt.Errorf("sandbox: label adopted pvc %q: %w", pvcName, err)
		}
	}
	if err := c.ensurePlainPolicy(ctx, spec); err != nil {
		return GoldenPoolReplica{}, err
	}
	if err := c.ownPlainPolicy(ctx, spec.Name, pod); err != nil {
		return GoldenPoolReplica{}, err
	}
	r, err := c.runscReplicaOf(ctx, pod)
	if err != nil {
		return r, err
	}
	r.Bound = true
	r.Agent, err = c.poolAgentAccess(ctx, pod)
	return r, err
}

// replicaMeetsShape reports whether the ephemeral limit of the replica Pod reaches
// the shape of the pool class.
func (c *Client) replicaMeetsShape(pool string, pod *corev1.Pod) bool {
	class, ok := goldenPoolClass(pool)
	container := boxContainer(&pod.Spec)
	if !ok || container == nil {
		return true
	}
	return container.Resources.Limits.StorageEphemeral().Value() >= int64(c.ClassShape(class).EphemeralStorageMiB)*1024*1024
}

// refillRunscReplica creates, once and without waiting, the replacement of the
// claimed replica from its listed Pod and PVC. A failure is logged; the next
// reconcile converges.
func (c *Client) refillRunscReplica(ctx context.Context, pool string, claimed *corev1.Pod) {
	if jjReplica(claimed) {
		return
	}
	sum := sha256.Sum256([]byte(claimed.Name))
	name := runscReplicaPrefix + pool + "-" + hex.EncodeToString(sum[:])[:5]
	err := func() error {
		old, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, claimed.Name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.namespace, Labels: map[string]string{c.labels.GoldenPoolLabelKey: pool}}, Spec: *old.Spec.DeepCopy()}
		pvc.Spec.VolumeName = ""
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.namespace, Labels: mergeStrings(claimed.Labels, map[string]string{c.labels.EgressClientLabel: NewEgressClient()})}, Spec: *claimed.Spec.DeepCopy()}
		pod.Spec.NodeName, pod.Spec.Priority, pod.Spec.PreemptionPolicy, pod.Spec.Overhead = "", nil, nil, nil
		if class, ok := goldenPoolClass(pool); ok {
			// The claimed Pod can predate a change of the configured pool of its class.
			pod.Spec.NodeSelector = mergeStrings(c.runscNodeLabelsOf(class), map[string]string{archNodeSelectorKey: claimed.Spec.NodeSelector[archNodeSelectorKey]})
			pod.Spec.Tolerations = replaceComputeClassTolerations(pod.Spec.Tolerations, computeClassTolerations(c.runscNodeLabelsOf(class)))
		}
		for i := range pod.Spec.Volumes {
			if v := pod.Spec.Volumes[i].PersistentVolumeClaim; v != nil && v.ClaimName == claimed.Name {
				v.ClaimName = name
			}
		}
		return c.startRunscReplica(ctx, pod, pvc)
	}()
	if err != nil {
		slog.Default().Warn("sandbox: golden pool refill after a claim failed; the next reconcile creates the replica", "pool", pool, "replica", name, "error", err)
	}
}

// adoptedPod returns the adopted replica that carries the box label of the
// sandbox name, preferring the one that is not terminating, since a claim that
// stood down may leave a Pod whose delete has not finished; ErrNotFound when none does.
func (c *Client) adoptedPod(ctx context.Context, name string) (*corev1.Pod, error) {
	id, err := c.boxIDFromSandboxName(name)
	if err != nil {
		return nil, notFoundError(name)
	}
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.BoxIDLabel + "=" + id + "," + c.labels.AdoptedLabel + "=true"})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list adopted pods of %q: %w", name, err)
	}
	live := slices.DeleteFunc(slices.Clone(pods.Items), func(p corev1.Pod) bool { return p.DeletionTimestamp != nil })
	switch {
	case len(live) == 1:
		return &live[0], nil
	case len(pods.Items) == 0:
		return nil, notFoundError(name)
	case len(live) == 0 && len(pods.Items) == 1:
		return &pods.Items[0], nil
	}
	return nil, fmt.Errorf("sandbox: %d adopted pods carry the box of %q", len(pods.Items), name)
}

func bootExitedNonZero(pod *corev1.Pod) bool {
	if pod.Status.Phase == corev1.PodFailed {
		return true
	}
	for _, cs := range pod.Status.ContainerStatuses {
		for _, state := range []*corev1.ContainerStateTerminated{cs.State.Terminated, cs.LastTerminationState.Terminated} {
			if state != nil && state.ExitCode != 0 {
				return true
			}
		}
	}
	return false
}

func jjReplica(pod *corev1.Pod) bool { return podDisk(pod.Spec) == "" && podWorkspace(pod.Spec) != "" }

func podWorkspaceCommit(spec corev1.PodSpec) string {
	for _, v := range spec.Volumes {
		if v.CSI != nil && v.CSI.VolumeAttributes["epoch"] != "" {
			return v.CSI.VolumeAttributes["commit"]
		}
	}
	return ""
}

func podWorkspace(spec corev1.PodSpec) string {
	for _, v := range spec.Volumes {
		if v.CSI != nil && v.CSI.VolumeAttributes["epoch"] != "" {
			return v.CSI.VolumeAttributes["workspace"]
		}
	}
	return ""
}
