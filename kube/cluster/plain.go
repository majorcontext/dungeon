package cluster

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/majorcontext/dungeon/sandbox"
)

// ErrPolicyNotEnforced means the plain profile was asked to run a box in a
// cluster that is not declared to enforce NetworkPolicy.
var ErrPolicyNotEnforced = errors.New("sandbox: the plain profile requires NetworkPolicy enforcement")

// ErrCompanionOnlyUnenforced means a companion-only box was asked for where its
// one egress rule is not the only path out: the dataplane does not apply egress
// policy to the node, or another policy also allows egress from the pod.
var ErrCompanionOnlyUnenforced = errors.New("sandbox: a companion-only box cannot be held to its companion here")

func (k LabelKeys) podIdentity(p *corev1.Pod) claimIdentity { return k.labelIdentity(p.Labels) }

func (k LabelKeys) labelIdentity(labels map[string]string) claimIdentity {
	return claimIdentity{token: labels[k.SpawnTokenLabel], epoch: parseClaimEpoch(labels[k.ClaimEpochLabel])}
}

// getPlainPod reads the Pod named for the box, then the adopted replica that
// carries the box label under its pool name.
func (c *Client) getPlainPod(ctx context.Context, name string) (*corev1.Pod, error) {
	pod, err := c.kubeClient.CoreV1().Pods(c.namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) && c.RunscProfile() {
		return c.adoptedPod(ctx, name)
	}
	if apierrors.IsNotFound(err) {
		return nil, notFoundError(name)
	}
	if err != nil {
		return nil, fmt.Errorf("sandbox: get pod %q: %w", name, err)
	}
	return pod, nil
}

// ensureBootSecret writes the boot Secret of spec, if it needs one, after the preflight refusal checks of createPlain.
func (c *Client) ensureBootSecret(ctx context.Context, spec BoxSpec) error {
	if !needsBootSecret(spec) {
		return nil
	}
	return c.createBootSecret(ctx, spec)
}

// createPlain follows CreateSandbox for a bare Pod: the same-attempt Pod is
// adopted, an earlier attempt's is deleted and awaited, a later or unprovable
// one is ErrNameTaken. The NetworkPolicy exists before the Pod does.
func (c *Client) createPlain(ctx context.Context, spec BoxSpec) (SandboxRef, error) {
	if !c.NetworkPolicyEnforced {
		return SandboxRef{}, ErrPolicyNotEnforced
	}
	if spec.CompanionOnly != "" {
		if err := c.restrictedRegistered(spec.CompanionOnly); err != nil {
			return SandboxRef{}, err
		}
	}
	spec.runtime, spec.Readiness = c.plainRuntimeOf(spec.Class), c.readiness
	podSpec, err := c.podShape().buildPodSpec(spec)
	if err != nil {
		return SandboxRef{}, err
	}
	if spec.CompanionOnly != "" {
		if err := c.onlyCompanionEgress(ctx, spec.Name, c.plainPodLabels(spec)); err != nil {
			return SandboxRef{}, err
		}
	}
	mine := c.labels.specIdentity(spec)
	ref := SandboxRef{Name: spec.Name, Namespace: c.namespace}
	pods := c.kubeClient.CoreV1().Pods(c.namespace)
	existing, err := c.getPlainPod(ctx, spec.Name)
	switch {
	case errors.Is(err, ErrNotFound):
	case err != nil:
		return SandboxRef{}, err
	case existing.DeletionTimestamp != nil, existing.Labels[c.labels.AdoptedLabel] == "true" && podDisk(existing.Spec) != spec.DiskRef:
		return SandboxRef{}, nameTakenError(spec.Name)
	default:
		switch classifyOwner(c.labels.podIdentity(existing), mine, sandbox.ForCreate) {
		case sandbox.OwnedSelf:
			if spec.CompanionOnly != "" {
				if err := c.onlyCompanionEgress(ctx, spec.Name, existing.Labels); err != nil {
					return SandboxRef{}, err
				}
			}
			if err := c.ensurePlainPolicy(ctx, spec); err != nil {
				return SandboxRef{}, err
			}
			if err := c.ownPlainPolicy(ctx, spec.Name, existing); err != nil {
				return SandboxRef{}, err
			}
			if err := c.ensureBootSecret(ctx, spec); err != nil {
				return SandboxRef{}, err
			}
			return ref, c.startPlainPod(ctx, existing, podDisk(existing.Spec))
		case sandbox.OwnedEarlier:
			if err := c.ensurePlainPolicy(ctx, spec); err != nil {
				return SandboxRef{}, err
			}
			if err := c.deletePlainPod(ctx, existing); err != nil {
				if apierrors.IsConflict(err) {
					return SandboxRef{}, nameTakenError(spec.Name)
				}
				return SandboxRef{}, fmt.Errorf("%w: the earlier pod is not proven gone: %w", sandbox.ErrInUse, err)
			}
		default:
			return SandboxRef{}, nameTakenError(spec.Name)
		}
	}
	if err := c.ensurePlainPolicy(ctx, spec); err != nil {
		return SandboxRef{}, err
	}
	if err := c.ensureBootSecret(ctx, spec); err != nil {
		return SandboxRef{}, err
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: spec.Name, Namespace: c.namespace, Labels: c.plainPodLabels(spec), Annotations: spec.Annotations},
		Spec:       podSpec,
	}
	pod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: c.labels.AttachLeaseAnnotation}}
	created, err := pods.Create(ctx, pod, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return SandboxRef{}, nameTakenError(spec.Name)
	}
	if err != nil {
		return SandboxRef{}, fmt.Errorf("sandbox: create pod %q: %w", spec.Name, err)
	}
	if err := c.ownPlainPolicy(ctx, spec.Name, created); err != nil {
		return SandboxRef{}, err
	}
	return ref, c.startPlainPod(ctx, created, spec.DiskRef)
}

func (c *Client) plainPodLabels(spec BoxSpec) map[string]string {
	return mergeStrings(mergeStrings(spec.Labels, spec.PodLabels), map[string]string{c.labels.PlainSandboxLabel: "true"})
}

// onlyCompanionEgress fails closed unless the box's own policy, name, is the
// only one that allows egress from a pod with podLabels. Policies add up, so
// any other policy that selects the pod and allows egress widens it.
func (c *Client) onlyCompanionEgress(ctx context.Context, name string, podLabels labels.Set) error {
	if !c.NodeEgressPolicyEnforced {
		return fmt.Errorf("%w: the site has not verified that egress policy covers the node", ErrCompanionOnlyUnenforced)
	}
	list, err := c.kubeClient.NetworkingV1().NetworkPolicies(c.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("sandbox: list network policies: %w", err)
	}
	for _, p := range list.Items {
		if p.Name == name || !allowsEgress(p.Spec) {
			continue
		}
		sel, err := metav1.LabelSelectorAsSelector(&p.Spec.PodSelector)
		if err != nil {
			return fmt.Errorf("%w: network policy %q has a selector that cannot be read: %w", ErrCompanionOnlyUnenforced, p.Name, err)
		}
		if sel.Matches(podLabels) {
			return fmt.Errorf("%w: network policy %q also allows egress from the pod", ErrCompanionOnlyUnenforced, p.Name)
		}
	}
	return nil
}

func allowsEgress(s networkingv1.NetworkPolicySpec) bool {
	return len(s.Egress) > 0 && (len(s.PolicyTypes) == 0 || slices.Contains(s.PolicyTypes, networkingv1.PolicyTypeEgress))
}

func mergeStrings(a, b map[string]string) map[string]string {
	out := make(map[string]string, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

// deletePlainPod deletes exactly the pod version it read and waits until it is
// gone. A pod on a lost node never goes, so the wait ends in an error.
func (c *Client) deletePlainPod(ctx context.Context, pod *corev1.Pod) error {
	ctx, cancel := context.WithTimeout(ctx, defaultDeleteTimeout)
	defer cancel()
	err := c.kubeClient.CoreV1().Pods(c.namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion}})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("sandbox: delete pod %q: %w", pod.Name, err)
	}
	uid := pod.UID
	err = c.waitPodsGoneBySelector(ctx, pod.Name, c.labels.BoxIDLabel+"="+pod.Labels[c.labels.BoxIDLabel], func(p *corev1.Pod) bool { return p.UID == uid })
	if errors.Is(err, context.DeadlineExceeded) {
		c.logPodStuckDeleting(pod, err)
	}
	return err
}

// deletePlain follows DeleteSandbox: the fence decides, the pod is deleted by
// UID and version, and the NetworkPolicy goes once the pod cannot run.
func (c *Client) deletePlain(ctx context.Context, name string, fence sandbox.Fence) error {
	if fence.Token == "" {
		return fmt.Errorf("%w: delete %q: fence has no token", sandbox.ErrFenced, name)
	}
	pod, err := c.getPlainPod(ctx, name)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			if perr := c.deletePlainPolicy(ctx, name, fence); perr != nil {
				return perr
			}
		}
		return err
	}
	held := c.labels.podIdentity(pod).fence()
	held.Gen = c.labels.podGen(pod)
	if !sandbox.Acts(held, fence, sandbox.ForDelete) {
		return fmt.Errorf("%w: pod %q belongs to a later or unprovable holder", sandbox.ErrFenced, name)
	}
	if err := c.deletePlainPod(ctx, pod); err != nil {
		if apierrors.IsConflict(err) {
			return fmt.Errorf("%w: pod %q was replaced during the delete", sandbox.ErrFenced, name)
		}
		return err
	}
	return c.deletePlainPolicy(ctx, name, fence)
}

func (c *Client) listPlain(ctx context.Context) ([]ClaimInfo, error) {
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.BoxIDLabel})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list pods: %w", err)
	}
	out := make([]ClaimInfo, 0, len(pods.Items))
	for _, p := range pods.Items {
		name := p.Name
		if n, err := c.sandboxName(p.Labels[c.labels.BoxIDLabel]); err == nil {
			name = n
		}
		out = append(out, ClaimInfo{Name: name, Labels: p.Labels})
	}
	return out, nil
}

func (c *Client) plainPolicy(spec BoxSpec) (*networkingv1.NetworkPolicy, error) {
	var ps networkingv1.NetworkPolicySpec
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(buildBoxNetworkPolicySpec(c.Deployment, spec.GatekeeperEgressPort, spec.ControlPlanePodCIDRs), &ps); err != nil {
		return nil, fmt.Errorf("sandbox: build network policy of %q: %w", spec.Name, err)
	}
	ps.Egress = append(ps.Egress, c.plainEgress()...)
	if spec.CompanionOnly != "" {
		ps.Egress = c.companionEgress(spec)
	}
	ps.PodSelector = metav1.LabelSelector{MatchLabels: map[string]string{c.labels.BoxIDLabel: spec.PodLabels[c.labels.BoxIDLabel], c.labels.PlainSandboxLabel: "true"}}
	ps.PolicyTypes = []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress}
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: spec.Name, Namespace: c.namespace, Labels: mergeStrings(spec.Labels, map[string]string{c.labels.BoxIDLabel: spec.PodLabels[c.labels.BoxIDLabel]})},
		Spec:       ps,
	}, nil
}

// plainEgress opens the operator's PlainEgressCIDRs, which the box policy
// blocks as private addresses.
func (c *Client) plainEgress() []networkingv1.NetworkPolicyEgressRule {
	var rules []networkingv1.NetworkPolicyEgressRule
	for _, cidr := range c.PlainEgressCIDRs {
		rules = append(rules, networkingv1.NetworkPolicyEgressRule{To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: cidr}}}})
	}
	return rules
}

// companionEgress is the one egress rule of a CompanionOnly box: to the pods
// of its own companion that run the CompanionOnly mode, on the gatekeeper
// port, and none without that port.
func (c *Client) companionEgress(spec BoxSpec) []networkingv1.NetworkPolicyEgressRule {
	if spec.GatekeeperEgressPort == 0 {
		return nil
	}
	gk := c.Deployment.Gatekeeper
	tcp, port := corev1.ProtocolTCP, intstr.FromInt(spec.GatekeeperEgressPort)
	return []networkingv1.NetworkPolicyEgressRule{{
		To: []networkingv1.NetworkPolicyPeer{{
			NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": gk.Namespace}},
			PodSelector:       &metav1.LabelSelector{MatchLabels: c.restrictedSelector(spec.PodLabels[c.labels.BoxIDLabel], spec.CompanionOnly)},
		}},
		Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp, Port: &port}},
	}}
}

func (c *Client) restrictedSelector(boxID, mode string) map[string]string {
	sel := c.labels.gatekeeperSelector(c.Deployment.Gatekeeper.Labels, boxID)
	sel[c.labels.GatekeeperModeLabel] = mode
	return sel
}

func (c *Client) ensurePlainPolicy(ctx context.Context, spec BoxSpec) error {
	want, err := c.plainPolicy(spec)
	if err != nil {
		return err
	}
	policies := c.kubeClient.NetworkingV1().NetworkPolicies(c.namespace)
	for attempt := 0; ; attempt++ {
		_, err = policies.Create(ctx, want.DeepCopy(), metav1.CreateOptions{})
		if !apierrors.IsAlreadyExists(err) {
			break
		}
		cur, gerr := policies.Get(ctx, spec.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(gerr) && attempt < 3 {
			continue
		}
		if gerr != nil {
			return fmt.Errorf("sandbox: get network policy %q: %w", spec.Name, gerr)
		}
		if classifyOwner(c.labels.labelIdentity(cur.Labels), c.labels.specIdentity(spec), sandbox.ForCreate) == sandbox.OwnedLater {
			return nameTakenError(spec.Name)
		}
		next := want.DeepCopy()
		next.ResourceVersion = cur.ResourceVersion
		if _, err = policies.Update(ctx, next, metav1.UpdateOptions{}); apierrors.IsNotFound(err) && attempt < 3 {
			continue
		}
		break
	}
	if err != nil {
		return fmt.Errorf("sandbox: write network policy %q: %w", spec.Name, err)
	}
	return nil
}

// ownPlainPolicy makes the pod the owner of the policy of name, so the
// collector removes the policy with the pod when a delete never ran.
func (c *Client) ownPlainPolicy(ctx context.Context, name string, pod *corev1.Pod) error {
	policies := c.kubeClient.NetworkingV1().NetworkPolicies(c.namespace)
	cur, err := policies.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("sandbox: get network policy %q: %w", name, err)
	}
	if cur.Labels[c.labels.SpawnTokenLabel] != pod.Labels[c.labels.SpawnTokenLabel] || cur.Labels[c.labels.ClaimEpochLabel] != pod.Labels[c.labels.ClaimEpochLabel] {
		return nil
	}
	cur.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: pod.Name, UID: pod.UID}}
	if _, err := policies.Update(ctx, cur, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("sandbox: own network policy %q: %w", name, err)
	}
	return nil
}

// deletePlainPolicy deletes the policy of name when the fence may act on it, by
// the UID and version it read. A policy of a later attempt stays.
func (c *Client) deletePlainPolicy(ctx context.Context, name string, fence sandbox.Fence) error {
	policies := c.kubeClient.NetworkingV1().NetworkPolicies(c.namespace)
	cur, err := policies.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("sandbox: get network policy %q: %w", name, err)
	}
	if !sandbox.Acts(c.labels.labelIdentity(cur.Labels).fence(), fence, sandbox.ForDelete) {
		return nil
	}
	err = policies.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &cur.UID, ResourceVersion: &cur.ResourceVersion}})
	if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return fmt.Errorf("sandbox: delete network policy %q: %w", name, err)
	}
	return nil
}

func (c *Client) PlainProfile() bool { return c.Plain }

const deleteDiagTimeout = 10 * time.Second

// logPodStuckDeleting records why a pod outlived its delete wait. It reads
// state only: no env values, no secret data.
func (c *Client) logPodStuckDeleting(pod *corev1.Pod, waitErr error) {
	ctx, cancel := context.WithTimeout(context.Background(), deleteDiagTimeout)
	defer cancel()
	cur, err := c.kubeClient.CoreV1().Pods(c.namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil {
		slog.Default().Warn("sandbox: delete wait ended and the pod could not be read", "pod", pod.Name, "wait_error", waitErr.Error(), "error", err.Error())
		return
	}
	if cur.UID != pod.UID {
		return
	}
	attrs := []any{"pod", cur.Name, "region", c.Region, "wait_error", waitErr.Error(), "phase", string(cur.Status.Phase),
		"reason", cur.Status.Reason, "node", cur.Spec.NodeName, "finalizers", cur.Finalizers,
		"grace_period_seconds", cur.DeletionGracePeriodSeconds, "conditions", podConditionSummary(cur), "containers", containerStateSummary(cur)}
	if cur.DeletionTimestamp != nil {
		attrs = append(attrs, "deletion_timestamp", cur.DeletionTimestamp.Time, "terminating_for", time.Since(cur.DeletionTimestamp.Time).Round(time.Second).String())
	}
	if cur.Spec.NodeName != "" {
		node, err := c.kubeClient.CoreV1().Nodes().Get(ctx, cur.Spec.NodeName, metav1.GetOptions{})
		switch {
		case err != nil:
			attrs = append(attrs, "node_error", err.Error())
		default:
			attrs = append(attrs, "node_ready", nodeReady(node))
		}
	}
	slog.Default().Warn("sandbox: pod still present after the delete wait", attrs...)
}

func podConditionSummary(p *corev1.Pod) []string {
	out := make([]string, 0, len(p.Status.Conditions))
	for _, cond := range p.Status.Conditions {
		out = append(out, string(cond.Type)+"="+string(cond.Status)+":"+cond.Reason)
	}
	return out
}

func containerStateSummary(p *corev1.Pod) []string {
	var out []string
	for _, cs := range append(append([]corev1.ContainerStatus{}, p.Status.InitContainerStatuses...), p.Status.ContainerStatuses...) {
		switch {
		case cs.State.Terminated != nil:
			out = append(out, cs.Name+"=terminated:"+cs.State.Terminated.Reason)
		case cs.State.Waiting != nil:
			out = append(out, cs.Name+"=waiting:"+cs.State.Waiting.Reason)
		case cs.State.Running != nil:
			out = append(out, cs.Name+"=running")
		}
	}
	return out
}

func nodeReady(n *corev1.Node) string {
	for _, cond := range n.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			return string(cond.Status) + ":" + cond.Reason
		}
	}
	return "unknown"
}

func (k LabelKeys) podGen(p *corev1.Pod) uint64 {
	gen, err := strconv.ParseUint(p.Labels[k.FenceGenLabel], 10, 64)
	if err != nil {
		return 0
	}
	return gen
}

// Test labels, not resourceVersion: kubelet status writes change the version.
// The patch still invalidates an earlier delete's version precondition.
func (c *Client) RaiseSandboxFence(ctx context.Context, name string, fence sandbox.Fence) (gone bool, err error) {
	for attempt := 1; ; attempt++ {
		pod, err := c.getPlainPod(ctx, name)
		switch {
		case errors.Is(err, ErrNotFound):
			return true, nil
		case err != nil:
			return false, err
		case pod.DeletionTimestamp != nil:
			return true, nil
		case uint64(c.labels.podIdentity(pod).epoch) > fence.Epoch:
			return false, fmt.Errorf("%w: pod %q belongs to a later epoch", sandbox.ErrFenced, name)
		case c.labels.podGen(pod) >= fence.Gen:
			return false, nil
		}
		data, err := labelsPatch(pod, map[string]string{c.labels.FenceGenLabel: strconv.FormatUint(fence.Gen, 10)})
		if err != nil {
			return false, fmt.Errorf("sandbox: encode pod %q fence: %w", name, err)
		}
		patched, err := c.kubeClient.CoreV1().Pods(c.namespace).Patch(ctx, pod.Name, types.JSONPatchType, data, metav1.PatchOptions{})
		switch {
		case apierrors.IsNotFound(err):
			return true, nil
		case err == nil:
			return patched.DeletionTimestamp != nil, nil
		case attempt == raiseDiskAttempts:
			return false, fmt.Errorf("sandbox: raise pod %q fence: %w", name, err)
		}
	}
}
