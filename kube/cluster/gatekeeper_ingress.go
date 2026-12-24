package cluster

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"go.majorcontext.com/dungeon/sandbox"
)

var ErrNoGatekeeper = errors.New("sandbox: the box has no gatekeeper companion")

// NewEgressClient returns a random EgressClientLabel value for one replica Pod.
func NewEgressClient() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func egressClientRuleName(companion string) string { return companion + "-client" }

func (c *Client) companionIngress(name, boxID string, dep *appsv1.Deployment, from map[string]string) *networkingv1.NetworkPolicy {
	var ports []networkingv1.NetworkPolicyPort
	for _, p := range gatekeeperServicePorts(dep.Spec.Template.Spec.Containers) {
		port := intstr.FromInt32(p.Port)
		np := networkingv1.NetworkPolicyPort{Port: &port}
		if p.Protocol != "" {
			np.Protocol = &p.Protocol
		}
		ports = append(ports, np)
	}
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       dep.Namespace,
			Labels:          map[string]string{c.labels.BoxIDLabel: boxID},
			OwnerReferences: []metav1.OwnerReference{gatekeeperOwnerReference(dep)},
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: *dep.Spec.Selector.DeepCopy(),
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": c.namespace}},
					PodSelector:       &metav1.LabelSelector{MatchLabels: from},
				}},
				Ports: ports,
			}},
		},
	}
}

func (c *Client) ensureGatekeeperIngress(ctx context.Context, name, boxID string, dep *appsv1.Deployment) (bool, error) {
	policies := c.kubeClient.NetworkingV1().NetworkPolicies(dep.Namespace)
	want := c.companionIngress(name, boxID, dep, map[string]string{c.labels.BoxIDLabel: boxID})
	owner := gatekeeperOwnerReference(dep)
	return ensureOwned("networkpolicy", name, owner,
		func() error {
			_, err := policies.Create(ctx, want, metav1.CreateOptions{})
			return err
		},
		func() (metav1.Object, error) { return policies.Get(ctx, name, metav1.GetOptions{}) },
		func(rv string, _ bool) error {
			_, err := policies.Patch(ctx, name, types.MergePatchType, ownerPatch(owner, rv, map[string]any{"spec": want.Spec}), metav1.PatchOptions{})
			return err
		})
}

// AdmitBox writes the ingress rule of the existing companion of boxID. It
// changes nothing without CompanionIngressRules or a companion.
func (c *Client) AdmitBox(ctx context.Context, boxID string) error {
	if !c.CompanionIngressRules || len(c.GatekeeperBoxTokenKey) == 0 {
		return nil
	}
	name, err := c.companionName(boxID)
	if err != nil {
		return err
	}
	dep, err := c.findGatekeeperDeployment(ctx, name, boxID)
	if err != nil || dep == nil {
		return err
	}
	_, err = c.ensureGatekeeperIngress(ctx, name, boxID, dep)
	return err
}

// AdmitEgressClient lets the Pod whose EgressClientLabel is client reach the
// companion of boxID, in place of the Pod that an earlier call named. A claimed
// replica needs it: the dataplane can take tens of seconds to apply a rule to a
// label that a running Pod gains, and the client label is there from creation.
func (c *Client) AdmitEgressClient(ctx context.Context, boxID, client string, f sandbox.Fence) error {
	if !c.CompanionIngressRules || len(c.GatekeeperBoxTokenKey) == 0 {
		return nil
	}
	if client == "" {
		return fmt.Errorf("sandbox: admit a pod without an egress client label to the companion of %q", boxID)
	}
	name, err := c.companionName(boxID)
	if err != nil {
		return err
	}
	dep, err := c.findGatekeeperDeployment(ctx, name, boxID)
	if err != nil {
		return err
	}
	if dep == nil {
		return fmt.Errorf("%w: %q", ErrNoGatekeeper, boxID)
	}
	if err := c.labels.notLater("gatekeeper deployment", dep, f); err != nil {
		return err
	}
	return c.setEgressClient(ctx, name, boxID, dep, f, func() (string, error) { return client, nil })
}

// adoptedEgressClient reads the EgressClientLabel of the live adopted Pod of
// boxID, or "" when it has none. Of two live Pods the one of the newest claim
// counts. A Pod of a later claim than f fails sandbox.ErrFenced.
func (c *Client) adoptedEgressClient(ctx context.Context, boxID string, f sandbox.Fence) (string, error) {
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.BoxIDLabel + "=" + boxID + "," + c.labels.AdoptedLabel + "=true"})
	if err != nil {
		return "", fmt.Errorf("sandbox: list the adopted pods of %q: %w", boxID, err)
	}
	live := slices.DeleteFunc(pods.Items, func(p corev1.Pod) bool { return p.DeletionTimestamp != nil })
	if len(live) == 0 {
		return "", nil
	}
	pod := slices.MaxFunc(live, func(a, b corev1.Pod) int {
		return cmp.Or(
			cmp.Compare(c.labels.podIdentity(&a).epoch, c.labels.podIdentity(&b).epoch),
			a.CreationTimestamp.Compare(b.CreationTimestamp.Time),
			cmp.Compare(a.Name, b.Name),
		)
	})
	if sandbox.Classify(c.labels.podIdentity(&pod).fence(), f, sandbox.ForDelete) == sandbox.OwnedLater {
		return "", fmt.Errorf("%w: pod %q belongs to a later claim", sandbox.ErrFenced, pod.Name)
	}
	return pod.Labels[c.labels.EgressClientLabel], nil
}

// setEgressClient names the one Pod that the client rule of a companion admits,
// or none when client returns "". The rule carries the fence of its writer and is
// never deleted by itself, so a late writer finds the later claim on it and
// fails sandbox.ErrFenced. It calls client after it reads the rule, so a rule
// written after that answer fails the write.
func (c *Client) setEgressClient(ctx context.Context, companion, boxID string, dep *appsv1.Deployment, f sandbox.Fence, client func() (string, error)) error {
	policies := c.kubeClient.NetworkingV1().NetworkPolicies(dep.Namespace)
	name, fence := egressClientRuleName(companion), c.labels.fenceLabels(f)
	var err error
	for range raiseDiskAttempts {
		var cur *networkingv1.NetworkPolicy
		cur, err = policies.Get(ctx, name, metav1.GetOptions{})
		exists := err == nil
		if err != nil && !apierrors.IsNotFound(err) {
			break
		}
		if exists {
			if !slices.ContainsFunc(cur.OwnerReferences, func(r metav1.OwnerReference) bool { return r.UID == dep.UID }) {
				return fmt.Errorf("%w: networkpolicy %q", errForeignOwner, name)
			}
			if err := c.labels.notLater("networkpolicy", cur, f); err != nil {
				return err
			}
		}
		admitted, cerr := client()
		if cerr != nil {
			return cerr
		}
		want := c.companionIngress(name, boxID, dep, map[string]string{c.labels.EgressClientLabel: admitted})
		if admitted == "" {
			want.Spec.Ingress = nil
		}
		if !exists {
			maps.Copy(want.Labels, fence)
			if _, err = policies.Create(ctx, want, metav1.CreateOptions{}); !apierrors.IsAlreadyExists(err) {
				break
			}
			continue
		}
		patch, merr := json.Marshal(map[string]any{
			"metadata": map[string]any{"resourceVersion": cur.ResourceVersion, "labels": fence},
			"spec":     map[string]any{"ingress": want.Spec.Ingress},
		})
		if merr != nil {
			return fmt.Errorf("sandbox: encode networkpolicy %q: %w", name, merr)
		}
		if _, err = policies.Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{}); !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
			break
		}
	}
	if err != nil {
		return fmt.Errorf("sandbox: set the egress client of %q: %w", boxID, err)
	}
	return nil
}
