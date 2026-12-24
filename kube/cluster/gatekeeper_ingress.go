package cluster

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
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
	if !c.CompanionIngressRules || len(c.GatekeeperBoxTokenKey) == 0 || client == "" {
		return nil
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
	if err := c.dropEgressClient(ctx, name); err != nil {
		return err
	}
	want := c.companionIngress(egressClientRuleName(name), boxID, dep, map[string]string{c.labels.EgressClientLabel: client})
	if _, err := c.kubeClient.NetworkingV1().NetworkPolicies(dep.Namespace).Create(ctx, want, metav1.CreateOptions{}); err != nil {
		return fmt.Errorf("sandbox: admit the egress client of %q: %w", boxID, err)
	}
	return nil
}

func (c *Client) dropEgressClient(ctx context.Context, companion string) error {
	name := egressClientRuleName(companion)
	err := c.kubeClient.NetworkingV1().NetworkPolicies(c.Deployment.Gatekeeper.Namespace).Delete(ctx, name, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("sandbox: delete gatekeeper networkpolicy %q: %w", name, err)
	}
	return nil
}
