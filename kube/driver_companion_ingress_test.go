package kube

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	networkingv1client "k8s.io/client-go/kubernetes/typed/networking/v1"
	ktesting "k8s.io/client-go/testing"

	"go.majorcontext.com/dungeon/kube/cluster"
	"go.majorcontext.com/dungeon/kube/kubetest"
	"go.majorcontext.com/dungeon/sandbox"
)

const (
	ingressBoxA     = "box_01h455vb4pex5vsknk084sn02q"
	ingressBoxB     = "box_01h455vb4pex5vsknk084sn02r"
	ingressWorkload = "box_01h455vb4pex5vsknk084sn02s"
)

type ingressCluster struct {
	*kubetest.Cluster
	t    *testing.T
	d    *Driver
	pool cluster.GoldenPoolSpec
}

func newIngressCluster(t *testing.T) ingressCluster {
	c := kubetest.New(t)
	c.Client.CompanionIngressRules = true
	pool := cluster.GoldenPoolSpec{Name: "p", Image: "example-dev@sha256:0000000000000000000000000000000000000000000000000000000000000000", SnapshotName: "snap", DiskSizeGiB: 1, DiskStorageClass: kubetest.DiskStorageClass, GatekeeperEgressPort: 9080}
	return ingressCluster{c, t, &Driver{Client: c.Client, Site: "site"}, pool}
}

func (c ingressCluster) ensure(box string, epoch uint64) {
	c.t.Helper()
	if _, err := c.d.EnsureEgress(c.t.Context(), sandbox.Key(box), ingressFence(epoch), sandbox.EgressSpec{}); err != nil {
		c.t.Fatal(err)
	}
}

func (c ingressCluster) admit(box, client string, epoch uint64) {
	c.t.Helper()
	if err := c.d.AdmitEgressClient(c.t.Context(), sandbox.Key(box), client, ingressFence(epoch)); err != nil {
		c.t.Fatal(err)
	}
}

func (c ingressCluster) replica(name string) *corev1.Pod {
	c.t.Helper()
	if err := c.Client.CreateRunscGoldenReplica(c.t.Context(), c.pool, name); err != nil {
		c.t.Fatal(err)
	}
	return c.pod(name)
}

func (c ingressCluster) pod(name string) *corev1.Pod {
	c.t.Helper()
	pod, err := c.Kube.CoreV1().Pods(kubetest.Namespace).Get(c.t.Context(), name, metav1.GetOptions{})
	if err != nil {
		c.t.Fatal(err)
	}
	return pod
}

func (c ingressCluster) claim(box string, epoch uint64) cluster.GoldenPoolReplica {
	c.t.Helper()
	bs := cluster.BoxSpec{Name: c.sandboxName(box), Labels: c.d.fenceLabels(ingressFence(epoch)), PodLabels: map[string]string{c.Client.Labels().BoxIDLabel: box}}
	r, adopted, err := c.Client.ClaimRunscGoldenReplica(c.t.Context(), c.pool.Name, bs)
	if err != nil || !adopted {
		c.t.Fatalf("claim = %+v, %v, %v", r, adopted, err)
	}
	return r
}

func (c ingressCluster) sandboxName(box string) string {
	c.t.Helper()
	name, err := c.d.name(sandbox.Key(box))
	if err != nil {
		c.t.Fatal(err)
	}
	return name
}

func ingressFence(epoch uint64) sandbox.Fence {
	return sandbox.Fence{Epoch: epoch, Token: fmt.Sprintf("t%d", epoch)}
}

// reaches plays a standing deny of ingress to every companion: only a policy
// whose peer matches the pod labels lets the pod in.
func (c ingressCluster) reaches(pod map[string]string, box string) bool {
	c.t.Helper()
	ns := kubetest.Deployment.Gatekeeper.Namespace
	name, err := c.Client.Naming().CompanionName(sandbox.Key(box))
	if err != nil {
		c.t.Fatal(err)
	}
	dep, err := c.Kube.AppsV1().Deployments(ns).Get(c.t.Context(), name, metav1.GetOptions{})
	if err != nil {
		c.t.Fatal(err)
	}
	policies, err := c.Kube.NetworkingV1().NetworkPolicies(ns).List(c.t.Context(), metav1.ListOptions{})
	if err != nil {
		c.t.Fatal(err)
	}
	matches := func(s *metav1.LabelSelector, l map[string]string) bool {
		sel, err := metav1.LabelSelectorAsSelector(s)
		return err == nil && !sel.Empty() && sel.Matches(labels.Set(l))
	}
	for _, p := range policies.Items {
		if !matches(&p.Spec.PodSelector, dep.Spec.Template.Labels) {
			continue
		}
		for _, rule := range p.Spec.Ingress {
			for _, peer := range rule.From {
				if matches(peer.PodSelector, pod) && peer.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] == kubetest.Namespace {
					return true
				}
			}
		}
	}
	return false
}

func (c ingressCluster) want(who string, pod map[string]string, box string, want bool) {
	c.t.Helper()
	if got := c.reaches(pod, box); got != want {
		c.t.Errorf("%s reaches the companion of %s = %v, want %v", who, box, got, want)
	}
}

func TestCompanionIngress_AClaimedReplicaReachesOnlyItsOwnCompanion(t *testing.T) {
	c := newIngressCluster(t)
	c.ensure(ingressBoxA, 1)
	c.ensure(ingressBoxB, 1)
	spare := c.replica("gp-p-one").Labels
	c.want("a parked spare", spare, ingressBoxA, false)

	r := c.claim(ingressBoxA, 1)
	c.admit(ingressBoxA, r.EgressClient, 1)

	c.want("the claimed pod by the labels it had before the claim", spare, ingressBoxA, true)
	c.want("the claimed pod by its labels", c.pod(r.SandboxName).Labels, ingressBoxA, true)
	c.want("the claimed pod", c.pod(r.SandboxName).Labels, ingressBoxB, false)
	c.want("the next spare", c.replica("gp-p-two").Labels, ingressBoxA, false)
	c.want("the refill of the claimed spare", c.refill(r.SandboxName).Labels, ingressBoxA, false)
	c.want("a cold pod of the box", map[string]string{c.Client.Labels().BoxIDLabel: ingressBoxB}, ingressBoxB, true)
}

func (c ingressCluster) refill(claimed string) *corev1.Pod {
	c.t.Helper()
	pods, err := c.Kube.CoreV1().Pods(kubetest.Namespace).List(c.t.Context(), metav1.ListOptions{})
	if err != nil {
		c.t.Fatal(err)
	}
	for i := range pods.Items {
		if n := pods.Items[i].Name; n != claimed && n != "gp-p-two" {
			return &pods.Items[i]
		}
	}
	c.t.Fatal("the claim made no refill")
	return nil
}

func TestCompanionIngress_AReplacedPodLosesItsRule(t *testing.T) {
	c := newIngressCluster(t)
	c.ensure(ingressBoxA, 1)
	first := map[string]string{c.Client.Labels().EgressClientLabel: "first"}
	second := map[string]string{c.Client.Labels().EgressClientLabel: "second"}
	c.admit(ingressBoxA, "first", 1)
	c.admit(ingressBoxA, "second", 1)
	c.want("the replaced pod", first, ingressBoxA, false)
	c.want("the current pod", second, ingressBoxA, true)

	c.ensure(ingressBoxA, 2)
	c.want("the pod of the earlier spawn", second, ingressBoxA, false)
}

func TestCompanionIngress_ALateCallKeepsTheRuleOfTheNewerClaim(t *testing.T) {
	admit := func(ctx context.Context, late *Driver) error {
		return late.AdmitEgressClient(ctx, ingressBoxA, "old", ingressFence(1))
	}
	ensure := func(ctx context.Context, late *Driver) error {
		_, err := late.EnsureEgress(ctx, ingressBoxA, ingressFence(1), sandbox.EgressSpec{})
		return err
	}
	for _, tc := range []struct {
		name         string
		call         func(context.Context, *Driver) error
		newCompanion bool
	}{
		{"admission before a newer claim", admit, false},
		{"admission before a newer companion", admit, true},
		{"ensure before a newer claim", ensure, false},
	} {
		for _, verb := range []string{"create", "patch"} {
			t.Run(tc.name+" at "+verb, func(t *testing.T) {
				c := newIngressCluster(t)
				c.ensure(ingressBoxA, 1)
				if verb == "create" {
					c.dropClientRule(ingressBoxA)
				}
				paused := false
				late := c.lateDriver(func(at string) {
					if paused || at != verb {
						return
					}
					paused = true
					if tc.newCompanion {
						if err := c.d.DeleteEgressAndWait(t.Context(), ingressBoxA, ingressFence(2)); err != nil {
							t.Fatal(err)
						}
						c.collectGarbage(ingressBoxA)
					}
					c.ensure(ingressBoxA, 2)
					c.admit(ingressBoxA, "new", 2)
				})
				if err := tc.call(t.Context(), late); err == nil || !paused {
					t.Errorf("the late call = %v (paused %v), want an error", err, paused)
				}
				c.want("the pod of the newer claim", map[string]string{c.Client.Labels().EgressClientLabel: "new"}, ingressBoxA, true)
				c.want("the pod of the older claim", map[string]string{c.Client.Labels().EgressClientLabel: "old"}, ingressBoxA, false)
			})
		}
	}
}

func (c ingressCluster) dropClientRule(box string) {
	c.t.Helper()
	name, err := c.Client.Naming().CompanionName(sandbox.Key(box))
	if err != nil {
		c.t.Fatal(err)
	}
	if err := c.Kube.NetworkingV1().NetworkPolicies(kubetest.Deployment.Gatekeeper.Namespace).Delete(c.t.Context(), name+"-client", metav1.DeleteOptions{}); err != nil {
		c.t.Fatal(err)
	}
}

// collectGarbage deletes the dependents of a deleted companion.
func (c ingressCluster) collectGarbage(box string) {
	c.t.Helper()
	ns, ctx := kubetest.Deployment.Gatekeeper.Namespace, c.t.Context()
	name, err := c.Client.Naming().CompanionName(sandbox.Key(box))
	if err != nil {
		c.t.Fatal(err)
	}
	policies := c.Kube.NetworkingV1().NetworkPolicies(ns)
	for _, err := range []error{
		c.Kube.CoreV1().Secrets(ns).Delete(ctx, name, metav1.DeleteOptions{}),
		c.Kube.CoreV1().Services(ns).Delete(ctx, name, metav1.DeleteOptions{}),
		c.Kube.PolicyV1().PodDisruptionBudgets(ns).Delete(ctx, name, metav1.DeleteOptions{}),
		policies.Delete(ctx, name, metav1.DeleteOptions{}),
		policies.Delete(ctx, name+"-client", metav1.DeleteOptions{}),
	} {
		if err != nil && !apierrors.IsNotFound(err) {
			c.t.Fatal(err)
		}
	}
}

// lateDriver runs before ahead of each write of a client rule.
func (c ingressCluster) lateDriver(before func(verb string)) *Driver {
	late := cluster.NewWithClients(c.Dyn, pausedKube{c.Kube, before}, kubetest.Namespace, kubetest.Naming)
	late.GatekeeperBoxTokenKey = c.Client.GatekeeperBoxTokenKey
	late.SetGatekeeperBoxToken(func([]byte, string) string { return "token" })
	late.Deployment = c.Client.Deployment
	late.CompanionIngressRules = true
	return &Driver{Client: late, Site: "site"}
}

type pausedKube struct {
	kubernetes.Interface
	before func(verb string)
}

type pausedNetworking struct {
	networkingv1client.NetworkingV1Interface
	before func(verb string)
}

type pausedPolicies struct {
	networkingv1client.NetworkPolicyInterface
	before func(verb string)
}

func (k pausedKube) NetworkingV1() networkingv1client.NetworkingV1Interface {
	return pausedNetworking{k.Interface.NetworkingV1(), k.before}
}

func (n pausedNetworking) NetworkPolicies(ns string) networkingv1client.NetworkPolicyInterface {
	return pausedPolicies{n.NetworkingV1Interface.NetworkPolicies(ns), n.before}
}

func (p pausedPolicies) Create(ctx context.Context, np *networkingv1.NetworkPolicy, o metav1.CreateOptions) (*networkingv1.NetworkPolicy, error) {
	if strings.HasSuffix(np.Name, "-client") {
		p.before("create")
	}
	return p.NetworkPolicyInterface.Create(ctx, np, o)
}

func (p pausedPolicies) Patch(ctx context.Context, name string, pt types.PatchType, data []byte, o metav1.PatchOptions, sub ...string) (*networkingv1.NetworkPolicy, error) {
	if strings.HasSuffix(name, "-client") {
		p.before("patch")
	}
	return p.NetworkPolicyInterface.Patch(ctx, name, pt, data, o, sub...)
}

func TestCompanionIngress_WorkloadAndBoxRulesDoNotCarryOver(t *testing.T) {
	c := newIngressCluster(t)
	c.ensure(ingressWorkload, 1)
	c.ensure(ingressBoxA, 1)
	c.pool.EgressClient = cluster.NewEgressClient()
	c.admit(ingressWorkload, c.pool.EgressClient, 1)
	spare := c.replica("gp-p-one").Labels
	c.want("the parked spare", spare, ingressWorkload, true)
	c.want("the parked spare", spare, ingressBoxA, false)

	if err := c.d.DeleteEgressAndWait(t.Context(), ingressWorkload, ingressFence(1)); err != nil {
		t.Fatal(err)
	}
	for _, rule := range c.rulesAfterCollection() {
		if rule.Labels[c.Client.Labels().BoxIDLabel] != ingressBoxA {
			t.Errorf("rule %s stays after the release of its companion", rule.Name)
		}
	}
	r := c.claim(ingressBoxA, 1)
	c.want("the claimed pod before its rule", spare, ingressBoxA, false)
	c.admit(ingressBoxA, r.EgressClient, 1)
	c.want("the claimed pod", spare, ingressBoxA, true)
}

// rulesAfterCollection lists the policies that the garbage collector keeps.
func (c ingressCluster) rulesAfterCollection() (kept []networkingv1.NetworkPolicy) {
	c.t.Helper()
	ns := kubetest.Deployment.Gatekeeper.Namespace
	policies, err := c.Kube.NetworkingV1().NetworkPolicies(ns).List(c.t.Context(), metav1.ListOptions{})
	if err != nil {
		c.t.Fatal(err)
	}
	for _, p := range policies.Items {
		if len(p.OwnerReferences) != 1 {
			c.t.Fatalf("policy %s has owners %v, want the companion Deployment", p.Name, p.OwnerReferences)
		}
		if _, err := c.Kube.AppsV1().Deployments(ns).Get(c.t.Context(), p.OwnerReferences[0].Name, metav1.GetOptions{}); err == nil {
			kept = append(kept, p)
		}
	}
	return kept
}

func TestCompanionIngress_AdmitBoxCoversACompanionOfBeforeTheRules(t *testing.T) {
	c := newIngressCluster(t)
	c.Client.CompanionIngressRules = false
	c.ensure(ingressBoxA, 1)
	pod := map[string]string{c.Client.Labels().BoxIDLabel: ingressBoxA}
	c.want("the box with the rules off", pod, ingressBoxA, false)
	c.Client.CompanionIngressRules = true
	for range 2 {
		if err := c.d.AdmitBox(t.Context(), ingressBoxA); err != nil {
			t.Fatal(err)
		}
	}
	c.want("the box", pod, ingressBoxA, true)
	if err := c.d.AdmitBox(t.Context(), ingressBoxB); err != nil {
		t.Errorf("AdmitBox without a companion = %v, want nil", err)
	}
}

func TestCompanionIngress_ReplicasOfOneRevisionShareTheirSpec(t *testing.T) {
	c := newIngressCluster(t)
	first, err := c.Client.EnsureRunscGoldenPool(t.Context(), c.pool)
	if err != nil {
		t.Fatal(err)
	}
	second, err := c.Client.EnsureRunscGoldenPool(t.Context(), c.pool)
	if err != nil || first.AgentSecret() != second.AgentSecret() {
		t.Errorf("revision of an unchanged pool = %q then %q, %v; want one", first.AgentSecret(), second.AgentSecret(), err)
	}
	one, two := c.replica("gp-p-one"), c.replica("gp-p-two")
	if a, b := one.Spec.TopologySpreadConstraints, two.Spec.TopologySpreadConstraints; len(a) == 0 || !reflect.DeepEqual(a, b) {
		t.Errorf("spread of two replicas = %+v and %+v; want one that counts both", a, b)
	}
}

func (c ingressCluster) adoptedPod(name string, epoch uint64, terminating bool) map[string]string {
	c.t.Helper()
	k := c.Client.Labels()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: kubetest.Namespace, Labels: c.d.fenceLabels(ingressFence(epoch))}}
	maps.Copy(pod.Labels, map[string]string{k.BoxIDLabel: ingressBoxA, k.AdoptedLabel: "true", k.EgressClientLabel: name})
	if terminating {
		now := metav1.Now()
		pod.DeletionTimestamp, pod.Finalizers = &now, []string{"example.test/hold"}
	}
	if err := c.Kube.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), pod, kubetest.Namespace); err != nil {
		c.t.Fatal(err)
	}
	return map[string]string{k.EgressClientLabel: name}
}

func TestCompanionIngress_AnEnsureAdmitsTheLivePodOfTheNewestClaim(t *testing.T) {
	type pod struct {
		name        string
		epoch       uint64
		terminating bool
		admitted    bool
	}
	for _, tc := range []struct {
		name  string
		epoch uint64
		pods  []pod
	}{
		{"a retry of the claim", 1, []pod{{name: "a", epoch: 1, admitted: true}}},
		{"a newer claim beside the pod of the earlier one", 2, []pod{{name: "a", epoch: 1, admitted: true}}},
		{"two live pods, the newest first", 2, []pod{{name: "a", epoch: 2, admitted: true}, {name: "b", epoch: 1}}},
		{"two live pods, the newest last", 2, []pod{{name: "a", epoch: 1}, {name: "b", epoch: 2, admitted: true}}},
		{"a terminating pod first", 2, []pod{{name: "a", epoch: 2, terminating: true}, {name: "b", epoch: 1, admitted: true}}},
		{"only a terminating pod", 1, []pod{{name: "a", epoch: 1, terminating: true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newIngressCluster(t)
			c.ensure(ingressBoxA, 1)
			c.admit(ingressBoxA, "a", 1)
			clients := map[string]map[string]string{}
			for _, p := range tc.pods {
				clients[p.name] = c.adoptedPod(p.name, p.epoch, p.terminating)
			}
			c.ensure(ingressBoxA, tc.epoch)
			for _, p := range tc.pods {
				c.want("pod "+p.name, clients[p.name], ingressBoxA, p.admitted)
			}
		})
	}
}

func TestCompanionIngress_AnEnsureClearsTheRuleOfAReturnedPod(t *testing.T) {
	c := newIngressCluster(t)
	c.ensure(ingressBoxA, 1)
	client := c.adoptedPod("a", 1, false)
	c.ensure(ingressBoxA, 1)
	c.want("the claimed pod", client, ingressBoxA, true)
	c.EditPod("a", func(p *corev1.Pod) { p.Labels = client })
	c.ensure(ingressBoxA, 1)
	c.want("the returned pod", client, ingressBoxA, false)
}

func TestCompanionIngress_AFailedCallKeepsTheRule(t *testing.T) {
	for _, tc := range []struct {
		name string
		call func(*testing.T, ingressCluster) error
		is   error
	}{
		{"an ensure that cannot list the pods", func(t *testing.T, c ingressCluster) error {
			c.Kube.PrependReactor("list", "pods", func(ktesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("the server is overloaded")
			})
			_, err := c.d.EnsureEgress(t.Context(), ingressBoxA, ingressFence(1), sandbox.EgressSpec{})
			return err
		}, nil},
		{"an ensure of an older claim than the pod", func(t *testing.T, c ingressCluster) error {
			c.adoptedPod("b", 2, false)
			_, err := c.d.EnsureEgress(t.Context(), ingressBoxA, ingressFence(1), sandbox.EgressSpec{})
			return err
		}, sandbox.ErrFenced},
		{"an admission without a label", func(t *testing.T, c ingressCluster) error {
			return c.d.AdmitEgressClient(t.Context(), ingressBoxA, "", ingressFence(1))
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newIngressCluster(t)
			c.ensure(ingressBoxA, 1)
			client := c.adoptedPod("a", 1, false)
			c.admit(ingressBoxA, "a", 1)
			if err := tc.call(t, c); err == nil || tc.is != nil && !errors.Is(err, tc.is) {
				t.Errorf("call = %v, want an error that is %v", err, tc.is)
			}
			c.want("the claimed pod", client, ingressBoxA, true)
		})
	}
}

func TestCompanionIngress_AnEnsureKeepsAClaimThatLandsDuringItsWrite(t *testing.T) {
	c := newIngressCluster(t)
	c.ensure(ingressBoxA, 1)
	var client map[string]string
	slow := c.lateDriver(func(verb string) {
		if verb == "patch" && client == nil {
			client = c.adoptedPod("a", 1, false)
			c.admit(ingressBoxA, "a", 1)
		}
	})
	if _, err := slow.EnsureEgress(t.Context(), ingressBoxA, ingressFence(1), sandbox.EgressSpec{}); err != nil || client == nil {
		t.Fatalf("ensure = %v (claimed %v)", err, client)
	}
	c.want("the claimed pod", client, ingressBoxA, true)
}
