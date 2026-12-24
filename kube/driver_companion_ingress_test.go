package kube

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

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

func ingressFence(epoch uint64) sandbox.Fence { return sandbox.Fence{Epoch: epoch, Token: "t"} }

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
	if rules := c.rulesAfterCollection(); len(rules) != 1 || rules[0].Labels[c.Client.Labels().BoxIDLabel] != ingressBoxA {
		t.Fatalf("rules after the release = %v, want only the one of the box", rules)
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
