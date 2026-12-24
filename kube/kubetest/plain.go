package kubetest

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"testing"

	jsonpatch "gopkg.in/evanphx/json-patch.v4"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ktesting "k8s.io/client-go/testing"

	"go.majorcontext.com/dungeon/sandbox"
)

// NewPlain builds a fake cluster for the plain profile: a created Pod runs and
// is Ready at once, a PVC update with a stale version conflicts, and
// StrandPod makes a Pod outlive its delete as one on a lost node does.
func NewPlain(t *testing.T) *Cluster { return build(t) }

func (c *Cluster) plainMode() {
	c.strands = map[string]bool{}
	c.Client.Plain, c.Client.NetworkPolicyEnforced, c.Client.NodeEgressPolicyEnforced = true, true, true
	c.Client.DiskStorageClass = DiskStorageClass
	c.Kube.PrependReactor("create", "pods", c.createPod)
	c.Kube.PrependReactor("update", "pods", c.ungatePod)
	c.Kube.PrependReactor("delete", "pods", c.deletePod)
	c.Kube.PrependReactor("patch", "pods", c.patchPodLabels)
	c.Kube.PrependReactor("update", "persistentvolumeclaims", c.conflictPVC)
	c.Kube.PrependReactor("update", "networkpolicies", c.versionPolicy)
	c.Kube.PrependReactor("patch", "networkpolicies", c.patchPolicy)
	c.Kube.PrependReactor("delete", "networkpolicies", c.deletePolicy)
}

func (c *Cluster) createPod(a ktesting.Action) (bool, runtime.Object, error) {
	pod := a.(ktesting.CreateAction).GetObject().(*corev1.Pod).DeepCopy()
	if pod.UID != "" {
		return false, nil, nil
	}
	c.stamp(pod)
	if len(pod.Spec.SchedulingGates) > 0 {
		pod.Status.Phase = corev1.PodPending
	} else {
		c.run(pod)
	}
	if err := c.Kube.Tracker().Create(podGVR, pod, Namespace); err != nil {
		return true, nil, err
	}
	if pod.Status.Phase == corev1.PodRunning {
		c.bindDisks(pod)
	}
	return true, pod, nil
}

// ungatePod schedules and runs a Pod whose last scheduling gate an update removed.
func (c *Cluster) ungatePod(a ktesting.Action) (bool, runtime.Object, error) {
	pod, ok := a.(ktesting.UpdateAction).GetObject().(*corev1.Pod)
	if !ok || len(pod.Spec.SchedulingGates) > 0 || pod.Status.Phase != corev1.PodPending {
		return false, nil, nil
	}
	c.run(pod)
	c.bindDisks(pod)
	return false, nil, nil
}

func (c *Cluster) run(pod *corev1.Pod) {
	if !c.publishWorkspace(pod) {
		return
	}
	pod.Status = corev1.PodStatus{
		Phase:             corev1.PodRunning,
		PodIP:             "10.0.0." + strconv.FormatInt(c.seq.Load()%250, 10),
		ContainerStatuses: []corev1.ContainerStatus{{Name: "sandbox", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
		Conditions: []corev1.PodCondition{
			{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
			{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()},
		},
	}
}

// deletePod enforces the preconditions of a delete. A stranded Pod only gets a
// deletion timestamp and an Unknown phase.
func (c *Cluster) deletePod(a ktesting.Action) (bool, runtime.Object, error) {
	act := a.(ktesting.DeleteActionImpl)
	cur, err := c.Kube.Tracker().Get(a.GetResource(), act.GetNamespace(), act.GetName())
	if err != nil {
		return true, nil, err
	}
	pod := cur.(*corev1.Pod)
	if p := act.DeleteOptions.Preconditions; p != nil && (p.UID != nil && pod.UID != *p.UID || p.ResourceVersion != nil && pod.ResourceVersion != *p.ResourceVersion) {
		return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), act.GetName(), fmt.Errorf("precondition failed"))
	}
	if !c.strands[pod.Name] {
		return false, nil, nil
	}
	next := pod.DeepCopy()
	now := metav1.Now()
	next.DeletionTimestamp = &now
	next.Status.Phase = corev1.PodUnknown
	return true, nil, c.Kube.Tracker().Update(podGVR, next, Namespace)
}

// patchPodLabels applies a merge patch of Pod labels as the API server does: a
// resourceVersion in the patch must match, and the patch moves the version.
func (c *Cluster) patchPodLabels(a ktesting.Action) (bool, runtime.Object, error) {
	act := a.(ktesting.PatchAction)
	if act.GetPatchType() == types.JSONPatchType {
		return c.jsonPatchPod(act)
	}
	var body struct {
		Metadata struct {
			ResourceVersion string             `json:"resourceVersion"`
			Labels          map[string]*string `json:"labels"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(act.GetPatch(), &body); err != nil {
		return true, nil, err
	}
	cur, err := c.Kube.Tracker().Get(podGVR, act.GetNamespace(), act.GetName())
	if err != nil {
		return true, nil, err
	}
	pod := cur.(*corev1.Pod).DeepCopy()
	if rv := body.Metadata.ResourceVersion; rv != "" && rv != pod.ResourceVersion {
		return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), pod.Name, fmt.Errorf("stale resourceVersion"))
	}
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	for k, v := range body.Metadata.Labels {
		if v == nil {
			delete(pod.Labels, k)
		} else {
			pod.Labels[k] = *v
		}
	}
	pod.ResourceVersion = strconv.FormatInt(100+c.seq.Add(1), 10)
	return true, pod, c.Kube.Tracker().Update(podGVR, pod, act.GetNamespace())
}

func (c *Cluster) jsonPatchPod(act ktesting.PatchAction) (bool, runtime.Object, error) {
	cur, err := c.Kube.Tracker().Get(podGVR, act.GetNamespace(), act.GetName())
	if err != nil {
		return true, nil, err
	}
	raw, err := json.Marshal(cur)
	if err != nil {
		return true, nil, err
	}
	patch, err := jsonpatch.DecodePatch(act.GetPatch())
	if err != nil {
		return true, nil, err
	}
	if raw, err = patch.Apply(raw); err != nil {
		return true, nil, apierrors.NewGenericServerResponse(http.StatusUnprocessableEntity, "patch", act.GetResource().GroupResource(), act.GetName(), err.Error(), 0, false)
	}
	pod := &corev1.Pod{}
	if err := json.Unmarshal(raw, pod); err != nil {
		return true, nil, err
	}
	pod.ResourceVersion = strconv.FormatInt(100+c.seq.Add(1), 10)
	return true, pod, c.Kube.Tracker().Update(podGVR, pod, act.GetNamespace())
}

func (c *Cluster) TerminateSandbox(b sandbox.Key) {
	c.t.Helper()
	name, err := c.sandboxName(string(b))
	if err != nil {
		c.t.Fatalf("terminate the pod of %s: %v", b, err)
	}
	c.EditPod(name, func(p *corev1.Pod) {
		now := metav1.Now()
		p.DeletionTimestamp = &now
	})
}

func (c *Cluster) conflictPVC(a ktesting.Action) (bool, runtime.Object, error) {
	pvc, ok := a.(ktesting.UpdateAction).GetObject().(*corev1.PersistentVolumeClaim)
	if !ok {
		return false, nil, nil
	}
	cur, err := c.Kube.Tracker().Get(a.GetResource(), a.GetNamespace(), pvc.Name)
	if err == nil && cur.(*corev1.PersistentVolumeClaim).ResourceVersion != pvc.ResourceVersion {
		return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), pvc.Name, fmt.Errorf("stale resourceVersion"))
	}
	return false, nil, nil
}

// StrandPod makes the Pod of box b survive its delete, as a Pod on a lost node does.
func (c *Cluster) StrandPod(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.strands[name] = true
}

// RemoveNode plays the Pod garbage collector after the Node object is deleted.
func (c *Cluster) RemoveNode(name string) {
	c.t.Helper()
	c.mu.Lock()
	delete(c.strands, name)
	c.mu.Unlock()
	if err := c.Kube.Tracker().Delete(podGVR, Namespace, name); err != nil {
		c.t.Fatalf("remove the node of %s: %v", name, err)
	}
}

func (c *Cluster) plantPlain(name string, o sandbox.Object) {
	labels := map[string]string{c.Client.Labels().BoxIDLabel: string(o.Box), c.Client.Labels().PlainSandboxLabel: "true"}
	if o.Fence.Token != "" {
		labels[c.Client.Labels().SpawnTokenLabel] = o.Fence.Token
	}
	if o.Fence.Epoch != 0 {
		labels[c.Client.Labels().ClaimEpochLabel] = strconv.FormatUint(o.Fence.Epoch, 10)
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: Namespace, Labels: labels}}
	c.stamp(pod)
	c.run(pod)
	if err := c.Kube.Tracker().Create(podGVR, pod, Namespace); err != nil {
		c.t.Fatalf("plant pod: %v", err)
	}
}

// versionPolicy gives an updated policy a new resourceVersion and refuses a stale one.
func (c *Cluster) versionPolicy(a ktesting.Action) (bool, runtime.Object, error) {
	pol, ok := a.(ktesting.UpdateAction).GetObject().(*networkingv1.NetworkPolicy)
	if !ok {
		return false, nil, nil
	}
	cur, err := c.Kube.Tracker().Get(a.GetResource(), a.GetNamespace(), pol.Name)
	if err == nil && cur.(*networkingv1.NetworkPolicy).ResourceVersion != pol.ResourceVersion {
		return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), pol.Name, fmt.Errorf("stale resourceVersion"))
	}
	pol.ResourceVersion = strconv.FormatInt(100+c.seq.Add(1), 10)
	return false, nil, nil
}

// patchPolicy applies a merge patch as the API server does: a resourceVersion in
// the patch must match, and the patch moves the version.
func (c *Cluster) patchPolicy(a ktesting.Action) (bool, runtime.Object, error) {
	act := a.(ktesting.PatchAction)
	cur, err := c.Kube.Tracker().Get(a.GetResource(), act.GetNamespace(), act.GetName())
	if err != nil {
		return true, nil, err
	}
	raw, err := json.Marshal(cur)
	if err != nil {
		return true, nil, err
	}
	if raw, err = jsonpatch.MergePatch(raw, act.GetPatch()); err != nil {
		return true, nil, err
	}
	pol := &networkingv1.NetworkPolicy{}
	if err := json.Unmarshal(raw, pol); err != nil {
		return true, nil, err
	}
	if pol.ResourceVersion != cur.(*networkingv1.NetworkPolicy).ResourceVersion {
		return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), pol.Name, fmt.Errorf("stale resourceVersion"))
	}
	pol.ResourceVersion = strconv.FormatInt(100+c.seq.Add(1), 10)
	return true, pol, c.Kube.Tracker().Update(a.GetResource(), pol, act.GetNamespace())
}

// deletePolicy enforces the UID and resourceVersion preconditions of a delete.
func (c *Cluster) deletePolicy(a ktesting.Action) (bool, runtime.Object, error) {
	act := a.(ktesting.DeleteActionImpl)
	cur, err := c.Kube.Tracker().Get(a.GetResource(), act.GetNamespace(), act.GetName())
	if err != nil {
		return true, nil, err
	}
	pol := cur.(*networkingv1.NetworkPolicy)
	if p := act.DeleteOptions.Preconditions; p != nil && (p.UID != nil && pol.UID != *p.UID || p.ResourceVersion != nil && pol.ResourceVersion != *p.ResourceVersion) {
		return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), act.GetName(), fmt.Errorf("precondition failed"))
	}
	return false, nil, nil
}

// Objects returns the pods and network policies of the cluster as JSON without
// the fields that the fake API server stamps, sorted by name.
func (c *Cluster) Objects() []string {
	c.t.Helper()
	var out []string
	add := func(o any) {
		raw, err := json.Marshal(o)
		if err != nil {
			c.t.Fatalf("marshal: %v", err)
		}
		var m map[string]any
		_ = json.Unmarshal(raw, &m)
		scrub(m)
		raw, _ = json.Marshal(m)
		out = append(out, string(raw))
	}
	pods, _ := c.Kube.CoreV1().Pods(Namespace).List(c.t.Context(), metav1.ListOptions{})
	for _, p := range pods.Items {
		add(p)
	}
	policies, _ := c.Kube.NetworkingV1().NetworkPolicies(Namespace).List(c.t.Context(), metav1.ListOptions{})
	for _, p := range policies.Items {
		add(p)
	}
	sort.Strings(out)
	return out
}

func scrub(v any) {
	switch x := v.(type) {
	case map[string]any:
		for _, k := range []string{"uid", "resourceVersion", "creationTimestamp", "ownerReferences", "lastTransitionTime", "podIP"} {
			delete(x, k)
		}
		for _, e := range x {
			scrub(e)
		}
	case []any:
		for _, e := range x {
			scrub(e)
		}
	}
}

// PlantScheduleEvent records a scheduler event on the live Pod of box b.
func (c *Cluster) PlantScheduleEvent(b sandbox.Key, reason, message string) {
	c.t.Helper()
	pods, err := c.Kube.CoreV1().Pods(Namespace).List(c.t.Context(), metav1.ListOptions{LabelSelector: c.Client.Labels().BoxIDLabel + "=" + string(b)})
	if err != nil || len(pods.Items) != 1 {
		c.t.Fatalf("pods of %s: %d, %v; want one", b, len(pods.Items), err)
	}
	pod := pods.Items[0]
	ev := &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: pod.Name + "." + reason, Namespace: Namespace},
		InvolvedObject: corev1.ObjectReference{Kind: "Pod", Name: pod.Name, UID: pod.UID},
		Reason:         reason, Message: message, LastTimestamp: metav1.Now(),
	}
	if _, err := c.Kube.CoreV1().Events(Namespace).Create(c.t.Context(), ev, metav1.CreateOptions{}); err != nil {
		c.t.Fatalf("plant event %s: %v", reason, err)
	}
}
