package kubetest

import (
	"encoding/json"
	"maps"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var nodeGVR = corev1.SchemeGroupVersion.WithResource("nodes")

// Replica is an unadopted golden pool replica that PlantReplica puts in the fake cluster.
type Replica struct {
	Name     string
	Image    string
	Snapshot string
	// Bound is the phase of its PVC and Ready is the phase of its pod.
	Bound, Ready bool
	// Unschedulable makes the pod Pending for lack of node room; it implies Ready false.
	Unschedulable bool
	// Terminating gives the pod a deletion timestamp, as a delete still in flight leaves it.
	Terminating bool
	// Created is the creation time of the pod; zero keeps the clock of the fake.
	Created time.Time
}

// PlantReplica adds the pod and PVC of an unadopted replica of pool.
func (c *Cluster) PlantReplica(pool string, r Replica) {
	c.t.Helper()
	group := "snapshot.storage.k8s.io"
	phase, podPhase := corev1.ClaimPending, corev1.PodPending
	if r.Bound {
		phase = corev1.ClaimBound
	}
	if r.Ready {
		podPhase = corev1.PodRunning
	}
	var conds []corev1.PodCondition
	if r.Unschedulable {
		conds = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: "0/3 nodes are available: 3 Insufficient cpu."}}
	}
	labels := map[string]string{c.Client.Labels().GoldenPoolLabelKey: pool}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: r.Name, Namespace: Namespace, Labels: labels},
		Spec:       corev1.PersistentVolumeClaimSpec{DataSource: &corev1.TypedLocalObjectReference{APIGroup: &group, Kind: "VolumeSnapshot", Name: r.Snapshot}},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: phase},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: r.Name, Namespace: Namespace, Labels: labels},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "box", Image: r.Image}}},
		Status:     corev1.PodStatus{Phase: podPhase, Conditions: conds},
	}
	c.stamp(pvc)
	c.stamp(pod)
	if r.Terminating {
		now := metav1.Now()
		pod.DeletionTimestamp = &now
	}
	if !r.Created.IsZero() {
		pod.CreationTimestamp = metav1.NewTime(r.Created)
	}
	for _, err := range []error{c.Kube.Tracker().Create(pvcGVR, pvc, Namespace), c.Kube.Tracker().Create(podGVR, pod, Namespace)} {
		if err != nil {
			c.t.Fatalf("plant replica %s: %v", r.Name, err)
		}
	}
}

// PlantPlaceholder adds a running placeholder pod of the pool, on a ready node of the runsc pool.
func (c *Cluster) PlantPlaceholder(pool, name string, cpuMillis, memMiB int) {
	c.t.Helper()
	nodeLabels := maps.Clone(NodePoolLabels)
	nodeLabels["kubernetes.io/arch"], nodeLabels[c.Client.Labels().RunscReadyLabel] = "arm64", "true"
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-" + name, Labels: nodeLabels}}
	req := corev1.ResourceList{corev1.ResourceCPU: *resource.NewMilliQuantity(int64(cpuMillis), resource.DecimalSI), corev1.ResourceMemory: *resource.NewQuantity(int64(memMiB)*1024*1024, resource.BinarySI)}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: Namespace, Labels: map[string]string{c.Client.Labels().WarmPoolLabelKey: pool}, OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: pool + "-rs"}}},
		Spec:       corev1.PodSpec{NodeName: node.Name, Containers: []corev1.Container{{Name: "box", Resources: corev1.ResourceRequirements{Requests: req}}}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	c.stamp(pod)
	for _, err := range []error{c.Kube.Tracker().Create(nodeGVR, node, ""), c.Kube.Tracker().Create(podGVR, pod, Namespace)} {
		if err != nil {
			c.t.Fatalf("plant placeholder %s: %v", name, err)
		}
	}
}

// HasPod reports whether the pod still stands.
func (c *Cluster) HasPod(name string) bool {
	_, err := c.Kube.CoreV1().Pods(Namespace).Get(c.t.Context(), name, metav1.GetOptions{})
	return err == nil
}

// Deployments returns each Deployment name with its JSON spec, sorted by name.
func (c *Cluster) Deployments() []string {
	c.t.Helper()
	list, err := c.Kube.AppsV1().Deployments(Namespace).List(c.t.Context(), metav1.ListOptions{})
	if err != nil {
		c.t.Fatalf("list deployments: %v", err)
	}
	var out []string
	for _, d := range list.Items {
		raw, _ := json.Marshal(d.Spec)
		out = append(out, d.Name+string(raw))
	}
	return out
}
