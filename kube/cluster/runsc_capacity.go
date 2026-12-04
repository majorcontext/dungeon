package cluster

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/majorcontext/dungeon/sandbox/vocab"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
)

// RunscVersion is the pinned runsc release.
const RunscVersion = "20261019.0"

// nodeLabels is the node selector of a pod on placement p.
func (c *Client) nodeLabels(p NodePlacement, class vocab.SizeClass) map[string]string {
	return mergeStrings(c.plainRuntimeOf(class).nodeLabels, map[string]string{archNodeSelectorKey: p.Arch()})
}

func (c *Client) nodeLabelSelector(p NodePlacement, class vocab.SizeClass) string {
	labels := c.nodeLabels(p, class)
	var terms []string
	for _, k := range sortedKeys(labels) {
		terms = append(terms, k+"="+labels[k])
	}
	return strings.Join(terms, ",")
}

func (c *Client) matchesNode(p NodePlacement, class vocab.SizeClass, labels map[string]string) bool {
	for k, v := range c.nodeLabels(p, class) {
		if labels[k] != v {
			return false
		}
	}
	return true
}

// replicaNode reports a node that a golden replica of class could use.
func (c *Client) replicaNode(labels map[string]string, class vocab.SizeClass) bool {
	return (!c.RunscProfile() || labels[c.labels.RunscReadyLabel] == "true") && c.matchesNode(c.Placement, class, labels)
}

func (k LabelKeys) warmPoolBoxSpec(spec WarmPoolSpec) BoxSpec {
	return BoxSpec{
		Name:           spec.Name,
		Image:          spec.Image,
		CPUMillis:      spec.CPUMillis,
		CPULimitMillis: spec.CPULimitMillis,
		MemoryMiB:      spec.MemoryMiB,
		Placement:      spec.Placement,
		Labels:         map[string]string{k.WarmPoolLabelKey: spec.Name, k.WarmPoolSizeClassLabelKey: string(spec.Class)},
		PodLabels:      map[string]string{k.WarmPoolLabelKey: spec.Name, k.WarmPoolSizeClassLabelKey: string(spec.Class)},
		// The pause image has no probe target: Running is Ready.
		WarmNoReadinessProbe: true,
		// Only the pool sets this. A real box keeps the normal grace to flush.
		WarmFastTerminationGrace: true,
		GatekeeperEgressPort:     spec.GatekeeperEgressPort,
		DNSNameserver:            spec.DNSNameserver,
		ControlPlanePodCIDRs:     spec.ControlPlanePodCIDRs,
		// A lower priority than the box class lets a real box preempt a placeholder.
		PriorityClassName:            spec.PriorityClassName,
		WarmPoolTopologySpread:       true,
		WarmPoolZoneCoverageRequired: true,
		// Capped by Replicas: a pool smaller than the zone count would otherwise
		// strand every placeholder Pending, waiting for domains it cannot fill.
		WarmPoolZoneMinDomains: int32(min(spec.ZoneCount, spec.Replicas)),
		WarmDiskSizeGiB:        spec.PreAttachedDiskSizeGiB,
		WarmDiskStorageClass:   spec.PreAttachedDiskStorageClass,
	}
}

// boxContainer returns the sandbox container, or the first when none is named so.
func boxContainer(spec *corev1.PodSpec) *corev1.Container {
	if spec == nil || len(spec.Containers) == 0 {
		return nil
	}
	for i := range spec.Containers {
		if spec.Containers[i].Name == sandboxContainerName {
			return &spec.Containers[i]
		}
	}
	return &spec.Containers[0]
}

// EnsurePlaceholders keeps the placeholder Deployment of spec: Pods of the warm
// pool shape that a box preempts.
func (c *Client) EnsurePlaceholders(ctx context.Context, spec WarmPoolSpec) error {
	if spec.Name == "" || spec.Replicas <= 0 {
		return fmt.Errorf("sandbox: placeholders %q need a name and a positive replica count", spec.Name)
	}
	spec.Placement = resolvePlacement(spec.Placement, c.Placement)
	spec.PreAttachedDiskSizeGiB = 0
	bs := c.labels.warmPoolBoxSpec(spec)
	bs.applyShape(c.ClassShape(spec.Class))
	bs.runtime, bs.Readiness = c.plainRuntimeOf(spec.Class), c.readiness
	ps, err := c.podShape().buildPodSpec(bs)
	if err != nil {
		return err
	}
	replicas := int32(spec.Replicas)
	want := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: spec.Name, Namespace: c.namespace, Labels: bs.Labels},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{c.labels.WarmPoolLabelKey: spec.Name}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: bs.PodLabels}, Spec: ps},
		},
	}
	deployments := c.kubeClient.AppsV1().Deployments(c.namespace)
	cur, err := deployments.Get(ctx, spec.Name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		_, err = deployments.Create(ctx, want, metav1.CreateOptions{})
	case err == nil:
		next := cur.DeepCopy()
		next.Labels, next.Spec.Replicas, next.Spec.Template = want.Labels, want.Spec.Replicas, want.Spec.Template
		_, err = deployments.Update(ctx, next, metav1.UpdateOptions{})
	}
	if err != nil {
		return fmt.Errorf("sandbox: ensure placeholders %q: %w", spec.Name, err)
	}
	return nil
}

// DeletePlaceholders deletes the placeholder Deployment of name; it is idempotent.
func (c *Client) DeletePlaceholders(ctx context.Context, name string) error {
	err := c.kubeClient.AppsV1().Deployments(c.namespace).Delete(ctx, name, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("sandbox: delete placeholders %q: %w", name, err)
	}
	return nil
}

// PlaceholderStatus reads the placeholder Deployment of name and its Pods.
func (c *Client) PlaceholderStatus(ctx context.Context, name string) (WarmPoolStatus, error) {
	d, err := c.kubeClient.AppsV1().Deployments(c.namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return WarmPoolStatus{}, notFoundError(name)
	}
	if err != nil {
		return WarmPoolStatus{}, fmt.Errorf("sandbox: get placeholders %q: %w", name, err)
	}
	st := WarmPoolStatus{Name: name, Ready: int(d.Status.ReadyReplicas)}
	if d.Spec.Replicas != nil {
		st.Desired = int(*d.Spec.Replicas)
	}
	pods, err := c.placeholderPods(ctx, name)
	if err != nil {
		return WarmPoolStatus{}, err
	}
	for _, p := range pods {
		image := ""
		if container := boxContainer(&p.Spec); container != nil {
			image = container.Image
		}
		st.Pods = append(st.Pods, WarmPoolPod{Name: p.Name, Phase: string(p.Status.Phase), Node: p.Spec.NodeName, Image: image, ShapeMatchesDesired: true})
	}
	st.Healthy = st.Ready >= st.Desired
	return st, nil
}

// Placeholders names the placeholder Deployments.
func (c *Client) Placeholders(ctx context.Context) ([]string, error) {
	list, err := c.kubeClient.AppsV1().Deployments(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.WarmPoolLabelKey})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list placeholders: %w", err)
	}
	var out []string
	for _, d := range list.Items {
		out = append(out, d.Name)
	}
	slices.Sort(out)
	return out, nil
}

// placeholderPods lists the Pods of a pool: those of a ReplicaSet of the
// placeholder Deployment.
func (c *Client) placeholderPods(ctx context.Context, pool string) ([]corev1.Pod, error) {
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.WarmPoolLabelKey + "=" + pool})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list placeholders of %q: %w", pool, err)
	}
	return slices.DeleteFunc(pods.Items, func(p corev1.Pod) bool {
		return !slices.ContainsFunc(p.OwnerReferences, func(r metav1.OwnerReference) bool { return r.Kind == "ReplicaSet" })
	}), nil
}

// RunscFacts is what the runsc profile of a site needs from its cluster.
type RunscFacts struct {
	RuntimeClass  bool
	StorageClass  bool
	SnapshotClass bool
	// Versions counts the ready nodes by the runsc version that their label reports.
	Versions map[string]int
}

// RunscParity reads the RuntimeClass, the fleet storage class and the extra
// storage classes, the golden VolumeSnapshotClass (none named passes) and the
// runsc version of the nodes that the installer marked ready.
func (c *Client) RunscParity(ctx context.Context, snapshotClass string, storageClasses ...string) (RunscFacts, error) {
	var f RunscFacts
	rc, err := c.kubeClient.NodeV1().RuntimeClasses().Get(ctx, RunscRuntimeClass, metav1.GetOptions{})
	switch {
	case err == nil:
		f.RuntimeClass = rc.Handler == RunscRuntimeClass
		if rc.Scheduling != nil {
			_, readySelector := rc.Scheduling.NodeSelector[c.labels.RunscReadyLabel]
			f.RuntimeClass = f.RuntimeClass && !readySelector
			startup := corev1.Taint{Key: "startup-taint.cluster-autoscaler.kubernetes.io/runsc-not-ready", Value: "true", Effect: corev1.TaintEffectNoSchedule}
			for _, tol := range rc.Scheduling.Tolerations {
				if tol.ToleratesTaint(klog.FromContext(ctx), &startup, true) {
					f.RuntimeClass = false
				}
			}
		}
	case !apierrors.IsNotFound(err):
		return f, fmt.Errorf("sandbox: get runtime class %q: %w", RunscRuntimeClass, err)
	}
	class := c.diskStorageClass("")
	if class == "" {
		class = defaultDiskStorageClass
	}
	f.StorageClass = true
	for _, name := range append([]string{class}, storageClasses...) {
		if name == "" {
			continue
		}
		_, err := c.kubeClient.StorageV1().StorageClasses().Get(ctx, name, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			f.StorageClass = false
		case err != nil:
			return f, fmt.Errorf("sandbox: get storage class %q: %w", name, err)
		}
	}
	f.SnapshotClass = snapshotClass == ""
	if !f.SnapshotClass {
		_, err = c.dynamicClient.Resource(volumeSnapshotClassGVR).Get(ctx, snapshotClass, metav1.GetOptions{})
		switch {
		case err == nil:
			f.SnapshotClass = true
		case !apierrors.IsNotFound(err):
			return f, fmt.Errorf("sandbox: get volume snapshot class %q: %w", snapshotClass, err)
		}
	}
	nodes, err := c.kubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{LabelSelector: c.labels.RunscReadyLabel + "=true"})
	if err != nil {
		return f, fmt.Errorf("sandbox: list runsc nodes: %w", err)
	}
	f.Versions = map[string]int{}
	for _, n := range nodes.Items {
		f.Versions[n.Labels[c.labels.RunscVersionLabel]]++
	}
	return f, nil
}
