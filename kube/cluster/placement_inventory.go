package cluster

import (
	"context"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/majorcontext/dungeon/sandbox/vocab"
)

func shapeFits(shape vocab.Shape, pod *corev1.Pod) bool {
	container := boxContainer(&pod.Spec)
	return container != nil && container.Resources.Requests.Cpu().MilliValue() >= int64(shape.CPUMillis) && container.Resources.Requests.Memory().Value() >= int64(shape.MemoryMiB)*1024*1024 &&
		container.Resources.Requests.StorageEphemeral().Value() >= int64(shape.EphemeralStorageMiB)*1024*1024
}

// goldenPoolClass is the size class that the name of a golden pool ends in.
func goldenPoolClass(pool string) (vocab.SizeClass, bool) {
	for class := range vocab.ShapeByClass {
		if strings.HasSuffix(pool, "-"+string(class)) {
			return class, true
		}
	}
	return "", false
}

func (c *Client) goldenPlacementShapeMatches(pool string, pod *corev1.Pod) bool {
	class, ok := goldenPoolClass(pool)
	return ok && shapeFits(c.ClassShape(class), pod)
}

func (c *Client) RunscGoldenPlacementReady(ctx context.Context, pool string, placement NodePlacement) (int, error) {
	class, _ := goldenPoolClass(pool)
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.GoldenPoolLabelKey + "=" + pool + ",!" + c.labels.BoxIDLabel})
	if err != nil {
		return 0, err
	}
	count := 0
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning || !podReady(pod) || !c.goldenPlacementShapeMatches(pool, pod) || pod.Labels[c.labels.AdoptedLabel] != "" {
			continue
		}
		pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if pvc.Status.Phase != corev1.ClaimBound || pvc.DeletionTimestamp != nil || pvc.Labels[c.labels.BoxIDLabel] != "" || pvc.Labels[c.labels.AdoptedLabel] != "" || pvc.Labels[c.labels.GoldenPoolLabelKey] != pod.Labels[c.labels.GoldenPoolLabelKey] {
			continue
		}
		node, err := c.kubeClient.CoreV1().Nodes().Get(ctx, pod.Spec.NodeName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if node.Labels[c.labels.RunscReadyLabel] == "true" && node.Labels[archNodeSelectorKey] == "arm64" && c.matchesNode(placement, class, node.Labels) {
			count++
		}
	}
	return count, nil
}

func (c *Client) WarmPlacementReady(ctx context.Context, pool string, placement NodePlacement) (map[string]int, error) {
	pods, err := c.placeholderPods(ctx, pool)
	if err != nil {
		return nil, err
	}
	counts := map[string]int{}
	var shape vocab.Shape
	var podClass vocab.SizeClass
	matched := false
	for class := range vocab.ShapeByClass {
		if c.naming.WarmPoolName(class) == pool {
			shape, matched, podClass = c.ClassShape(class), true, class
			break
		}
	}
	if !matched {
		return counts, nil
	}
	for i := range pods {
		pod := &pods[i]
		if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning || !podReady(pod) || pod.Labels[c.labels.BoxIDLabel] != "" || pod.Labels[c.labels.AdoptedLabel] != "" {
			continue
		}
		if !shapeFits(shape, pod) {
			continue
		}
		node, err := c.kubeClient.CoreV1().Nodes().Get(ctx, pod.Spec.NodeName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if node.Labels[c.labels.RunscReadyLabel] != "true" {
			continue
		}
		matches := true
		for k, v := range c.nodeLabels(placement, podClass) {
			if k != archNodeSelectorKey && node.Labels[k] != v {
				matches = false
				break
			}
		}
		if !matches {
			continue
		}
		free, err := c.warmDiskUnclaimed(ctx, pod)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if free {
			counts[node.Labels[archNodeSelectorKey]]++
		}
	}
	return counts, nil
}
