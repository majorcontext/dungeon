package cluster

import (
	"context"
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// PodMemoryUsageBytes returns ok=false with a nil error when no reading exists:
// no pod yet, or metrics-server has not scraped the pod. It never reports an
// unreadable state as zero.
func (c *Client) PodMemoryUsageBytes(ctx context.Context, name string) (usedBytes int64, ok bool, err error) {
	pod, err := c.getPlainPod(ctx, name)
	if errors.Is(err, ErrNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}

	client := c.dynamicClient.Resource(podMetricsGVR).Namespace(c.namespace)
	obj, err := client.Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("sandbox: get pod metrics %q: %w", pod.Name, err)
	}

	containers, found, err := unstructured.NestedSlice(obj.Object, "containers")
	if err != nil || !found {
		return 0, false, nil
	}

	var total int64
	var sawUsage bool
	for _, entry := range containers {
		container, ok := entry.(map[string]interface{})
		if !ok {
			continue
		}
		usage, found, _ := unstructured.NestedMap(container, "usage")
		if !found {
			continue
		}
		memStr, found, _ := unstructured.NestedString(usage, "memory")
		if !found {
			continue
		}
		qty, err := resource.ParseQuantity(memStr)
		if err != nil {
			continue
		}
		total += qty.Value()
		sawUsage = true
	}
	if !sawUsage {
		return 0, false, nil
	}
	return total, true, nil
}
