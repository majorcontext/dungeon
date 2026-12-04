package cluster

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

func newPodMetricsObject(podName string, containerUsageMemory map[string]string) *unstructured.Unstructured {
	var containers []interface{}
	for name, mem := range containerUsageMemory {
		containers = append(containers, map[string]interface{}{
			"name": name,
			"usage": map[string]interface{}{
				"memory": mem,
			},
		})
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": podMetricsGVR.GroupVersion().String(),
		"kind":       "PodMetrics",
		"metadata": map[string]interface{}{
			"name":      podName,
			"namespace": testNamespace,
		},
		"containers": containers,
	}}
}

func TestPodMemoryUsageBytes(t *testing.T) {
	const boxName = "box1"
	const uid = "uid-1"

	t.Run("reading available sums every container", func(t *testing.T) {
		kubeObjs := []runtime.Object{newPodObject("box1", uid, corev1.PodRunning, "10.0.0.5")}
		c, dyn, _ := newTestClient(t, nil, kubeObjs)
		if err := dyn.Tracker().Create(podMetricsGVR, newPodMetricsObject("box1", map[string]string{
			sandboxContainerName: "4345087692", // ~4145Mi, matches a live kubectl top pod reading
		}), testNamespace); err != nil {
			t.Fatalf("seed pod metrics: %v", err)
		}

		used, ok, err := c.PodMemoryUsageBytes(context.Background(), boxName)
		if err != nil {
			t.Fatalf("PodMemoryUsageBytes: err = %v, want nil", err)
		}
		if !ok {
			t.Fatalf("PodMemoryUsageBytes: ok = false, want true")
		}
		if used != 4345087692 {
			t.Errorf("PodMemoryUsageBytes: used = %d, want 4345087692", used)
		}
	})

	t.Run("no pod yet degrades to unknown, not an error", func(t *testing.T) {
		c, _, _ := newTestClient(t, nil, nil)

		used, ok, err := c.PodMemoryUsageBytes(context.Background(), boxName)
		if err != nil {
			t.Fatalf("PodMemoryUsageBytes: err = %v, want nil", err)
		}
		if ok {
			t.Fatalf("PodMemoryUsageBytes: ok = true, want false (no pod yet)")
		}
		if used != 0 {
			t.Errorf("PodMemoryUsageBytes: used = %d, want 0", used)
		}
	})

	t.Run("metrics-server has not scraped this pod yet (NotFound) degrades to unknown", func(t *testing.T) {
		kubeObjs := []runtime.Object{newPodObject("box1", uid, corev1.PodRunning, "10.0.0.5")}
		c, _, _ := newTestClient(t, nil, kubeObjs)

		used, ok, err := c.PodMemoryUsageBytes(context.Background(), boxName)
		if err != nil {
			t.Fatalf("PodMemoryUsageBytes: err = %v, want nil", err)
		}
		if ok {
			t.Fatalf("PodMemoryUsageBytes: ok = true, want false (no metrics yet)")
		}
		if used != 0 {
			t.Errorf("PodMemoryUsageBytes: used = %d, want 0", used)
		}
	})

	t.Run("a hard API error degrades to unknown, never a false reading", func(t *testing.T) {
		kubeObjs := []runtime.Object{newPodObject("box1", uid, corev1.PodRunning, "10.0.0.5")}
		c, dyn, _ := newTestClient(t, nil, kubeObjs)
		if err := dyn.Tracker().Create(podMetricsGVR, newPodMetricsObject("box1", map[string]string{
			sandboxContainerName: "1Gi",
		}), testNamespace); err != nil {
			t.Fatalf("seed pod metrics: %v", err)
		}
		dyn.PrependReactor("get", "pods", func(ktesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("simulated apiserver error")
		})

		used, ok, err := c.PodMemoryUsageBytes(context.Background(), boxName)
		if err == nil {
			t.Fatalf("PodMemoryUsageBytes: err = nil, want non-nil")
		}
		if ok {
			t.Fatalf("PodMemoryUsageBytes: ok = true, want false")
		}
		if used != 0 {
			t.Errorf("PodMemoryUsageBytes: used = %d, want 0", used)
		}
	})
}
