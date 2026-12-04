package cluster

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// PodIP returns a box's sandbox pod's primary IP address.
func (c *Client) PodIP(ctx context.Context, name string) (string, error) {
	pod, err := c.getPlainPod(ctx, name)
	if err != nil {
		return "", err
	}
	if pod.Status.PodIP == "" {
		return "", fmt.Errorf("sandbox: %q pod has no IP yet", name)
	}
	return pod.Status.PodIP, nil
}

// ResolveServiceClusterIP returns the cluster IP of the named Service.
func (c *Client) ResolveServiceClusterIP(ctx context.Context, namespace, name string) (string, error) {
	svc, err := c.kubeClient.CoreV1().Services(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("sandbox: resolve service %s/%s cluster IP: %w", namespace, name, err)
	}
	if svc.Spec.ClusterIP == "" || svc.Spec.ClusterIP == corev1.ClusterIPNone {
		return "", fmt.Errorf("sandbox: service %s/%s has no ClusterIP", namespace, name)
	}
	return svc.Spec.ClusterIP, nil
}

// podReady is true when the PodReady condition is True.
func podReady(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}
