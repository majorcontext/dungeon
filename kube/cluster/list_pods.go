package cluster

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/majorcontext/dungeon/sandbox"
)

// ListPods lists the pods of the namespace that selector matches, with phase, creation time and the
// scheduling condition, in one call. An empty selector matches every pod.
func (c *Client) ListPods(ctx context.Context, selector string) ([]sandbox.PodState, error) {
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list pods: %w", err)
	}
	out := make([]sandbox.PodState, 0, len(pods.Items))
	for _, p := range pods.Items {
		st := sandbox.PodState{Name: p.Name, Labels: p.Labels, Phase: string(p.Status.Phase), Created: p.CreationTimestamp.Time}
		for _, cond := range p.Status.Conditions {
			if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse {
				st.Unschedulable, st.Reason, st.Message = cond.Reason == corev1.PodReasonUnschedulable, cond.Reason, cond.Message
			}
		}
		out = append(out, st)
	}
	return out, nil
}
