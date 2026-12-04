package cluster

import (
	corev1 "k8s.io/api/core/v1"
)

// podPinnedToNode reports a required node affinity on the node name.
func podPinnedToNode(pod *corev1.Pod) bool {
	if pod.Spec.Affinity == nil || pod.Spec.Affinity.NodeAffinity == nil {
		return false
	}
	req := pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	if req == nil {
		return false
	}
	for _, term := range req.NodeSelectorTerms {
		for _, f := range term.MatchFields {
			if f.Key == "metadata.name" {
				return true
			}
		}
	}
	return false
}
