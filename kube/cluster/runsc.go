package cluster

import (
	"slices"

	corev1 "k8s.io/api/core/v1"

	"go.majorcontext.com/dungeon/sandbox/vocab"
)

// RunscRuntimeClass is the RuntimeClass of a runsc-profile Pod.
const RunscRuntimeClass = "runsc"

// ComputeClassLabel is the node label and taint key of a GKE ComputeClass. A pool label
// map that sets it selects the nodes of that class, and its Pods tolerate the class taint.
const ComputeClassLabel = "cloud.google.com/compute-class"

// RunscProfile reports the runsc profile: the plain profile under self-managed runsc,
// on the nodes of RunscNodeLabels.
func (c *Client) RunscProfile() bool { return c.Plain && c.Runsc }

// plainRuntime is the runtime class and the node labels of a plain-profile Pod.
// The zero value runs the node default runtime on any node of the architecture.
type plainRuntime struct {
	class      string
	nodeLabels map[string]string
}

func (c *Client) plainRuntime() plainRuntime { return c.plainRuntimeOf("") }

// plainRuntimeOf is the plainRuntime of a Pod of class: a small Pod of a site with
// RunscSmallNodeLabels selects the node pool of small sandboxes.
func (c *Client) plainRuntimeOf(class vocab.SizeClass) plainRuntime {
	if !c.RunscProfile() {
		return plainRuntime{}
	}
	return plainRuntime{class: RunscRuntimeClass, nodeLabels: c.runscNodeLabelsOf(class)}
}

func (c *Client) runscNodeLabelsOf(class vocab.SizeClass) map[string]string {
	if class == vocab.SizeClassSmall && len(c.RunscSmallNodeLabels) > 0 {
		return c.RunscSmallNodeLabels
	}
	return c.RunscNodeLabels
}

// ClassShape is the pod shape of class on this site: the runsc shape under a runsc
// profile with a small-box pool, the fleet shape otherwise.
func (c *Client) ClassShape(class vocab.SizeClass) vocab.Shape {
	if c.RunscProfile() && len(c.RunscSmallNodeLabels) > 0 {
		if shape, ok := vocab.RunscShapeByClass[class]; ok {
			return shape
		}
	}
	return vocab.ShapeByClass[class]
}

func (r plainRuntime) apply(ps *corev1.PodSpec, arch string) {
	ps.NodeSelector = mergeStrings(r.nodeLabels, map[string]string{archNodeSelectorKey: arch})
	ps.Tolerations = computeClassTolerations(r.nodeLabels)
	ps.RuntimeClassName = nil
	if r.class != "" {
		ps.RuntimeClassName = stringPtr(r.class)
	}
}

// applyAnyRunscPool selects the nodes of every runsc pool of the site for a Pod that
// every pool can run, or only the small pool when the pools are of two ComputeClasses.
func (c *Client) applyAnyRunscPool(ps *corev1.PodSpec, arch string) {
	if namesSeveralClasses(c.RunscNodeLabels, c.RunscSmallNodeLabels) {
		c.plainRuntimeOf(vocab.SizeClassSmall).apply(ps, arch)
		return
	}
	c.plainRuntime().apply(ps, arch)
	if len(c.RunscSmallNodeLabels) == 0 {
		return
	}
	ps.NodeSelector = nil
	ps.Tolerations = c.runscComputeClassTolerations()
	var terms []corev1.NodeSelectorTerm
	for _, labels := range []map[string]string{c.RunscNodeLabels, c.RunscSmallNodeLabels} {
		terms = append(terms, runscSelectorTerm(labels, arch))
	}
	ps.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: terms},
	}}
}

func runscSelectorTerm(labels map[string]string, arch string) corev1.NodeSelectorTerm {
	selector := mergeStrings(labels, map[string]string{archNodeSelectorKey: arch})
	var exprs []corev1.NodeSelectorRequirement
	for _, k := range sortedKeys(selector) {
		exprs = append(exprs, corev1.NodeSelectorRequirement{Key: k, Operator: corev1.NodeSelectorOpIn, Values: []string{selector[k]}})
	}
	return corev1.NodeSelectorTerm{MatchExpressions: exprs}
}

// namesSeveralClasses reports label sets of more than one ComputeClass. GKE refuses a
// Pod whose node selector or affinity names two.
func namesSeveralClasses(labelSets ...map[string]string) bool {
	return len(computeClassTolerations(labelSets...)) > 1
}

func (c *Client) addRunscPrepullPools(ps *corev1.PodSpec, arch string) {
	sets := append([]map[string]string{c.RunscNodeLabels, c.RunscSmallNodeLabels}, c.RunscPrepullNodeLabels...)
	if namesSeveralClasses(sets...) {
		ps.Affinity = nil
		ps.NodeSelector = map[string]string{c.labels.RunscReadyLabel: "true", archNodeSelectorKey: arch}
		ps.Tolerations = append(ps.Tolerations, missingTolerations(ps.Tolerations, computeClassTolerations(sets...))...)
		return
	}
	if len(c.RunscPrepullNodeLabels) == 0 {
		return
	}
	var terms []corev1.NodeSelectorTerm
	if ps.Affinity != nil && ps.Affinity.NodeAffinity != nil && ps.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
		terms = ps.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	} else {
		terms = []corev1.NodeSelectorTerm{runscSelectorTerm(c.RunscNodeLabels, arch)}
	}
	for _, labels := range c.RunscPrepullNodeLabels {
		terms = append(terms, runscSelectorTerm(labels, arch))
	}
	ps.NodeSelector = nil
	ps.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: terms},
	}}
	ps.Tolerations = append(ps.Tolerations, missingTolerations(ps.Tolerations, computeClassTolerations(c.RunscPrepullNodeLabels...))...)
}

func missingTolerations(have, want []corev1.Toleration) []corev1.Toleration {
	var out []corev1.Toleration
	for _, t := range want {
		if !slices.Contains(have, t) {
			out = append(out, t)
		}
	}
	return out
}

func computeClassTolerations(labelSets ...map[string]string) []corev1.Toleration {
	var out []corev1.Toleration
	seen := map[string]bool{}
	for _, labels := range labelSets {
		class := labels[ComputeClassLabel]
		if class == "" || seen[class] {
			continue
		}
		seen[class] = true
		out = append(out, corev1.Toleration{Key: ComputeClassLabel, Operator: corev1.TolerationOpEqual, Value: class, Effect: corev1.TaintEffectNoSchedule})
	}
	return out
}

func (c *Client) runscComputeClassTolerations() []corev1.Toleration {
	return computeClassTolerations(c.RunscNodeLabels, c.RunscSmallNodeLabels)
}

func replaceComputeClassTolerations(current, want []corev1.Toleration) []corev1.Toleration {
	var kept []corev1.Toleration
	for _, t := range current {
		if t.Key != ComputeClassLabel {
			kept = append(kept, t)
		}
	}
	if len(kept) == len(current) && len(want) == 0 {
		return current
	}
	return append(kept, want...)
}
