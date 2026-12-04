package cluster

import (
	corev1 "k8s.io/api/core/v1"

	"github.com/majorcontext/dungeon/sandbox/vocab"
)

// RunscRuntimeClass is the RuntimeClass of a runsc-profile Pod.
const RunscRuntimeClass = "runsc"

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
	ps.Tolerations = nil
	ps.RuntimeClassName = nil
	if r.class != "" {
		ps.RuntimeClassName = stringPtr(r.class)
	}
}

// applyAnyRunscPool selects the nodes of every runsc pool of the site: a Pod that
// every pool can run, such as a pre-pull DaemonSet or a task Job.
func (c *Client) applyAnyRunscPool(ps *corev1.PodSpec, arch string) {
	c.plainRuntime().apply(ps, arch)
	if len(c.RunscSmallNodeLabels) == 0 {
		return
	}
	ps.NodeSelector = nil
	var terms []corev1.NodeSelectorTerm
	for _, labels := range []map[string]string{c.RunscNodeLabels, c.RunscSmallNodeLabels} {
		selector := mergeStrings(labels, map[string]string{archNodeSelectorKey: arch})
		var exprs []corev1.NodeSelectorRequirement
		for _, k := range sortedKeys(selector) {
			exprs = append(exprs, corev1.NodeSelectorRequirement{Key: k, Operator: corev1.NodeSelectorOpIn, Values: []string{selector[k]}})
		}
		terms = append(terms, corev1.NodeSelectorTerm{MatchExpressions: exprs})
	}
	ps.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: terms},
	}}
}
