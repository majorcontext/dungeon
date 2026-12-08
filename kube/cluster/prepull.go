package cluster

import (
	"context"
	"crypto/sha256"
	"fmt"
	"reflect"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	typedappsv1 "k8s.io/client-go/kubernetes/typed/apps/v1"
)

// A pre-pull DaemonSet per digest warms the node image cache so a repo_image
// spawn skips the cold pull. The pull runs in an init container, because a
// main container that exits 0 restarts forever under a DaemonSet. The init
// container runs a foreign image, so it runs in gVisor with all capabilities
// dropped. spec.PriorityClassName must rank at or below the warm pool class, so
// a real box always preempts a pre-pull pod. An image with no shell fails the
// init container and never reaches Ready; the image is cached either way.
const (
	prepullOwnerLabelValue = "true"

	prepullInitContainerName        = "pull"
	prepullPlaceholderContainerName = "placeholder"

	// A fixed digest-pinned pause image: the main container only stays Running.
	prepullPlaceholderImage = "registry.k8s.io/pause@sha256:7031c1b283388d2c2e09b57badb803c05ebed362dc88d84b480cc47f72a21097"

	// MaxPrepullTargets bounds Targets; EnsurePrepull rejects more before any
	// cluster call.
	MaxPrepullTargets = 10
)

// prepullObjectName hashes the digest: a raw ref is not a valid object name,
// and a truncated ref could collide.
func (k LabelKeys) prepullObjectName(digest string) string {
	sum := sha256.Sum256([]byte(digest))
	return fmt.Sprintf("%s%x", k.PrepullNamePrefix, sum)
}

// prepullSecurityContext omits RunAsNonRoot: the pull-only container must
// accept foreign images whose USER is root.
func prepullSecurityContext() *corev1.SecurityContext {
	return &corev1.SecurityContext{
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
		AllowPrivilegeEscalation: boolPtr(false),
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}
}

// buildPrepullDaemonSet pulls in an init container: kubelet caches the image
// on pull, and a main container that exits 0 restarts forever under a
// DaemonSet. The placement selector must match real sandboxes, or Autopilot
// provisions and warms unrelated nodes. Autopilot injects the arch and compute
// class tolerations, so only the gVisor toleration is set here.
func (k LabelKeys) buildPrepullDaemonSet(namespace string, target PrepullTarget, priorityClassName string) *appsv1.DaemonSet {
	name := k.prepullObjectName(target.Digest)

	// Small fixed requests: this pod must not compete with a real box or a
	// warm-pool placeholder for capacity.
	pullResources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("10m"),
			corev1.ResourceMemory: resource.MustParse("32Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("10m"),
			corev1.ResourceMemory: resource.MustParse("32Mi"),
		},
	}
	placeholderResources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("5m"),
			corev1.ResourceMemory: resource.MustParse("8Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("5m"),
			corev1.ResourceMemory: resource.MustParse("8Mi"),
		},
	}

	labels := map[string]string{k.PrepullOwnerLabelKey: prepullOwnerLabelValue}
	annotations := map[string]string{
		k.PrepullDigestAnnotationKey: target.Digest,
		k.PrepullRepoAnnotationKey:   target.Repo,
	}

	podSpec := corev1.PodSpec{
		AutomountServiceAccountToken: boolPtr(false),
		PriorityClassName:            priorityClassName,
		RestartPolicy:                corev1.RestartPolicyAlways, // required for a DaemonSet pod template
		InitContainers: []corev1.Container{
			{
				Name:            prepullInitContainerName,
				Image:           target.Digest,
				Command:         []string{"/bin/sh", "-c", "exit 0"},
				Resources:       pullResources,
				SecurityContext: prepullSecurityContext(),
			},
		},
		Containers: []corev1.Container{
			{
				Name:            prepullPlaceholderContainerName,
				Image:           prepullPlaceholderImage,
				Resources:       placeholderResources,
				SecurityContext: prepullSecurityContext(),
			},
		},
	}

	return &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   namespace,
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: appsv1.DaemonSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: annotations},
				Spec:       podSpec,
			},
		},
	}
}

// EnsurePrepull reconciles the owned DaemonSets to spec.Targets: it prunes every
// owned DaemonSet whose digest is absent from spec.Targets. It rejects more than
// MaxPrepullTargets before touching the cluster.
func (c *Client) EnsurePrepull(ctx context.Context, spec PrepullSpec) (PrepullReconcileResult, error) {
	if len(spec.Targets) > MaxPrepullTargets {
		return PrepullReconcileResult{}, fmt.Errorf("sandbox: %d prepull targets exceeds MaxPrepullTargets (%d)", len(spec.Targets), MaxPrepullTargets)
	}

	// spec.Placement wins; the fleet placement is only the fallback.
	placement := resolvePlacement(spec.Placement, c.Placement)

	// One DaemonSet per digest, because two repos can resolve to one digest. The
	// first target's Repo wins the annotation.
	desired := map[string]PrepullTarget{} // digest -> target
	for _, t := range spec.Targets {
		if _, ok := desired[t.Digest]; !ok {
			desired[t.Digest] = t
		}
	}

	dsClient := c.kubeClient.AppsV1().DaemonSets(c.namespace)
	result := PrepullReconcileResult{}

	desiredNames := map[string]bool{}
	for _, target := range desired {
		name := c.labels.prepullObjectName(target.Digest)
		desiredNames[name] = true
		want := c.labels.buildPrepullDaemonSet(c.namespace, target, spec.PriorityClassName)
		c.applyAnyRunscPool(&want.Spec.Template.Spec, placement.Arch())
		if c.RunscProfile() {
			want.Spec.Template.Spec.Tolerations = append([]corev1.Toleration{
				{Key: c.labels.RunscTaintKey, Operator: corev1.TolerationOpEqual, Value: "true", Effect: corev1.TaintEffectNoSchedule},
				{Key: archNodeSelectorKey, Operator: corev1.TolerationOpEqual, Value: placement.Arch(), Effect: corev1.TaintEffectNoSchedule},
			}, c.runscComputeClassTolerations()...)
			c.addRunscPrepullPools(&want.Spec.Template.Spec, placement.Arch())
		}

		if err := createOrUpdateDaemonSet(ctx, dsClient, want); err != nil {
			result.Errors++
			if apierrors.IsForbidden(err) {
				result.Forbidden = true
			}
			continue
		}
		result.Ensured++
	}

	// Select by owner label, never by name prefix.
	live, err := dsClient.List(ctx, metav1.ListOptions{
		LabelSelector: c.labels.PrepullOwnerLabelKey + "=" + prepullOwnerLabelValue,
	})
	if err != nil {
		if apierrors.IsForbidden(err) {
			result.Forbidden = true
		}
		return result, fmt.Errorf("sandbox: list prepull daemonsets: %w", err)
	}
	for i := range live.Items {
		name := live.Items[i].Name
		if desiredNames[name] {
			continue
		}
		if err := dsClient.Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			result.Errors++
			if apierrors.IsForbidden(err) {
				result.Forbidden = true
			}
			continue
		}
		result.Pruned++
	}

	return result, nil
}

// createOrUpdateDaemonSet skips the Update when nothing changed, so a steady
// reconcile tick writes nothing.
func createOrUpdateDaemonSet(ctx context.Context, dsClient typedappsv1.DaemonSetInterface, want *appsv1.DaemonSet) error {
	if _, err := dsClient.Create(ctx, want, metav1.CreateOptions{}); err == nil {
		return nil
	} else if !apierrors.IsAlreadyExists(err) {
		return err
	}

	existing, err := dsClient.Get(ctx, want.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if daemonSetUnchanged(existing, want) {
		return nil
	}
	want.ResourceVersion = existing.ResourceVersion
	_, err = dsClient.Update(ctx, want, metav1.UpdateOptions{})
	return err
}

// daemonSetUnchanged ignores server-managed metadata that always differs.
func daemonSetUnchanged(existing, want *appsv1.DaemonSet) bool {
	return reflect.DeepEqual(existing.Labels, want.Labels) &&
		reflect.DeepEqual(existing.Annotations, want.Annotations) &&
		reflect.DeepEqual(existing.Spec, want.Spec)
}
