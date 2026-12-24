package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"

	"go.majorcontext.com/dungeon/sandbox"
)

const (
	gatekeeperCompanionTemplateKey = "pod-template.yaml"

	// gatekeeperTokenEnvName is rewritten from a plain value to a secretKeyRef against
	// the box's gk-<id> Secret.
	gatekeeperTokenEnvName   = "GATEKEEPER_PROXY_AUTH_TOKEN"
	gatekeeperTokenSecretKey = "token"

	// gatekeeperInstanceLabel is stripped so no release-scoped chart selector matches
	// a companion pod.
	gatekeeperInstanceLabel = "app.kubernetes.io/instance"

	gatekeeperCompanionReplicas = 2
)

var gatekeeperModePoll = time.Second

var errGatekeeperTemplateAbsent = errors.New("sandbox: gatekeeper companion template not found")

// ErrRestrictedUnavailable is sandbox.ErrRestrictedUnavailable, so a caller of either driver matches one error.
var ErrRestrictedUnavailable = sandbox.ErrRestrictedUnavailable

func (c *Client) companionTemplateFor(ctx context.Context, template sandbox.CompanionTemplate) (corev1.PodTemplateSpec, error) {
	if template.Restricted() {
		return c.gatekeeperCompanionTemplate(ctx, c.Deployment.RestrictedCompanions[string(template)])
	}
	switch template {
	case sandbox.CompanionCacheOnly:
		return c.gatekeeperCompanionTemplate(ctx, c.Deployment.CacheOnlyCompanionConfigMap)
	case sandbox.CompanionMLDSA:
		tmpl, err := c.gatekeeperCompanionTemplate(ctx, c.Deployment.MLDSACompanionConfigMap)
		if !errors.Is(err, errGatekeeperTemplateAbsent) && !apierrors.IsForbidden(err) {
			return tmpl, err
		}
	}
	return c.gatekeeperCompanionTemplate(ctx, c.Deployment.CompanionConfigMap)
}

func (c *Client) gatekeeperCompanionTemplate(ctx context.Context, configMap string) (corev1.PodTemplateSpec, error) {
	cm, err := c.kubeClient.CoreV1().ConfigMaps(c.Deployment.Gatekeeper.Namespace).Get(ctx, configMap, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return corev1.PodTemplateSpec{}, errGatekeeperTemplateAbsent
		}
		return corev1.PodTemplateSpec{}, fmt.Errorf("sandbox: get gatekeeper companion template: %w", err)
	}
	raw, ok := cm.Data[gatekeeperCompanionTemplateKey]
	if !ok {
		return corev1.PodTemplateSpec{}, errGatekeeperTemplateAbsent
	}
	var tmpl corev1.PodTemplateSpec
	if err := yaml.Unmarshal([]byte(raw), &tmpl); err != nil {
		return corev1.PodTemplateSpec{}, fmt.Errorf("sandbox: unmarshal gatekeeper companion template: %w", err)
	}
	config := cm.Data[gatekeeperCompanionConfigKey]
	if config == "" {
		return corev1.PodTemplateSpec{}, fmt.Errorf("sandbox: gatekeeper companion ConfigMap has no %q config to freeze", gatekeeperCompanionConfigKey)
	}
	if !c.labels.freezeGatekeeperConfig(&tmpl, config) {
		return corev1.PodTemplateSpec{}, fmt.Errorf("sandbox: gatekeeper companion template has no single-item %q ConfigMap volume to freeze its config into", gatekeeperConfigVolumeName)
	}
	return tmpl, nil
}

// gatekeeperSelector never widens beyond these two keys, unlike the template's
// possibly broader pod labels.
func (k LabelKeys) gatekeeperSelector(podLabels map[string]string, boxID string) map[string]string {
	sel := map[string]string{k.BoxIDLabel: boxID}
	maps.Copy(sel, podLabels)
	return sel
}

// gatekeeperPodLabels forces every gatekeeperSelector key onto the pod, so the
// Deployment's selector matches even when the template omits or overrides one.
func (k LabelKeys) gatekeeperPodLabels(templateLabels, selectorLabels map[string]string, boxID string) map[string]string {
	labels := maps.Clone(templateLabels)
	if labels == nil {
		labels = map[string]string{}
	}
	delete(labels, gatekeeperInstanceLabel)
	maps.Copy(labels, k.gatekeeperSelector(selectorLabels, boxID))
	return labels
}

func rewriteGatekeeperTokenEnv(spec *corev1.PodSpec, secretName string) {
	for i := range spec.Containers {
		for j := range spec.Containers[i].Env {
			if spec.Containers[i].Env[j].Name != gatekeeperTokenEnvName {
				continue
			}
			spec.Containers[i].Env[j].Value = ""
			spec.Containers[i].Env[j].ValueFrom = &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: secretName},
					Key:                  gatekeeperTokenSecretKey,
				},
			}
		}
	}
}

func rewriteGatekeeperEnv(spec *corev1.PodSpec, env map[string]string) {
	for i := range spec.Containers {
		for j := range spec.Containers[i].Env {
			if v, ok := env[spec.Containers[i].Env[j].Name]; ok {
				spec.Containers[i].Env[j].Value, spec.Containers[i].Env[j].ValueFrom = "", nil
				if name, key, isRef := sandbox.ParseSecretRef(v); isRef {
					spec.Containers[i].Env[j].ValueFrom = &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: name}, Key: key}}
				} else {
					spec.Containers[i].Env[j].Value = v
				}
			}
		}
	}
}

func gatekeeperEnvPatch(name, v string) map[string]any {
	if secret, key, ok := sandbox.ParseSecretRef(v); ok {
		return map[string]any{"name": name, "value": nil, "valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": secret, "key": key}}}
	}
	return map[string]any{"name": name, "value": v, "valueFrom": nil}
}

func (c *Client) convergeGatekeeperEnv(ctx context.Context, name string, env map[string]string, spec corev1.PodSpec) error {
	var containers []map[string]any
	for _, ctr := range spec.Containers {
		var vars []map[string]any
		for _, e := range ctr.Env {
			if v, ok := env[e.Name]; ok {
				vars = append(vars, gatekeeperEnvPatch(e.Name, v))
			}
		}
		if len(vars) > 0 {
			containers = append(containers, map[string]any{"name": ctr.Name, "env": vars})
		}
	}
	if len(containers) == 0 {
		return nil
	}
	patch, err := json.Marshal(map[string]any{"spec": map[string]any{"template": map[string]any{"spec": map[string]any{"containers": containers}}}})
	if err != nil {
		return fmt.Errorf("sandbox: marshal gatekeeper env patch %q: %w", name, err)
	}
	if _, err := c.kubeClient.AppsV1().Deployments(c.Deployment.Gatekeeper.Namespace).Patch(ctx, name, types.StrategicMergePatchType, patch, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("sandbox: converge gatekeeper env %q: %w", name, err)
	}
	return nil
}

func gatekeeperServicePorts(containers []corev1.Container) []corev1.ServicePort {
	if len(containers) == 0 {
		return nil
	}
	ports := make([]corev1.ServicePort, 0, len(containers[0].Ports))
	for _, cp := range containers[0].Ports {
		ports = append(ports, corev1.ServicePort{
			Name:       cp.Name,
			Protocol:   cp.Protocol,
			Port:       cp.ContainerPort,
			TargetPort: intstr.FromInt(int(cp.ContainerPort)),
		})
	}
	return ports
}

// EnsureGatekeeper creates or converges boxID's gatekeeper companion under claim f and
// returns its Service address. It does nothing without GatekeeperBoxTokenKey.
func (c *Client) EnsureGatekeeper(ctx context.Context, boxID string, env map[string]string, f sandbox.Fence) (string, error) {
	return c.EnsureGatekeeperTemplate(ctx, boxID, sandbox.CompanionDefault, env, f)
}

// EnsureGatekeeperTemplate is EnsureGatekeeper with the choice of the companion template: the cache rules only, the
// one that serves ML-DSA leaves, or a registered restricted mode. CompanionMLDSA falls back to the default template
// while the chart renders no ML-DSA one; a restricted mode never falls back.
func (c *Client) EnsureGatekeeperTemplate(ctx context.Context, boxID string, template sandbox.CompanionTemplate, env map[string]string, f sandbox.Fence) (string, error) {
	restricted := template.Restricted()
	if restricted {
		if err := c.restrictedAvailable(string(template)); err != nil {
			return "", err
		}
	}
	if len(c.GatekeeperBoxTokenKey) == 0 {
		return "", nil
	}

	name, err := c.companionName(boxID)
	if err != nil {
		return "", err
	}

	tmpl, err := c.companionTemplateFor(ctx, template)
	if err != nil {
		return "", err
	}

	token := c.gatekeeperBoxToken(c.GatekeeperBoxTokenKey, boxID)

	selector := c.labels.gatekeeperSelector(c.Deployment.Gatekeeper.Labels, boxID)
	podLabels := c.labels.gatekeeperPodLabels(tmpl.Labels, c.Deployment.Gatekeeper.Labels, boxID)
	delete(podLabels, c.labels.GatekeeperModeLabel)
	if restricted {
		podLabels[c.labels.GatekeeperModeLabel] = string(template)
	}
	rewriteGatekeeperTokenEnv(&tmpl.Spec, name)
	rewriteGatekeeperEnv(&tmpl.Spec, env)

	// ListGatekeepers discovers a companion by its Deployment alone, so every later
	// object must exist only once the Deployment exists. A later create failure then
	// still leaves the reaper a name to reclaim it under.
	dep, err := c.ensureGatekeeperOfMode(ctx, name, boxID, env, f, selector, podLabels, tmpl)
	if err != nil {
		return "", err
	}
	owner := gatekeeperOwnerReference(dep)

	var ip string
	var unowned atomic.Bool
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		owned, err := c.ensureGatekeeperPDB(gctx, name, boxID, selector, owner)
		if !owned {
			unowned.Store(true)
		}
		return err
	})
	g.Go(func() error {
		var owned bool
		var err error
		ip, owned, err = c.ensureGatekeeperService(gctx, name, selector, tmpl.Spec, owner)
		if !owned {
			unowned.Store(true)
		}
		return err
	})
	g.Go(func() error {
		owned, err := c.ensureGatekeeperSecret(gctx, boxID, name, token, owner)
		if !owned {
			unowned.Store(true)
		}
		return err
	})
	if c.CompanionIngressRules {
		g.Go(func() error {
			owned, err := c.ensureGatekeeperIngress(gctx, name, boxID, dep)
			if !owned {
				unowned.Store(true)
			}
			return err
		})
		if f.Token != "" {
			g.Go(func() error {
				return c.setEgressClient(gctx, name, boxID, dep, f, func() (string, error) { return c.adoptedEgressClient(gctx, boxID, f) })
			})
		}
	}
	if err := g.Wait(); err != nil {
		return "", c.dependentClaimError(ctx, name, boxID, dep, err)
	}
	if cur, err := c.findGatekeeperDeployment(ctx, name, boxID); err != nil {
		return "", err
	} else if cur == nil || cur.UID != dep.UID {
		return "", fmt.Errorf("%w: gatekeeper deployment %q was replaced while its dependents were claimed", sandbox.ErrFenced, name)
	}
	if marked := dep.Annotations[c.labels.GatekeeperDependentsOwnedAnnotation] == "true"; marked == unowned.Load() {
		c.markGatekeeperDependentsOwned(ctx, name, !unowned.Load())
	}

	return ip, nil
}

// ensureGatekeeperOfMode ensures the companion Deployment and returns it as
// claimed. A companion of another mode is never reused or rolled, even one that
// appears between the delete and the create: the delete and create run again,
// at most raiseDiskAttempts times.
func (c *Client) ensureGatekeeperOfMode(ctx context.Context, name, boxID string, env map[string]string, f sandbox.Fence, selector, podLabels map[string]string, tmpl corev1.PodTemplateSpec) (*appsv1.Deployment, error) {
	mode := podLabels[c.labels.GatekeeperModeLabel]
	for attempt := 1; ; attempt++ {
		var dep *appsv1.Deployment
		var err error
		if mode != "" || attempt > 1 {
			err = c.removeOtherModeGatekeeper(ctx, name, boxID, f, mode)
		}
		if err == nil {
			err = c.ensureGatekeeperDeployment(ctx, name, boxID, env, f, selector, podLabels, tmpl.Annotations, tmpl.Spec)
		}
		if err == nil {
			dep, err = c.claimedGatekeeperDeployment(ctx, name, boxID, f)
		}
		if err == nil && c.labels.otherMode(dep, mode) {
			err = fmt.Errorf("%w: deployment %q", errOtherModeGatekeeper, name)
		}
		if errors.Is(err, errOtherModeGatekeeper) && attempt < raiseDiskAttempts {
			continue
		}
		return dep, err
	}
}

// CheckCompanionOnly fails with ErrRestrictedUnavailable unless mode is registered in a valid Deployment, and with
// ErrCompanionOnlyUnenforced on a site that has not verified that egress policy covers the node.
func (c *Client) CheckCompanionOnly(mode string) error {
	if err := c.restrictedRegistered(mode); err != nil {
		return err
	}
	if !c.NodeEgressPolicyEnforced {
		return fmt.Errorf("%w: the site has not verified that egress policy covers the node", ErrCompanionOnlyUnenforced)
	}
	return nil
}

func (c *Client) restrictedRegistered(mode string) error {
	if err := c.Deployment.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrRestrictedUnavailable, err)
	}
	if _, ok := c.Deployment.RestrictedCompanions[mode]; !ok {
		return fmt.Errorf("%w: mode %q is not registered", ErrRestrictedUnavailable, mode)
	}
	return nil
}

func (c *Client) restrictedAvailable(mode string) error {
	if err := c.restrictedRegistered(mode); err != nil {
		return err
	}
	if len(c.GatekeeperBoxTokenKey) == 0 {
		return fmt.Errorf("%w: it runs no gatekeeper companions", ErrRestrictedUnavailable)
	}
	if !c.NodeEgressPolicyEnforced {
		return fmt.Errorf("%w: the site has not verified that egress policy covers the node", ErrRestrictedUnavailable)
	}
	return nil
}

var errOtherModeGatekeeper = errors.New("sandbox: the gatekeeper companion runs another mode")

// otherMode reports whether cur runs a mode other than mode; the default mode is "".
func (k LabelKeys) otherMode(cur *appsv1.Deployment, mode string) bool {
	return cur != nil && cur.Spec.Template.Labels[k.GatekeeperModeLabel] != mode
}

// removeOtherModeGatekeeper deletes the companion of the box when its pods run
// another mode, and returns once the Deployment and its pods are gone. A rolling
// update would keep pods of the old mode serving while new ones start.
func (c *Client) removeOtherModeGatekeeper(ctx context.Context, name, boxID string, f sandbox.Fence, mode string) error {
	deployments := c.kubeClient.AppsV1().Deployments(c.Deployment.Gatekeeper.Namespace)
	var removed types.UID
	for {
		cur, err := c.findGatekeeperDeployment(ctx, name, boxID)
		if err != nil {
			return err
		}
		if cur == nil {
			return c.deleteGatekeeperDependentsOf(ctx, name, removed)
		}
		removed = cur.UID
		if cur.DeletionTimestamp == nil {
			if cur.Spec.Template.Labels[c.labels.GatekeeperModeLabel] == mode {
				return nil
			}
			if err := c.labels.notLater("gatekeeper deployment", cur, f); err != nil {
				return err
			}
			foreground := metav1.DeletePropagationForeground
			err := deployments.Delete(ctx, name, metav1.DeleteOptions{PropagationPolicy: &foreground, Preconditions: &metav1.Preconditions{UID: &cur.UID, ResourceVersion: &cur.ResourceVersion}})
			if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
				return fmt.Errorf("sandbox: delete gatekeeper deployment %q of another mode: %w", name, err)
			}
			continue
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("sandbox: gatekeeper deployment %q of another mode is still going: %w", name, ctx.Err())
		case <-time.After(gatekeeperModePoll):
		}
	}
}

// deleteGatekeeperDependentsOf deletes the dependents that the removed Deployment
// owner owned, before garbage collection does, so the next create can own new ones.
func (c *Client) deleteGatekeeperDependentsOf(ctx context.Context, name string, owner types.UID) error {
	if owner == "" {
		return nil
	}
	ns := c.Deployment.Gatekeeper.Namespace
	owned := func(o metav1.Object) bool {
		return slices.ContainsFunc(o.GetOwnerReferences(), func(r metav1.OwnerReference) bool { return r.UID == owner })
	}
	dependents := map[string]func() error{
		"secret": func() error {
			o, err := c.kubeClient.CoreV1().Secrets(ns).Get(ctx, name, metav1.GetOptions{})
			if err != nil || !owned(o) {
				return err
			}
			return c.kubeClient.CoreV1().Secrets(ns).Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &o.UID}})
		},
		"service": func() error {
			o, err := c.kubeClient.CoreV1().Services(ns).Get(ctx, name, metav1.GetOptions{})
			if err != nil || !owned(o) {
				return err
			}
			return c.kubeClient.CoreV1().Services(ns).Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &o.UID}})
		},
		"poddisruptionbudget": func() error {
			o, err := c.kubeClient.PolicyV1().PodDisruptionBudgets(ns).Get(ctx, name, metav1.GetOptions{})
			if err != nil || !owned(o) {
				return err
			}
			return c.kubeClient.PolicyV1().PodDisruptionBudgets(ns).Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &o.UID}})
		},
	}
	if c.CompanionIngressRules {
		for kind, rule := range map[string]string{"networkpolicy": name, "client networkpolicy": egressClientRuleName(name)} {
			dependents[kind] = func() error {
				o, err := c.kubeClient.NetworkingV1().NetworkPolicies(ns).Get(ctx, rule, metav1.GetOptions{})
				if err != nil || !owned(o) {
					return err
				}
				return c.kubeClient.NetworkingV1().NetworkPolicies(ns).Delete(ctx, rule, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &o.UID}})
			}
		}
	}
	for kind, del := range dependents {
		if err := del(); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			return fmt.Errorf("sandbox: delete gatekeeper %s %q of another mode: %w", kind, name, err)
		}
	}
	return nil
}

// claimedGatekeeperDeployment reads the Deployment the ensure owns the dependents
// for. A later or unprovable claim that stamped it fails sandbox.ErrFenced.
func (c *Client) claimedGatekeeperDeployment(ctx context.Context, name, boxID string, f sandbox.Fence) (*appsv1.Deployment, error) {
	dep, err := c.findGatekeeperDeployment(ctx, name, boxID)
	if err != nil {
		return nil, err
	}
	if dep == nil || dep.UID == "" {
		return nil, fmt.Errorf("sandbox: gatekeeper deployment %q has no UID to own its dependents", name)
	}
	if err := c.labels.notLater("gatekeeper deployment", dep, f); err != nil {
		return nil, err
	}
	return dep, nil
}

func gatekeeperOwnerReference(dep *appsv1.Deployment) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion:         "apps/v1",
		Kind:               "Deployment",
		Name:               dep.Name,
		UID:                dep.UID,
		Controller:         ptr.To(false),
		BlockOwnerDeletion: ptr.To(false),
	}
}

// dependentClaimError returns sandbox.ErrFenced for a dependent another Deployment
// owns when this ensure's Deployment is gone. Otherwise it stays retryable while
// garbage collection removes the old dependent.
func (c *Client) dependentClaimError(ctx context.Context, name, boxID string, dep *appsv1.Deployment, err error) error {
	if !errors.Is(err, errForeignOwner) {
		return err
	}
	if cur, ferr := c.findGatekeeperDeployment(ctx, name, boxID); ferr == nil && (cur == nil || cur.UID != dep.UID) {
		return fmt.Errorf("%w: gatekeeper deployment %q was replaced while its dependents were claimed: %w", sandbox.ErrFenced, name, err)
	}
	return err
}

func (c *Client) markGatekeeperDependentsOwned(ctx context.Context, name string, owned bool) {
	value := "null"
	if owned {
		value = `"true"`
	}
	patch := fmt.Appendf(nil, `{"metadata":{"annotations":{%q:%s}}}`, c.labels.GatekeeperDependentsOwnedAnnotation, value)
	if _, err := c.kubeClient.AppsV1().Deployments(c.Deployment.Gatekeeper.Namespace).Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		slog.Default().Warn("sandbox: set gatekeeper dependents owned mark failed", "companion", name, "owned", owned, "error", err.Error())
	}
}

var errForeignOwner = errors.New("gatekeeper dependent belongs to another deployment")

// ensureOwned creates a dependent with owner, or claims an existing one. It claims
// an ownerless (legacy) dependent with a patch fenced on resourceVersion. A
// dependent owned by another Deployment is never written: garbage collection may
// be deleting it, and its delete takes no resourceVersion. That returns
// errForeignOwner. A Role that forbids the read or claim leaves it unowned, so the
// Deployment delete removes dependents by name.
func ensureOwned(kind, name string, owner metav1.OwnerReference, create func() error, get func() (metav1.Object, error), converge func(rv string, claim bool) error) (owned bool, err error) {
	warn := func(err error) {
		slog.Default().Warn("sandbox: claim gatekeeper dependent failed, leaving it as is", "companion", name, "kind", kind, "error", err.Error())
	}
	for range raiseDiskAttempts {
		if err = create(); err == nil {
			return true, nil
		}
		if !apierrors.IsAlreadyExists(err) {
			return false, fmt.Errorf("sandbox: create gatekeeper %s %q: %w", kind, name, err)
		}
		obj, err := get()
		switch {
		case apierrors.IsNotFound(err):
			continue
		case apierrors.IsForbidden(err):
			warn(err)
			return false, nil
		case err != nil:
			return false, err
		}
		refs := obj.GetOwnerReferences()
		if slices.ContainsFunc(refs, func(r metav1.OwnerReference) bool { return r.UID == owner.UID }) {
			if err := converge(obj.GetResourceVersion(), false); err != nil {
				warn(err)
			}
			return true, nil
		}
		if len(refs) > 0 {
			return false, fmt.Errorf("%w: %s %q", errForeignOwner, kind, name)
		}
		switch err = converge(obj.GetResourceVersion(), true); {
		case err == nil:
			return true, nil
		case apierrors.IsNotFound(err), apierrors.IsConflict(err):
			continue
		case apierrors.IsForbidden(err):
			warn(err)
			return false, nil
		}
		return false, err
	}
	return false, fmt.Errorf("sandbox: gatekeeper %s %q kept changing while it was claimed", kind, name)
}

func ownerPatch(owner metav1.OwnerReference, rv string, extra map[string]any) []byte {
	body := map[string]any{"metadata": map[string]any{"ownerReferences": []metav1.OwnerReference{owner}, "resourceVersion": rv}}
	maps.Copy(body, extra)
	data, _ := json.Marshal(body)
	return data
}

func (c *Client) ensureGatekeeperSecret(ctx context.Context, boxID, name, token string, owner metav1.OwnerReference) (bool, error) {
	secrets := c.kubeClient.CoreV1().Secrets(c.Deployment.Gatekeeper.Namespace)
	return ensureOwned("secret", name, owner,
		func() error {
			_, err := secrets.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:            name,
					Namespace:       c.Deployment.Gatekeeper.Namespace,
					Labels:          map[string]string{c.labels.BoxIDLabel: boxID},
					OwnerReferences: []metav1.OwnerReference{owner},
				},
				StringData: map[string]string{gatekeeperTokenSecretKey: token},
			}, metav1.CreateOptions{})
			return err
		},
		func() (metav1.Object, error) { return secrets.Get(ctx, name, metav1.GetOptions{}) },
		func(rv string, claim bool) error {
			if !claim {
				return nil
			}
			_, err := secrets.Patch(ctx, name, types.MergePatchType, ownerPatch(owner, rv, nil), metav1.PatchOptions{})
			return err
		})
}

func (c *Client) ensureGatekeeperDeployment(ctx context.Context, name, boxID string, env map[string]string, f sandbox.Fence, selector, podLabels, podAnnotations map[string]string, podSpec corev1.PodSpec) error {
	replicas := int32(gatekeeperCompanionReplicas)
	maxUnavailable, maxSurge := intstr.FromInt(0), intstr.FromInt(1)
	podSpec.Affinity = withHostnameSpread(podSpec.Affinity, selector)
	tmpl, err := c.labels.gatekeeperPodTemplate(podLabels, podAnnotations, podSpec)
	if err != nil {
		return err
	}
	want := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: c.Deployment.Gatekeeper.Namespace,
			Labels:    c.labels.gatekeeperDeploymentLabels(selector, f),
			// Marked at create so a partly created companion still leaves its removal to
			// garbage collection.
			Annotations: map[string]string{c.labels.GatekeeperDependentsOwnedAnnotation: "true"},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Strategy: appsv1.DeploymentStrategy{
				Type:          appsv1.RollingUpdateDeploymentStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDeployment{MaxUnavailable: &maxUnavailable, MaxSurge: &maxSurge},
			},
			Selector: &metav1.LabelSelector{MatchLabels: selector},
			Template: tmpl,
		},
	}
	deployments := c.kubeClient.AppsV1().Deployments(c.Deployment.Gatekeeper.Namespace)
	_, err = deployments.Create(ctx, want, metav1.CreateOptions{})
	if err == nil {
		return nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("sandbox: create gatekeeper deployment %q: %w", name, err)
	}
	if err := c.raiseGatekeeperFence(ctx, name, boxID, f, podLabels[c.labels.GatekeeperModeLabel]); err != nil {
		return err
	}
	if err := c.replaceStaleGatekeeperTemplate(ctx, name, boxID, f, want.Spec.Template); err != nil {
		return err
	}
	patch, err := json.Marshal(map[string]any{"spec": map[string]any{
		"replicas": want.Spec.Replicas,
		"strategy": want.Spec.Strategy,
		"template": map[string]any{"spec": map[string]any{"affinity": podSpec.Affinity}},
	}})
	if err != nil {
		return fmt.Errorf("sandbox: marshal gatekeeper deployment patch %q: %w", name, err)
	}
	if _, err := deployments.Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		slog.Default().Warn("sandbox: converge gatekeeper deployment failed, leaving it as is", "companion", name, "error", err.Error())
	}
	return c.convergeGatekeeperEnv(ctx, name, env, podSpec)
}

// gatekeeperPodTemplate stamps the template with a hash of itself, so the next
// ensure can tell whether the companion matches the current chart.
func (k LabelKeys) gatekeeperPodTemplate(labels, annotations map[string]string, spec corev1.PodSpec) (corev1.PodTemplateSpec, error) {
	tmpl := corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: maps.Clone(annotations)}, Spec: spec}
	raw, err := json.Marshal(tmpl)
	if err != nil {
		return tmpl, fmt.Errorf("sandbox: marshal gatekeeper pod template: %w", err)
	}
	if tmpl.Annotations == nil {
		tmpl.Annotations = map[string]string{}
	}
	tmpl.Annotations[k.GatekeeperTemplateHashAnnotation] = fmt.Sprintf("%x", sha256.Sum256(raw))
	return tmpl, nil
}

// replaceStaleGatekeeperTemplate rolls an existing companion to want when it was
// built from another chart config or image. Only a claimed spawn replaces: a
// claimless ensure (a prewarm, or the re-arm of a running box) leaves the
// template as created. The patch tests the UID and the claim stamp it read, so
// a newer claim that lands first makes it fail with no write, and the re-read
// then returns sandbox.ErrFenced.
func (c *Client) replaceStaleGatekeeperTemplate(ctx context.Context, name, boxID string, f sandbox.Fence, want corev1.PodTemplateSpec) error {
	if f.Token == "" {
		return nil
	}
	var last map[string]string
	for attempt := 1; ; attempt++ {
		cur, err := c.findGatekeeperDeployment(ctx, name, boxID)
		if err != nil {
			return err
		}
		if c.labels.otherMode(cur, want.Labels[c.labels.GatekeeperModeLabel]) {
			return fmt.Errorf("%w: deployment %q", errOtherModeGatekeeper, name)
		}
		if cur == nil || cur.Spec.Template.Annotations[c.labels.GatekeeperTemplateHashAnnotation] == want.Annotations[c.labels.GatekeeperTemplateHashAnnotation] {
			return nil
		}
		if err := c.labels.notLater("gatekeeper deployment", cur, f); err != nil {
			return err
		}
		ops := []map[string]any{
			{"op": "test", "path": "/metadata/uid", "value": cur.UID},
			{"op": "test", "path": "/metadata/labels", "value": cur.Labels},
		}
		if mode := want.Labels[c.labels.GatekeeperModeLabel]; mode != "" {
			ops = append(ops, map[string]any{"op": "test", "path": "/spec/template/metadata/labels/" + jsonPointerToken(c.labels.GatekeeperModeLabel), "value": mode})
		}
		patch, err := json.Marshal(append(ops, map[string]any{"op": "replace", "path": "/spec/template", "value": want}))
		if err != nil {
			return fmt.Errorf("sandbox: marshal gatekeeper template replace %q: %w", name, err)
		}
		_, err = c.kubeClient.AppsV1().Deployments(c.Deployment.Gatekeeper.Namespace).Patch(ctx, name, types.JSONPatchType, patch, metav1.PatchOptions{})
		if err == nil {
			return nil
		}
		if attempt == raiseDiskAttempts || maps.Equal(last, cur.Labels) {
			return fmt.Errorf("sandbox: replace stale gatekeeper template %q: %w", name, err)
		}
		last = cur.Labels
	}
}

func jsonPointerToken(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "~", "~0"), "/", "~1")
}

func (k LabelKeys) gatekeeperDeploymentLabels(selector map[string]string, f sandbox.Fence) map[string]string {
	labels := maps.Clone(selector)
	maps.Copy(labels, k.fenceLabels(f))
	return labels
}

// findGatekeeperDeployment lists by c.labels.BoxIDLabel, never Get: the control plane Role
// grants list, not get, on deployments. A missing one returns nil.
func (c *Client) findGatekeeperDeployment(ctx context.Context, name, boxID string) (*appsv1.Deployment, error) {
	deployments, err := c.kubeClient.AppsV1().Deployments(c.Deployment.Gatekeeper.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("%s=%s", c.labels.BoxIDLabel, boxID),
	})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list gatekeeper companion for box %q: %w", boxID, err)
	}
	for i := range deployments.Items {
		if deployments.Items[i].Name == name {
			return &deployments.Items[i], nil
		}
	}
	return nil, nil
}

func (c *Client) raiseGatekeeperFence(ctx context.Context, name, boxID string, f sandbox.Fence, mode string) error {
	dep, err := c.findGatekeeperDeployment(ctx, name, boxID)
	if err != nil {
		return err
	}
	if dep == nil {
		return fmt.Errorf("sandbox: gatekeeper deployment %q was deleted while its fence was raised", name)
	}
	if c.labels.otherMode(dep, mode) {
		return fmt.Errorf("%w: deployment %q", errOtherModeGatekeeper, name)
	}
	return raiseFence(ctx, c.labels, "gatekeeper deployment", true, dep, f,
		func(ctx context.Context, name string, pt types.PatchType, data []byte) error {
			_, err := c.kubeClient.AppsV1().Deployments(c.Deployment.Gatekeeper.Namespace).Patch(ctx, name, pt, data, metav1.PatchOptions{})
			return err
		},
		func(ctx context.Context, name string) (*appsv1.Deployment, error) {
			dep, err := c.findGatekeeperDeployment(ctx, name, boxID)
			if err == nil && dep == nil {
				err = apierrors.NewNotFound(appsv1.Resource("deployments"), name)
			}
			return dep, err
		})
}

// withHostnameSpread appends a preferred, never required, hostname term so a
// one-node fit still schedules. It keeps every rule the template carries.
func withHostnameSpread(affinity *corev1.Affinity, selector map[string]string) *corev1.Affinity {
	if affinity == nil {
		affinity = &corev1.Affinity{}
	}
	if affinity.PodAntiAffinity == nil {
		affinity.PodAntiAffinity = &corev1.PodAntiAffinity{}
	}
	anti := affinity.PodAntiAffinity
	if !slices.ContainsFunc(anti.PreferredDuringSchedulingIgnoredDuringExecution, func(w corev1.WeightedPodAffinityTerm) bool {
		t := w.PodAffinityTerm
		return t.TopologyKey == corev1.LabelHostname && t.LabelSelector != nil && maps.Equal(t.LabelSelector.MatchLabels, selector)
	}) {
		anti.PreferredDuringSchedulingIgnoredDuringExecution = append(anti.PreferredDuringSchedulingIgnoredDuringExecution, corev1.WeightedPodAffinityTerm{
			Weight: 100,
			PodAffinityTerm: corev1.PodAffinityTerm{
				LabelSelector: &metav1.LabelSelector{MatchLabels: selector},
				TopologyKey:   corev1.LabelHostname,
			},
		})
	}
	return affinity
}

func (c *Client) ensureGatekeeperPDB(ctx context.Context, name, boxID string, selector map[string]string, owner metav1.OwnerReference) (bool, error) {
	maxUnavailable := intstr.FromInt(1)
	want := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       c.Deployment.Gatekeeper.Namespace,
			Labels:          map[string]string{c.labels.BoxIDLabel: boxID},
			OwnerReferences: []metav1.OwnerReference{owner},
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MaxUnavailable: &maxUnavailable,
			Selector:       &metav1.LabelSelector{MatchLabels: selector},
		},
	}
	pdbs := c.kubeClient.PolicyV1().PodDisruptionBudgets(c.Deployment.Gatekeeper.Namespace)
	return ensureOwned("poddisruptionbudget", name, owner,
		func() error {
			_, err := pdbs.Create(ctx, want, metav1.CreateOptions{})
			return err
		},
		func() (metav1.Object, error) { return pdbs.Get(ctx, name, metav1.GetOptions{}) },
		func(rv string, claim bool) error {
			spec := map[string]any{"spec": map[string]any{"maxUnavailable": 1, "minAvailable": nil}}
			patch := []byte(`{"spec":{"maxUnavailable":1,"minAvailable":null}}`)
			if claim {
				patch = ownerPatch(owner, rv, spec)
			}
			_, err := pdbs.Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
			return err
		})
}

func (c *Client) ensureGatekeeperService(ctx context.Context, name string, selector map[string]string, podSpec corev1.PodSpec, owner metav1.OwnerReference) (ip string, owned bool, err error) {
	svcClient := c.kubeClient.CoreV1().Services(c.Deployment.Gatekeeper.Namespace)
	want := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       c.Deployment.Gatekeeper.Namespace,
			Labels:          selector,
			OwnerReferences: []metav1.OwnerReference{owner},
		},
		Spec: corev1.ServiceSpec{
			Selector: selector,
			Ports:    gatekeeperServicePorts(podSpec.Containers),
		},
	}
	owned, err = ensureOwned("service", name, owner,
		func() error {
			created, err := svcClient.Create(ctx, want, metav1.CreateOptions{})
			if err == nil {
				ip = created.Spec.ClusterIP
			}
			return err
		},
		func() (metav1.Object, error) {
			existing, err := svcClient.Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				return nil, err
			}
			if existing.DeletionTimestamp != nil {
				return nil, fmt.Errorf("sandbox: gatekeeper service %q is terminating", name)
			}
			ip = existing.Spec.ClusterIP
			return existing, nil
		},
		func(rv string, claim bool) error {
			if !claim {
				return nil
			}
			_, err := svcClient.Patch(ctx, name, types.MergePatchType, ownerPatch(owner, rv, nil), metav1.PatchOptions{})
			return err
		})
	return ip, owned, err
}

// DeleteGatekeeper removes boxID's companion when f may act on the claim that
// stamped its Deployment. A later or unprovable holder returns sandbox.ErrFenced
// with nothing deleted. It deletes the Deployment under UID and
// resourceVersion preconditions with background propagation, so its name is free
// for a newer claim at once.
func (c *Client) DeleteGatekeeper(ctx context.Context, boxID string, f sandbox.Fence) error {
	return c.deleteGatekeeper(ctx, boxID, f, metav1.DeletePropagationBackground)
}

var ErrGatekeeperTerminating = errors.New("sandbox: the gatekeeper companion is still terminating")

func (c *Client) DeleteGatekeeperAndWait(ctx context.Context, boxID string, f sandbox.Fence) error {
	if err := c.deleteGatekeeper(ctx, boxID, f, metav1.DeletePropagationForeground); err != nil {
		return err
	}
	if len(c.GatekeeperBoxTokenKey) == 0 {
		return nil
	}
	name, err := c.companionName(boxID)
	if err != nil {
		return err
	}
	dep, err := c.findGatekeeperDeployment(ctx, name, boxID)
	if err != nil {
		return err
	}
	if dep != nil {
		return fmt.Errorf("%w: deployment %q", ErrGatekeeperTerminating, name)
	}
	return nil
}

func (c *Client) deleteGatekeeper(ctx context.Context, boxID string, f sandbox.Fence, propagation metav1.DeletionPropagation) error {
	if len(c.GatekeeperBoxTokenKey) == 0 {
		return nil
	}

	name, err := c.companionName(boxID)
	if err != nil {
		return err
	}

	dep, err := c.findGatekeeperDeployment(ctx, name, boxID)
	if err != nil {
		return err
	}
	if dep == nil {
		return nil
	}
	if !sandbox.Acts(c.labels.labelFence(dep), f, sandbox.ForDelete) {
		return fmt.Errorf("%w: gatekeeper deployment %q belongs to a later or unprovable holder", sandbox.ErrFenced, name)
	}

	deleted, err := c.deleteGatekeeperDeployment(ctx, name, boxID, dep, f, propagation)
	if err != nil {
		return err
	}
	// Dependents with the Deployment's ownerReference go by garbage collection; a
	// by-name delete could remove those a newer claim's Deployment owns. Only a
	// legacy companion is cleaned by name.
	unowned := deleted != nil && deleted.Annotations[c.labels.GatekeeperDependentsOwnedAnnotation] != "true"
	if unowned {
		if err := c.kubeClient.CoreV1().Secrets(c.Deployment.Gatekeeper.Namespace).Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("sandbox: delete gatekeeper secret %q: %w", name, err)
		}
		if err := c.kubeClient.CoreV1().Services(c.Deployment.Gatekeeper.Namespace).Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("sandbox: delete gatekeeper service %q: %w", name, err)
		}
		if err := c.kubeClient.PolicyV1().PodDisruptionBudgets(c.Deployment.Gatekeeper.Namespace).Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("sandbox: delete gatekeeper poddisruptionbudget %q: %w", name, err)
		}
	}
	if c.CompanionIngressRules && !unowned {
		return nil
	}
	if err := c.kubeClient.NetworkingV1().NetworkPolicies(c.Deployment.Gatekeeper.Namespace).Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("sandbox: delete gatekeeper networkpolicy %q: %w", name, err)
	}
	return nil
}

// deleteGatekeeperDeployment deletes dep as observed. A Conflict re-reads and
// retries, because the Deployment controller bumps resourceVersion on every
// status write.
func (c *Client) deleteGatekeeperDeployment(ctx context.Context, name, boxID string, dep *appsv1.Deployment, f sandbox.Fence, propagation metav1.DeletionPropagation) (*appsv1.Deployment, error) {
	deployments := c.kubeClient.AppsV1().Deployments(c.Deployment.Gatekeeper.Namespace)
	for attempt := 1; dep != nil; attempt++ {
		uid, rv := dep.UID, dep.ResourceVersion
		err := deployments.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}, PropagationPolicy: &propagation})
		switch {
		case err == nil:
			return dep, nil
		case apierrors.IsNotFound(err):
			return nil, nil
		case !apierrors.IsConflict(err):
			return nil, fmt.Errorf("sandbox: delete gatekeeper deployment %q: %w", name, err)
		case attempt == raiseDiskAttempts:
			return nil, fmt.Errorf("%w: gatekeeper deployment %q kept changing since it was observed", sandbox.ErrFenced, name)
		}
		fresh, err := c.findGatekeeperDeployment(ctx, name, boxID)
		if err != nil {
			return nil, err
		}
		if fresh != nil && (fresh.UID != uid || !sandbox.Acts(c.labels.labelFence(fresh), f, sandbox.ForDelete)) {
			return nil, fmt.Errorf("%w: gatekeeper deployment %q changed since it was observed", sandbox.ErrFenced, name)
		}
		dep = fresh
	}
	return nil, nil
}

// ListGatekeepers returns the box IDs of the companion Deployments, sorted.
func (c *Client) ListGatekeepers(ctx context.Context) ([]string, error) {
	if len(c.GatekeeperBoxTokenKey) == 0 {
		return nil, nil
	}

	deployments, err := c.kubeClient.AppsV1().Deployments(c.Deployment.Gatekeeper.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: c.labels.BoxIDLabel,
	})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list gatekeeper companions: %w", err)
	}
	boxIDs := make([]string, 0, len(deployments.Items))
	for _, d := range deployments.Items {
		boxIDs = append(boxIDs, d.Labels[c.labels.BoxIDLabel])
	}
	sort.Strings(boxIDs)
	return boxIDs, nil
}

// GatekeeperClaim is a companion Deployment and the claim that stamped it.
type GatekeeperClaim struct {
	BoxID string
	Fence sandbox.Fence
}

// ListGatekeeperClaims lists the companions with their fences, sorted by box ID.
func (c *Client) ListGatekeeperClaims(ctx context.Context) ([]GatekeeperClaim, error) {
	if len(c.GatekeeperBoxTokenKey) == 0 {
		return nil, nil
	}
	deployments, err := c.kubeClient.AppsV1().Deployments(c.Deployment.Gatekeeper.Namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.BoxIDLabel})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list gatekeeper companions: %w", err)
	}
	claims := make([]GatekeeperClaim, 0, len(deployments.Items))
	for i := range deployments.Items {
		d := &deployments.Items[i]
		claims = append(claims, GatekeeperClaim{BoxID: d.Labels[c.labels.BoxIDLabel], Fence: c.labels.labelFence(d)})
	}
	sort.Slice(claims, func(i, j int) bool { return claims[i].BoxID < claims[j].BoxID })
	return claims, nil
}

// GatekeeperReady lists by c.labels.BoxIDLabel, never Get, for the same RBAC reason as
// findGatekeeperDeployment.
func (c *Client) GatekeeperReady(ctx context.Context, boxID string, tmpl sandbox.CompanionTemplate) (bool, error) {
	if tmpl.Restricted() {
		if err := c.restrictedAvailable(string(tmpl)); err != nil {
			return false, err
		}
	}
	if len(c.GatekeeperBoxTokenKey) == 0 {
		return true, nil
	}

	deployments, err := c.kubeClient.AppsV1().Deployments(c.Deployment.Gatekeeper.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("%s=%s", c.labels.BoxIDLabel, boxID),
	})
	if err != nil {
		return false, fmt.Errorf("sandbox: list gatekeeper companion for box %q: %w", boxID, err)
	}
	mode := ""
	if tmpl.Restricted() {
		mode = string(tmpl)
	}
	for _, d := range deployments.Items {
		if d.DeletionTimestamp != nil || c.labels.otherMode(&d, mode) {
			continue
		}
		rolled := d.Status.ObservedGeneration >= d.Generation && d.Status.UpdatedReplicas == d.Status.Replicas
		if !rolled || d.Status.AvailableReplicas < 1 {
			continue
		}
		if d.Status.TerminatingReplicas != nil {
			return *d.Status.TerminatingReplicas == 0, nil
		}
		return c.noTerminatingGatekeeperPods(ctx, boxID)
	}
	return false, nil
}

// noTerminatingGatekeeperPods stands in for Status.TerminatingReplicas where
// the cluster does not set it: a terminating pod may still serve the box.
func (c *Client) noTerminatingGatekeeperPods(ctx context.Context, boxID string) (bool, error) {
	pods, err := c.kubeClient.CoreV1().Pods(c.Deployment.Gatekeeper.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("%s=%s", c.labels.BoxIDLabel, boxID),
	})
	if err != nil {
		return false, fmt.Errorf("sandbox: list gatekeeper companion pods for box %q: %w", boxID, err)
	}
	return !slices.ContainsFunc(pods.Items, func(p corev1.Pod) bool { return p.DeletionTimestamp != nil }), nil
}

// SetGatekeeperBoxToken sets the derivation of a box's gatekeeper token from GatekeeperBoxTokenKey.
func (c *Client) SetGatekeeperBoxToken(f func(key []byte, boxID string) string) {
	c.gatekeeperBoxToken = f
}
