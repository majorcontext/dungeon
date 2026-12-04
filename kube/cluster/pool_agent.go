package cluster

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/majorcontext/dungeon/sandbox"
)

const (
	poolAgentVolumeName = "pool-agent"
	poolAgentSeedKey    = "seed"
	poolAgentFileMode   = 0o400
	poolAgentNameDigits = 12
)

// SetPoolAgentProvisioner sets the maker of the pool access seeds that the Client places in Secrets.
func (c *Client) SetPoolAgentProvisioner(p sandbox.PoolAgentProvisioner) { c.poolAgents = p }

func poolAgentSecretName(pool, revision string) string {
	return templateName(pool) + "-agent-" + revision[:poolAgentNameDigits]
}

func (k podShape) poolAgentVolume(secretName string) (corev1.Volume, corev1.VolumeMount) {
	mode := int32(poolAgentFileMode)
	items := make([]corev1.KeyToPath, 0, 3)
	for _, name := range []string{sandbox.PoolAgentCert, sandbox.PoolAgentKey, sandbox.PoolAgentToken} {
		items = append(items, corev1.KeyToPath{Key: name, Path: name})
	}
	volume := corev1.Volume{
		Name:         poolAgentVolumeName,
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: secretName, DefaultMode: &mode, Items: items}},
	}
	return volume, corev1.VolumeMount{Name: poolAgentVolumeName, MountPath: path.Join(k.Runtime.RunDir, sandbox.PoolAgentDir), ReadOnly: true}
}

// ensurePoolAgentSecret makes the access of one template revision. An existing
// Secret of the name wins, so concurrent callers agree on one seed.
func (c *Client) ensurePoolAgentSecret(ctx context.Context, pool, name string) error {
	secrets := c.kubeClient.CoreV1().Secrets(c.namespace)
	have, err := c.listPoolAgentSecrets(ctx, pool)
	if err != nil {
		return err
	}
	for i := range have {
		if have[i].Name == name {
			return nil
		}
	}
	if c.poolAgents == nil {
		return errors.New("sandbox: no pool agent provisioner")
	}
	seed, err := c.poolAgents.NewSeed()
	if err != nil {
		return err
	}
	m, err := c.poolAgents.Derive(seed)
	if err != nil {
		return err
	}
	_, err = secrets.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.namespace, Labels: map[string]string{c.labels.PoolAgentLabel: pool}},
		Type:       corev1.SecretTypeOpaque,
		Immutable:  boolPtr(true),
		Data: map[string][]byte{
			poolAgentSeedKey:       seed.Reveal(),
			sandbox.PoolAgentCert:  m.Cert,
			sandbox.PoolAgentKey:   m.Key,
			sandbox.PoolAgentToken: m.TokenSHA256,
		},
	}, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("sandbox: create pool agent secret %q: %w", name, redactedAPIError(err))
	}
	return nil
}

func (c *Client) listPoolAgentSecrets(ctx context.Context, pool string) ([]corev1.Secret, error) {
	list, err := c.kubeClient.CoreV1().Secrets(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.PoolAgentLabel + "=" + pool})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list pool agent secrets: %w", redactedAPIError(err))
	}
	return list.Items, nil
}

func poolAgentSecretOf(pod *corev1.Pod) string {
	for _, v := range pod.Spec.Volumes {
		if v.Name == poolAgentVolumeName && v.Secret != nil {
			return v.Secret.SecretName
		}
	}
	return ""
}

// PoolAgentAccess reads the pool access of the Secret that the pod of name
// mounts. It returns nil for a pod that mounts none.
func (c *Client) PoolAgentAccess(ctx context.Context, name string) (*sandbox.AgentAccess, error) {
	pod, err := c.getPlainPod(ctx, name)
	if err != nil {
		return nil, err
	}
	return c.poolAgentAccess(ctx, pod)
}

// poolAgentAccess reads the access of the Secret that pod mounts. A pod of a
// revision without the mount, or whose Secret is gone, has none.
func (c *Client) poolAgentAccess(ctx context.Context, pod *corev1.Pod) (*sandbox.AgentAccess, error) {
	name := poolAgentSecretOf(pod)
	if name == "" {
		return nil, nil
	}
	list, err := c.kubeClient.CoreV1().Secrets(c.namespace).List(ctx, metav1.ListOptions{FieldSelector: "metadata.name=" + name})
	if err != nil {
		return nil, fmt.Errorf("sandbox: read pool agent secret %q: %w", name, redactedAPIError(err))
	}
	for _, s := range list.Items {
		if s.Name != name {
			continue
		}
		if c.poolAgents == nil {
			return nil, errors.New("sandbox: no pool agent provisioner")
		}
		seed := sandbox.Secret(s.Data[poolAgentSeedKey])
		if len(seed) == 0 {
			return nil, fmt.Errorf("sandbox: pool agent secret %q holds no seed", name)
		}
		m, err := c.poolAgents.Derive(seed)
		if err != nil {
			return nil, err
		}
		return &m.Access, nil
	}
	slog.Default().Warn("sandbox: pool agent secret of an adopted pod is gone", "pod", pod.Name, "secret", name)
	return nil, nil
}

func (k podShape) addPoolAgent(podSpec *corev1.PodSpec, secretName string) {
	if secretName == "" {
		return
	}
	volume, mount := k.poolAgentVolume(secretName)
	podSpec.Volumes = append(podSpec.Volumes, volume)
	podSpec.Containers[0].VolumeMounts = append(podSpec.Containers[0].VolumeMounts, mount)
}
