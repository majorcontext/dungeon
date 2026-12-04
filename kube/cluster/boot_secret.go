package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/majorcontext/motte/volume"

	"github.com/majorcontext/dungeon/sandbox"
)

const (
	bootSecretVolumeName = "boot-secret"
	bootSecretFileMode   = 0o400
)

type BootSecretInfo struct {
	BoxID string
	Token string
	Epoch uint64
}

func BootSecretName(sandboxName string, epoch uint64) string {
	return sandboxName + "-boot-" + strconv.FormatUint(epoch, 10)
}

func (k LabelKeys) bootSecretEpoch(labels map[string]string) uint64 {
	return uint64(parseClaimEpoch(labels[k.ClaimEpochLabel]))
}

func (k LabelKeys) bootSecretNameFor(spec BoxSpec) (string, error) {
	epoch := k.bootSecretEpoch(spec.Labels)
	if epoch == 0 || spec.Labels[k.SpawnTokenLabel] == "" || spec.PodLabels[k.BoxIDLabel] == "" {
		return "", errors.New("sandbox: a boot secret needs the box ID, spawn token and claim epoch")
	}
	return BootSecretName(spec.Name, epoch), nil
}

func bootSecretVolume(secretName string) (corev1.Volume, corev1.VolumeMount) {
	mode := int32(bootSecretFileMode)
	volume := corev1.Volume{
		Name: bootSecretVolumeName,
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
			SecretName:  secretName,
			DefaultMode: &mode,
			Items:       []corev1.KeyToPath{{Key: sandbox.BootFileKey, Path: sandbox.BootFileKey}},
		}},
	}
	return volume, corev1.VolumeMount{Name: bootSecretVolumeName, MountPath: sandbox.BootFileDir, ReadOnly: true}
}

func (k LabelKeys) addBootSecret(spec BoxSpec, volumes *[]corev1.Volume, container *corev1.Container) error {
	if len(spec.Boot) == 0 {
		return nil
	}
	name, err := k.bootSecretNameFor(spec)
	if err != nil {
		return err
	}
	volume, mount := bootSecretVolume(name)
	*volumes = append(*volumes, volume)
	container.VolumeMounts = append(container.VolumeMounts, mount)
	return nil
}

// needsBootSecret reports whether the pod of spec reads the boot Secret: the boot config of the box
// container, or the store grant of a materialized workspace.
func needsBootSecret(spec BoxSpec) bool {
	return len(spec.Boot) > 0 || len(workspaceGrant(spec)) > 0
}

func workspaceGrant(spec BoxSpec) sandbox.Secret {
	if spec.Workspace == nil {
		return nil
	}
	return spec.Workspace.Grant
}

func (c *Client) createBootSecret(ctx context.Context, spec BoxSpec) error {
	name, err := c.labels.bootSecretNameFor(spec)
	if err != nil {
		return err
	}
	secrets := c.kubeClient.CoreV1().Secrets(c.namespace)
	want := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: c.namespace,
			Labels: map[string]string{
				c.labels.BootSecretLabel: "true",
				c.labels.BoxIDLabel:      spec.PodLabels[c.labels.BoxIDLabel],
				c.labels.SpawnTokenLabel: spec.Labels[c.labels.SpawnTokenLabel],
				c.labels.ClaimEpochLabel: spec.Labels[c.labels.ClaimEpochLabel],
			},
		},
		Type:      corev1.SecretTypeOpaque,
		Immutable: boolPtr(true),
		Data:      map[string][]byte{},
	}
	if len(spec.Boot) > 0 {
		want.Data[sandbox.BootFileKey] = spec.Boot.Reveal()
	}
	if grant := workspaceGrant(spec); len(grant) > 0 {
		want.Data[volume.GrantEnv] = []byte(grant)
	}
	_, err = secrets.Create(ctx, want, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return c.ownBootSecret(ctx, want)
	}
	if err != nil {
		return fmt.Errorf("sandbox: create boot secret %q: %w", name, redactedAPIError(err))
	}
	return nil
}

func (c *Client) ownBootSecret(ctx context.Context, want *corev1.Secret) error {
	list, err := c.kubeClient.CoreV1().Secrets(c.namespace).List(ctx, metav1.ListOptions{FieldSelector: "metadata.name=" + want.Name})
	if err != nil {
		return fmt.Errorf("sandbox: read boot secret %q: %w", want.Name, redactedAPIError(err))
	}
	for _, existing := range list.Items {
		if existing.Labels[c.labels.BoxIDLabel] == want.Labels[c.labels.BoxIDLabel] && existing.Labels[c.labels.SpawnTokenLabel] == want.Labels[c.labels.SpawnTokenLabel] && existing.Labels[c.labels.ClaimEpochLabel] == want.Labels[c.labels.ClaimEpochLabel] {
			for k := range want.Data {
				if _, ok := existing.Data[k]; !ok {
					return fmt.Errorf("sandbox: boot secret %q lacks key %q", want.Name, k)
				}
			}
			return nil
		}
	}
	return fmt.Errorf("sandbox: boot secret %q belongs to another attempt", want.Name)
}

func redactedAPIError(err error) error {
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		return fmt.Errorf("%s", apierrors.ReasonForError(err))
	}
	return errors.New("request failed")
}

func (c *Client) ListBootSecrets(ctx context.Context) ([]BootSecretInfo, error) {
	var infos []BootSecretInfo
	opts := metav1.ListOptions{LabelSelector: c.labels.BootSecretLabel + "=true", Limit: 50}
	for {
		list, err := c.kubeClient.CoreV1().Secrets(c.namespace).List(ctx, opts)
		if err != nil {
			return nil, fmt.Errorf("sandbox: list boot secrets: %w", redactedAPIError(err))
		}
		for _, s := range list.Items {
			infos = append(infos, BootSecretInfo{
				BoxID: s.Labels[c.labels.BoxIDLabel],
				Token: s.Labels[c.labels.SpawnTokenLabel],
				Epoch: c.labels.bootSecretEpoch(s.Labels),
			})
		}
		if list.Continue == "" {
			return infos, nil
		}
		opts.Continue = list.Continue
	}
}

func (c *Client) DeleteBootSecret(ctx context.Context, boxID string, f sandbox.Fence) error {
	sandboxName, err := c.sandboxName(boxID)
	if err != nil {
		return err
	}
	name := BootSecretName(sandboxName, f.Epoch)
	secrets := c.kubeClient.CoreV1().Secrets(c.namespace)
	list, err := secrets.List(ctx, metav1.ListOptions{FieldSelector: "metadata.name=" + name})
	if err != nil {
		return fmt.Errorf("sandbox: read boot secret %q: %w", name, redactedAPIError(err))
	}
	i := slices.IndexFunc(list.Items, func(s corev1.Secret) bool { return s.Name == name })
	if i < 0 {
		return nil
	}
	s := list.Items[i]
	if s.Labels[c.labels.SpawnTokenLabel] != f.Token {
		return sandbox.ErrFenced
	}
	uid, rv := s.UID, s.ResourceVersion
	err = secrets.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}})
	if err == nil || apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return nil
	}
	return fmt.Errorf("sandbox: delete boot secret %q: %w", name, redactedAPIError(err))
}
