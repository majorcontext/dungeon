package cluster

import corev1 "k8s.io/api/core/v1"

const (
	// gatekeeperCompanionConfigKey is the chart config a new companion freezes, so
	// a later config key never reaches an older companion image.
	gatekeeperCompanionConfigKey = "companion-gatekeeper.yaml"
	gatekeeperConfigVolumeName   = "config-rendered"
)

// freezeGatekeeperConfig stores config on the companion pod template and mounts
// it through the downward API in place of the shared ConfigMap. The config is
// then created with the image, in one object, and no later chart change or
// leftover object reaches it. It reports false when the template has no
// single-item config ConfigMap volume to replace.
func (k LabelKeys) freezeGatekeeperConfig(tmpl *corev1.PodTemplateSpec, config string) bool {
	for i := range tmpl.Spec.Volumes {
		v := &tmpl.Spec.Volumes[i]
		if v.Name != gatekeeperConfigVolumeName || v.ConfigMap == nil || len(v.ConfigMap.Items) != 1 {
			continue
		}
		if tmpl.Annotations == nil {
			tmpl.Annotations = map[string]string{}
		}
		tmpl.Annotations[k.GatekeeperConfigAnnotation] = config
		v.VolumeSource = corev1.VolumeSource{DownwardAPI: &corev1.DownwardAPIVolumeSource{
			Items: []corev1.DownwardAPIVolumeFile{{
				Path:     v.ConfigMap.Items[0].Path,
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['" + k.GatekeeperConfigAnnotation + "']"},
			}},
		}}
		return true
	}
	return false
}
