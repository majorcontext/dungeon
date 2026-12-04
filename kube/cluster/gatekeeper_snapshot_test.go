package cluster

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/yaml"

	"github.com/majorcontext/dungeon/sandbox"
)

func chartConfigVolume() corev1.VolumeSource {
	return corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
		LocalObjectReference: corev1.LocalObjectReference{Name: testDeployment().CompanionConfigMap},
		Items:                []corev1.KeyToPath{{Key: gatekeeperCompanionConfigKey, Path: "gatekeeper.yaml"}},
	}}
}

func snapshotChartConfigMap(t *testing.T, config string, volumes ...corev1.Volume) *corev1.ConfigMap {
	t.Helper()
	cm := gatekeeperTemplateConfigMap(t)
	var tmpl corev1.PodTemplateSpec
	if err := yaml.Unmarshal([]byte(cm.Data[gatekeeperCompanionTemplateKey]), &tmpl); err != nil {
		t.Fatal(err)
	}
	if volumes != nil {
		tmpl.Spec.Volumes = volumes
	}
	raw, _ := yaml.Marshal(tmpl)
	cm.Data[gatekeeperCompanionTemplateKey] = string(raw)
	cm.Data[gatekeeperCompanionConfigKey] = config
	return cm
}

// companionConfig returns the config frozen on the Deployment's pod template and
// its config volume, as YAML.
func companionConfig(t *testing.T, kube *kubefake.Clientset, name string) (string, string) {
	t.Helper()
	dep, err := kube.AppsV1().Deployments(testDeployment().Gatekeeper.Namespace).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range dep.Spec.Template.Spec.Volumes {
		if v.Name == gatekeeperConfigVolumeName {
			src, _ := yaml.Marshal(v.VolumeSource)
			return dep.Spec.Template.Annotations[testLabels().GatekeeperConfigAnnotation], string(src)
		}
	}
	t.Fatalf("deployment %q has no %q volume", name, gatekeeperConfigVolumeName)
	return "", ""
}

// A companion carries the config of the chart that built it, in the same
// object as its image, so a spawn moves the two together.
func TestEnsureGatekeeper_FreezesConfigWithTheImage(t *testing.T) {
	ctx := context.Background()
	frozen, _ := yaml.Marshal(corev1.VolumeSource{DownwardAPI: &corev1.DownwardAPIVolumeSource{Items: []corev1.DownwardAPIVolumeFile{{
		Path: "gatekeeper.yaml", FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['" + testLabels().GatekeeperConfigAnnotation + "']"},
	}}}})
	for _, tc := range []struct {
		name, chart       string
		existing, wantErr bool
		wantVol           string
	}{
		{name: "new companion freezes the chart config", chart: "snapshot: v2\n", wantVol: string(frozen)},
		{name: "chart without a companion config fails the ensure", wantErr: true},
		{name: "companion created before freezing is frozen on the next spawn", chart: "snapshot: v2\n", existing: true, wantVol: string(frozen)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			boxID := newBoxID()
			name := mustCompanionName(t, boxID)
			objs := []runtime.Object{snapshotChartConfigMap(t, tc.chart)}
			if tc.existing {
				objs = append(objs, &appsv1.Deployment{
					ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testDeployment().Gatekeeper.Namespace, Labels: testLabels().gatekeeperSelector(testDeployment().Gatekeeper.Labels, boxID)},
					Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "gatekeeper", Image: "gk:1"}},
						Volumes:    []corev1.Volume{{Name: gatekeeperConfigVolumeName, VolumeSource: chartConfigVolume()}},
					}}},
				})
			}
			c, kube := newGatekeeperTestClient(t, []byte("gatekeeper-hmac-key"), objs...)
			if tc.wantErr {
				if _, err := c.EnsureGatekeeper(ctx, boxID, neonEnv(""), sandbox.Fence{}); err == nil {
					t.Fatal("EnsureGatekeeper = nil error, want a failure for a chart without the companion config")
				}
				return
			}
			for _, chart := range []string{tc.chart, "snapshot: v3\n"} {
				if _, err := kube.CoreV1().ConfigMaps(testDeployment().Gatekeeper.Namespace).Update(ctx, snapshotChartConfigMap(t, chart), metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
				if _, err := c.EnsureGatekeeper(ctx, boxID, neonEnv(""), sandbox.Fence{Epoch: 1, Token: "a"}); err != nil {
					t.Fatalf("EnsureGatekeeper: %v", err)
				}
				if got, vol := companionConfig(t, kube, name); got != chart || vol != tc.wantVol {
					t.Fatalf("chart %q: frozen config = %q, volume = %s; want the chart's and %s", chart, got, vol, tc.wantVol)
				}
			}
		})
	}
}

// A chart that reshapes the config volume must fail the ensure, not quietly
// fall back to the shared mount that a new config key crash-loops.
func TestEnsureGatekeeper_RefusesAConfigVolumeItCannotFreeze(t *testing.T) {
	whole := corev1.Volume{Name: gatekeeperConfigVolumeName, VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
		LocalObjectReference: corev1.LocalObjectReference{Name: testDeployment().CompanionConfigMap},
	}}}
	for name, vol := range map[string]corev1.Volume{"no items": whole, "renamed": {Name: "config", VolumeSource: chartConfigVolume()}} {
		t.Run(name, func(t *testing.T) {
			c, _ := newGatekeeperTestClient(t, []byte("k"), snapshotChartConfigMap(t, "snapshot: v2\n", vol))
			if _, err := c.EnsureGatekeeper(context.Background(), newBoxID(), neonEnv(""), sandbox.Fence{}); err == nil {
				t.Fatal("EnsureGatekeeper = nil error, want a refusal for a config volume it cannot freeze")
			}
		})
	}
}
