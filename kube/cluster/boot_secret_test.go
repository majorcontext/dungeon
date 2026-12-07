package cluster

import (
	"context"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/majorcontext/dungeon/sandbox"
)

func bootSpec(t *testing.T, token string) BoxSpec {
	t.Helper()
	spec := adapterSpec(t, contractBoxID, validDigestImage, token)
	spec.Labels[testLabels().ClaimEpochLabel] = "3"
	spec.PodLabels = map[string]string{testLabels().BoxIDLabel: contractBoxID}
	spec.Boot = sandbox.Secret(`{"v":1}`)
	return spec
}

func TestBootSecret_CreateWritesAnImmutableLabeledSecretAndMountsItReadOnly(t *testing.T) {
	spec := bootSpec(t, myToken)
	c, _, kube := newTestClient(t, nil, []runtime.Object{buildPVC(spec.DiskRef, testNamespace, "", 1)})
	if _, err := c.CreateSandbox(context.Background(), spec); err != nil {
		t.Fatalf("CreateSandbox: %v", err)
	}
	got, err := kube.CoreV1().Secrets(testNamespace).Get(context.Background(), BootSecretName(spec.Name, 3), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("boot secret missing: %v", err)
	}
	wantLabels := map[string]string{testLabels().BootSecretLabel: "true", testLabels().BoxIDLabel: contractBoxID, testLabels().SpawnTokenLabel: myToken, testLabels().ClaimEpochLabel: "3"}
	for k, v := range wantLabels {
		if got.Labels[k] != v {
			t.Errorf("label %s = %q, want %q", k, got.Labels[k], v)
		}
	}
	if got.Immutable == nil || !*got.Immutable || string(got.Data[sandbox.BootFileKey]) != `{"v":1}` {
		t.Errorf("secret immutable = %v, data key present = %v, want immutable with the boot bytes", got.Immutable, len(got.Data[sandbox.BootFileKey]) > 0)
	}

	pod, err := testPod().buildPodSpec(spec)
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	var volume *corev1.Volume
	for i := range pod.Volumes {
		if pod.Volumes[i].Secret != nil {
			volume = &pod.Volumes[i]
		}
	}
	if volume == nil || volume.Secret.SecretName != got.Name || *volume.Secret.DefaultMode != 0o400 {
		t.Fatalf("pod volumes = %+v, want the boot secret at mode 0400", pod.Volumes)
	}
	mounted := false
	for _, m := range pod.Containers[0].VolumeMounts {
		mounted = mounted || (m.Name == volume.Name && m.ReadOnly && m.MountPath == sandbox.BootFileDir)
	}
	if !mounted {
		t.Errorf("container mounts = %+v, want %s read-only", pod.Containers[0].VolumeMounts, sandbox.BootFileDir)
	}
}

func TestBootSecret_ARetryKeepsItAndAnotherAttemptIsRefused(t *testing.T) {
	c, _, _ := newTestClient(t, nil, []runtime.Object{buildPVC(bootSpec(t, myToken).DiskRef, testNamespace, "", 1)})
	if _, err := c.CreateSandbox(context.Background(), bootSpec(t, myToken)); err != nil {
		t.Fatalf("first CreateSandbox: %v", err)
	}
	if _, err := c.CreateSandbox(context.Background(), bootSpec(t, myToken)); err != nil {
		t.Fatalf("retry of the same attempt: %v", err)
	}
	err := c.createBootSecret(context.Background(), bootSpec(t, "another-attempt"))
	if err == nil || !strings.Contains(err.Error(), "another attempt") {
		t.Fatalf("createBootSecret from another attempt = %v, want a refusal", err)
	}
}

func TestBootSecret_DeleteIsFencedOnTheSpawnTokenUIDAndResourceVersion(t *testing.T) {
	spec := bootSpec(t, myToken)
	c, _, kube := newTestClient(t, nil, []runtime.Object{})
	if err := c.createBootSecret(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	var fenced *metav1.Preconditions
	kube.PrependReactor("delete", "secrets", func(a ktesting.Action) (bool, runtime.Object, error) {
		fenced = a.(ktesting.DeleteAction).GetDeleteOptions().Preconditions
		return false, nil, nil
	})
	infos, err := c.ListBootSecrets(context.Background())
	if err != nil || len(infos) != 1 || infos[0].Epoch != 3 || infos[0].Token != myToken || infos[0].BoxID != contractBoxID {
		t.Fatalf("ListBootSecrets = %+v, %v, want the one secret with its token, epoch and box", infos, err)
	}
	if err := c.DeleteBootSecret(context.Background(), contractBoxID, sandbox.Fence{Epoch: 3, Token: "other"}); !errors.Is(err, sandbox.ErrFenced) || fenced != nil {
		t.Fatalf("DeleteBootSecret under another token = %v, preconditions %+v, want ErrFenced and no delete", err, fenced)
	}
	if err := c.DeleteBootSecret(context.Background(), contractBoxID, sandbox.Fence{Epoch: 3, Token: myToken}); err != nil {
		t.Fatalf("DeleteBootSecret: %v", err)
	}
	if fenced == nil || fenced.UID == nil || fenced.ResourceVersion == nil {
		t.Errorf("delete preconditions = %+v, want the UID and resource version it read", fenced)
	}
}

// The failure it names: a create refused after the boot Secret is written leaves that Secret behind, with no pod to
// use it.
func TestBootSecret_ARefusedCreateLeavesNoSecret(t *testing.T) {
	ctx := context.Background()
	optIn := map[string]string{"opt-in": "public"}
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, c *Client, kube *kubefake.Clientset, spec *BoxSpec)
	}{
		{"a network policy of a later attempt", func(t *testing.T, c *Client, kube *kubefake.Clientset, spec *BoxSpec) {
			later := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: spec.Name, Namespace: testNamespace, Labels: map[string]string{testLabels().SpawnTokenLabel: laterToken, testLabels().ClaimEpochLabel: "9"}}}
			if _, err := kube.NetworkingV1().NetworkPolicies(testNamespace).Create(ctx, later, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		}},
		{"a reused pod that another egress policy selects", func(t *testing.T, c *Client, kube *kubefake.Clientset, spec *BoxSpec) {
			allowAll := &networkingv1.NetworkPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "site-wide", Namespace: testNamespace},
				Spec: networkingv1.NetworkPolicySpec{PodSelector: metav1.LabelSelector{MatchLabels: optIn}, PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
					Egress: []networkingv1.NetworkPolicyEgressRule{{To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "0.0.0.0/0"}}}}}},
			}
			if _, err := kube.NetworkingV1().NetworkPolicies(testNamespace).Create(ctx, allowAll, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			first := *spec
			first.PodLabels = mergeStrings(spec.PodLabels, optIn)
			if _, err := c.CreateSandbox(ctx, first); err != nil {
				t.Fatal(err)
			}
			if err := kube.CoreV1().Secrets(testNamespace).Delete(ctx, BootSecretName(spec.Name, 3), metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
			spec.GatekeeperEgressPort, spec.CompanionOnly = 9080, "model-only"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := bootSpec(t, myToken)
			c, _, kube := newTestClient(t, nil, []runtime.Object{buildPVC(spec.DiskRef, testNamespace, "", 1)})
			c.NodeEgressPolicyEnforced = true
			tc.setup(t, c, kube, &spec)

			if _, err := c.CreateSandbox(ctx, spec); err == nil {
				t.Fatal("CreateSandbox succeeded; want a refusal")
			}
			if secrets, err := kube.CoreV1().Secrets(testNamespace).List(ctx, metav1.ListOptions{}); err != nil || len(secrets.Items) != 0 {
				t.Errorf("a refused create left %d secrets (err %v)", len(secrets.Items), err)
			}
		})
	}
}
