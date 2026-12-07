package cluster

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"slices"

	"go.jetify.com/typeid"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/majorcontext/dungeon/sandbox"
)

const testNamespace = "example-dev"

const validDigestImage = "us-docker.pkg.dev/example-project/example/runtime@sha256:" +
	"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func listKinds() map[schema.GroupVersionResource]string {
	return map[schema.GroupVersionResource]string{
		volumeSnapshotGVR: "VolumeSnapshotList",
		podMetricsGVR:     "PodMetricsList",
	}
}

func adapterSpec(t *testing.T, boxID, image, spawnToken string) BoxSpec {
	t.Helper()
	name, err := testSandboxName(boxID)
	if err != nil {
		t.Fatalf("testSandboxName(%q): %v", boxID, err)
	}
	return BoxSpec{Name: name, Image: image, DiskRef: name, MountPath: "/data", Labels: map[string]string{testLabels().SpawnTokenLabel: spawnToken}, Readiness: sandbox.HTTPProbe{Port: 4096, Path: "/health"}}
}

func mustQuantity(t *testing.T, s string) *resource.Quantity {
	t.Helper()
	q, err := resource.ParseQuantity(s)
	if err != nil {
		t.Fatalf("parse quantity %q: %v", s, err)
	}
	return &q
}

func boxPolicyObject(spec BoxSpec) *unstructured.Unstructured {
	return boxPolicyObjectFor(testDeployment(), spec)
}

func boxPolicyObjectFor(d Deployment, spec BoxSpec) *unstructured.Unstructured {
	policy := buildBoxNetworkPolicySpec(d, spec.GatekeeperEgressPort, spec.ControlPlanePodCIDRs)
	return &unstructured.Unstructured{Object: map[string]interface{}{"spec": map[string]interface{}{"networkPolicy": policy}}}
}

func newTestClient(t *testing.T, dynObjs []runtime.Object, kubeObjs []runtime.Object) (*Client, *dynamicfake.FakeDynamicClient, *kubefake.Clientset) {
	t.Helper()
	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds(), dynObjs...)
	kube := kubefake.NewSimpleClientset(kubeObjs...)
	stampConfigMapUIDs(kube)
	c := &Client{
		dynamicClient: dyn,
		kubeClient:    kube,
		namespace:     testNamespace, naming: testNaming(), labels: testLabels(), runtime: testRuntime(),
		Deployment:               testDeployment(),
		Plain:                    true,
		NetworkPolicyEnforced:    true,
		NodeEgressPolicyEnforced: true,
		poolAgents:               testPoolAgents{},
	}
	return c, dyn, kube
}

// stampConfigMapUIDs assigns metadata.uid on ConfigMap create, as a real API
// server does. An empty-UID ownerReference is dangling.
func stampConfigMapUIDs(kube *kubefake.Clientset) {
	kube.PrependReactor("create", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		create, ok := action.(ktesting.CreateAction)
		if !ok {
			return false, nil, nil
		}
		cm, ok := create.GetObject().(*corev1.ConfigMap)
		if !ok || cm.UID != "" {
			return false, nil, nil
		}
		cm.UID = types.UID(cm.Name + "-uid")
		return false, nil, nil
	})
}

func newPodObject(name string, uid types.UID, phase corev1.PodPhase, podIP string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNamespace,
			UID:       uid,
			Labels:    map[string]string{testLabels().BoxIDLabel: name},
		},
		Status: corev1.PodStatus{
			Phase: phase,
			PodIP: podIP,
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: sandboxContainerName}},
		},
	}
}

func podCondition(condType corev1.PodConditionType, status corev1.ConditionStatus) corev1.PodCondition {
	return podConditionAt(condType, status, time.Now())
}

func podConditionAt(condType corev1.PodConditionType, status corev1.ConditionStatus, transitionTime time.Time) corev1.PodCondition {
	return corev1.PodCondition{
		Type:               condType,
		Status:             status,
		Reason:             "Test",
		Message:            "test",
		LastTransitionTime: metav1.NewTime(transitionTime),
	}
}

func testNaming() sandbox.Naming {
	return sandbox.Naming{LabelDomain: "sandbox.example.test", KeyPrefix: "box", SandboxPrefix: "bx-", CompanionPrefix: "gk-", HostPrefix: "box-", WarmPoolPrefix: "example-warmpool-", ObjectPrefix: "example-", KeyLabel: "box-id", DiskVolume: "box-disk", AgentBoxHeader: "Example-Box-Id", AgentEpochHeader: "Example-Claim-Epoch"}
}

func testDeployment() Deployment {
	return Deployment{
		Gatekeeper:              PeerRef{Namespace: "example", Labels: map[string]string{"app.kubernetes.io/name": "example-gatekeeper"}},
		ControlPlane:            PeerRef{Namespace: "example", Labels: map[string]string{"app.kubernetes.io/name": "example"}},
		CompanionConfigMap:      "example-gatekeeper-companion",
		MLDSACompanionConfigMap: "example-gatekeeper-companion-mldsa",
		RestrictedCompanions:    map[string]string{"model-only": "companion-model", "allowlist": "companion-allowlist"},
	}
}

func testLabels() LabelKeys { return NewLabelKeys(testNaming()) }

func testRuntime() sandbox.Runtime {
	return sandbox.Runtime{
		SourceDir: "/usr/local/bin", MountDir: "/opt/example/bin", SeedDir: "/example-runtime-seed", RunDir: "/run/example", CacheDir: "/var/cache/example",
		Files: []sandbox.RuntimeFile{
			{Name: "harness"}, {Name: "tini", Optional: true}, {Name: "entrypoint.sh"}, {Name: "cloud-cli", Optional: true}, {Name: "sh"},
			{Name: "files-mcp"}, {Name: "pages-mcp"}, {Name: "uploads-mcp", Optional: true}, {Name: "skills-mcp"},
			{Name: "sandbox-init", Optional: true}, {Name: "claude"},
		},
		WorkspaceFiles: []sandbox.RuntimeFile{{Name: "motte-jj", Optional: true}, {Name: "ward", Optional: true}},
	}
}

func newBoxID() string { return typeid.Must(typeid.WithPrefix("box")).String() }

func testBoxToken(key []byte, boxID string) string {
	if len(key) == 0 {
		return ""
	}
	return hex.EncodeToString(append(slices.Clone(key), boxID...))
}

type testPoolAgents struct{}

func (testPoolAgents) NewSeed() (sandbox.Secret, error) {
	seed := make([]byte, 32)
	_, err := rand.Read(seed)
	return sandbox.Secret(seed), err
}

func (testPoolAgents) Derive(seed sandbox.Secret) (sandbox.PoolAgentMaterial, error) {
	sum := sha256.Sum256(seed.Reveal())
	return sandbox.PoolAgentMaterial{
		Cert: []byte("cert-" + hex.EncodeToString(sum[:4])), Key: []byte("key-" + hex.EncodeToString(sum[4:8])), TokenSHA256: sum[8:],
		Access: sandbox.AgentAccess{Pin: sum, Token: sandbox.Secret(sum[16:])},
	}, nil
}

func injectRuntimeFiles() []string {
	var names []string
	for _, f := range testRuntime().Files {
		names = append(names, f.Name)
	}
	return names
}

func testPod() podShape { return podShape{testLabels(), testRuntime()} }

func testSandboxName(boxID string) (string, error) {
	return testNaming().SandboxName(sandbox.Key(boxID))
}

func testCompanionName(boxID string) (string, error) {
	return testNaming().CompanionName(sandbox.Key(boxID))
}

func neonEnv(project string) map[string]string {
	return map[string]string{"GATEKEEPER_NEON_PROJECT": project}
}

func testReadiness() sandbox.HTTPProbe { return sandbox.HTTPProbe{Port: 4096, Path: "/health"} }
