package cluster

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/majorcontext/dungeon/sandbox"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"
)

func mustCompanionName(t *testing.T, boxID string) string {
	t.Helper()
	name, err := testCompanionName(boxID)
	if err != nil {
		t.Fatalf("testCompanionName(%q): %v", boxID, err)
	}
	return name
}

func gatekeeperTemplateConfigMap(t *testing.T) *corev1.ConfigMap {
	t.Helper()
	tmpl := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{
				"app.kubernetes.io/name": "example-gatekeeper",
				gatekeeperInstanceLabel:  "example-gatekeeper",
			},
			Annotations: map[string]string{
				"cluster-autoscaler.kubernetes.io/safe-to-evict": "false",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "gatekeeper",
				Ports: []corev1.ContainerPort{{ContainerPort: 3128}},
				Env:   []corev1.EnvVar{{Name: gatekeeperTokenEnvName}, {Name: "GATEKEEPER_NEON_PROJECT"}, {Name: "GATEKEEPER_MOTTE_USER_TOKEN"}},
				Lifecycle: &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{
					Sleep: &corev1.SleepAction{Seconds: 15},
				}},
			}},
			TerminationGracePeriodSeconds: ptr.To(int64(60)),
			Affinity: &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{TopologyKey: "topology.kubernetes.io/zone"}},
			}},
			Volumes: []corev1.Volume{{Name: gatekeeperConfigVolumeName, VolumeSource: chartConfigVolume()}},
		},
	}
	raw, err := yaml.Marshal(tmpl)
	if err != nil {
		t.Fatalf("marshal gatekeeper companion template fixture: %v", err)
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: testDeployment().CompanionConfigMap, Namespace: testDeployment().Gatekeeper.Namespace},
		Data:       map[string]string{gatekeeperCompanionTemplateKey: string(raw), gatekeeperCompanionConfigKey: "listen: :3128\n"},
	}
}

func newGatekeeperTestClient(t *testing.T, key []byte, kubeObjs ...runtime.Object) (*Client, *kubefake.Clientset) {
	t.Helper()
	for _, o := range kubeObjs {
		if d, ok := o.(*appsv1.Deployment); ok {
			d.UID = types.UID(d.Name)
		}
	}
	kube := kubefake.NewSimpleClientset(kubeObjs...)
	kube.PrependReactor("create", "services", func(action ktesting.Action) (bool, runtime.Object, error) {
		create, ok := action.(ktesting.CreateAction)
		if !ok {
			return false, nil, nil
		}
		svc, ok := create.GetObject().(*corev1.Service)
		if !ok {
			return false, nil, nil
		}
		svc.Spec.ClusterIP = "10.9.0.7"
		return false, nil, nil
	})
	kube.PrependReactor("create", "deployments", func(a ktesting.Action) (bool, runtime.Object, error) {
		d := a.(ktesting.CreateAction).GetObject().(*appsv1.Deployment)
		d.UID = types.UID(newBoxID())
		return false, nil, nil
	})
	return &Client{kubeClient: kube, namespace: testNamespace, naming: testNaming(), labels: testLabels(), Deployment: testDeployment(), GatekeeperBoxTokenKey: key, NodeEgressPolicyEnforced: true, gatekeeperBoxToken: testBoxToken}, kube
}

func failGatekeeperNamespaceCalls(t *testing.T, kube *kubefake.Clientset) {
	t.Helper()
	kube.PrependReactor("*", "*", func(action ktesting.Action) (bool, runtime.Object, error) {
		if action.GetNamespace() == testDeployment().Gatekeeper.Namespace {
			t.Fatalf("unexpected %s %s in namespace %q with an empty key", action.GetVerb(), action.GetResource().Resource, testDeployment().Gatekeeper.Namespace)
		}
		return false, nil, nil
	})
}

func assertCompanionHA(t *testing.T, dep *appsv1.Deployment) {
	t.Helper()
	if got := dep.Spec.Replicas; got == nil || *got != gatekeeperCompanionReplicas {
		t.Fatalf("deployment replicas = %v, want %d", got, gatekeeperCompanionReplicas)
	}
	spec := dep.Spec.Template.Spec
	anti := spec.Affinity.PodAntiAffinity
	if anti == nil || len(anti.RequiredDuringSchedulingIgnoredDuringExecution) != 1 ||
		len(anti.PreferredDuringSchedulingIgnoredDuringExecution) != 1 ||
		anti.PreferredDuringSchedulingIgnoredDuringExecution[0].PodAffinityTerm.TopologyKey != corev1.LabelHostname {
		t.Fatalf("pod anti-affinity = %+v, want one preferred hostname term", anti)
	}
	if ru := dep.Spec.Strategy.RollingUpdate; ru == nil || ru.MaxUnavailable.IntValue() != 0 || ru.MaxSurge.IntValue() != 1 {
		t.Fatalf("strategy = %+v, want maxUnavailable 0 maxSurge 1", dep.Spec.Strategy)
	}
	if spec.TerminationGracePeriodSeconds == nil || *spec.TerminationGracePeriodSeconds != 60 ||
		spec.Containers[0].Lifecycle == nil || spec.Containers[0].Lifecycle.PreStop.Sleep.Seconds != 15 {
		t.Fatalf("grace/preStop = %v/%+v, want 60s and a 15s sleep", spec.TerminationGracePeriodSeconds, spec.Containers[0].Lifecycle)
	}
}

func assertGatekeeperGone(t *testing.T, kube *kubefake.Clientset, boxID string) {
	t.Helper()
	ctx := context.Background()
	name := mustCompanionName(t, boxID)
	if _, err := kube.AppsV1().Deployments(testDeployment().Gatekeeper.Namespace).Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("deployment %q still exists (err=%v)", name, err)
	}
	var uid types.UID
	for _, a := range kube.Actions() {
		if d, ok := a.(ktesting.DeleteAction); ok && d.GetResource().Resource == "deployments" && d.GetDeleteOptions().Preconditions != nil {
			uid = *d.GetDeleteOptions().Preconditions.UID
		}
	}
	owned := func(refs []metav1.OwnerReference) bool { return len(refs) == 1 && refs[0].UID == uid }
	if svc, err := kube.CoreV1().Services(testDeployment().Gatekeeper.Namespace).Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) && !owned(svc.OwnerReferences) {
		t.Fatalf("service %q still exists unowned (err=%v)", name, err)
	}
	if sec, err := kube.CoreV1().Secrets(testDeployment().Gatekeeper.Namespace).Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) && !owned(sec.OwnerReferences) {
		t.Fatalf("secret %q still exists unowned (err=%v)", name, err)
	}
	if pdb, err := kube.PolicyV1().PodDisruptionBudgets(testDeployment().Gatekeeper.Namespace).Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) && !owned(pdb.OwnerReferences) {
		t.Fatalf("poddisruptionbudget %q still exists unowned (err=%v)", name, err)
	}
	if _, err := kube.NetworkingV1().NetworkPolicies(testDeployment().Gatekeeper.Namespace).Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("networkpolicy %q still exists (err=%v)", name, err)
	}
}

func gatekeeperActionRecorder(kube *kubefake.Clientset) *[]string {
	log := &[]string{}
	var mu sync.Mutex
	kube.PrependReactor("*", "*", func(action ktesting.Action) (bool, runtime.Object, error) {
		if action.GetNamespace() != testDeployment().Gatekeeper.Namespace {
			return false, nil, nil
		}
		if verb := action.GetVerb(); verb == "create" || verb == "delete" {
			mu.Lock()
			defer mu.Unlock()
			*log = append(*log, verb+" "+action.GetResource().Resource)
		}
		return false, nil, nil
	})
	return log
}

func gatekeeperTokenEnvRefs(spec corev1.PodSpec) []corev1.EnvVar {
	var refs []corev1.EnvVar
	for _, ctr := range spec.Containers {
		for _, e := range ctr.Env {
			if e.Name == gatekeeperTokenEnvName {
				refs = append(refs, e)
			}
		}
	}
	return refs
}

func TestGatekeeperCompanion(t *testing.T) {
	key := []byte("gatekeeper-hmac-key")
	ctx := context.Background()

	t.Run("ensure creates secret deployment and service", func(t *testing.T) {
		boxID := newBoxID()
		name := mustCompanionName(t, boxID)
		c, kube := newGatekeeperTestClient(t, key, gatekeeperTemplateConfigMap(t))

		ip, err := c.EnsureGatekeeper(ctx, boxID, neonEnv(""), sandbox.Fence{})
		if err != nil {
			t.Fatalf("EnsureGatekeeper: %v", err)
		}
		if ip != "10.9.0.7" {
			t.Fatalf("EnsureGatekeeper ip = %q, want 10.9.0.7", ip)
		}

		secret, err := kube.CoreV1().Secrets(testDeployment().Gatekeeper.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get %s secret: %v", name, err)
		}
		if want := testBoxToken(key, boxID); secret.StringData["token"] != want || secret.Labels[testLabels().BoxIDLabel] != boxID {
			t.Fatalf("secret token=%q labels=%v, want token=%q and label %s=%s", secret.StringData["token"], secret.Labels, want, testLabels().BoxIDLabel, boxID)
		}

		dep, err := kube.AppsV1().Deployments(testDeployment().Gatekeeper.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get %s deployment: %v", name, err)
		}
		assertCompanionHA(t, dep)
		podLabels := dep.Spec.Template.Labels
		if podLabels[testLabels().BoxIDLabel] != boxID || podLabels["app.kubernetes.io/name"] != "example-gatekeeper" {
			t.Fatalf("pod labels = %v, want box-id %s and name %q", podLabels, boxID, "example-gatekeeper")
		}
		if _, ok := podLabels[gatekeeperInstanceLabel]; ok {
			t.Fatalf("pod labels = %v, want %s stripped", podLabels, gatekeeperInstanceLabel)
		}
		if got := dep.Spec.Template.Annotations["cluster-autoscaler.kubernetes.io/safe-to-evict"]; got != "false" {
			t.Fatalf("pod safe-to-evict annotation = %q, want false", got)
		}
		refs := gatekeeperTokenEnvRefs(dep.Spec.Template.Spec)
		if len(refs) != 1 {
			t.Fatalf("token env refs = %d, want 1", len(refs))
		}
		for _, e := range refs {
			if e.ValueFrom == nil || e.ValueFrom.SecretKeyRef == nil ||
				e.ValueFrom.SecretKeyRef.Name != name || e.ValueFrom.SecretKeyRef.Key != "token" {
				t.Fatalf("env %s secretKeyRef = %+v, want %s/token", e.Name, e.ValueFrom, name)
			}
		}

		svc, err := kube.CoreV1().Services(testDeployment().Gatekeeper.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get %s service: %v", name, err)
		}
		if svc.Spec.Selector[testLabels().BoxIDLabel] != boxID || svc.Spec.Selector["app.kubernetes.io/name"] != "example-gatekeeper" {
			t.Fatalf("service selector = %v, want box-id %s and name %q", svc.Spec.Selector, boxID, "example-gatekeeper")
		}
		if len(svc.Spec.Ports) != 1 || svc.Spec.Ports[0].Port != 3128 || svc.Spec.Ports[0].TargetPort.IntValue() != 3128 {
			t.Fatalf("service ports = %+v, want one port 3128", svc.Spec.Ports)
		}

		pdb, err := kube.PolicyV1().PodDisruptionBudgets(testDeployment().Gatekeeper.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get %s poddisruptionbudget: %v", name, err)
		}
		if pdb.Labels[testLabels().BoxIDLabel] != boxID {
			t.Fatalf("poddisruptionbudget labels = %v, want box-id %s", pdb.Labels, boxID)
		}
		if pdb.Spec.MaxUnavailable == nil || pdb.Spec.MaxUnavailable.IntValue() != 1 {
			t.Fatalf("poddisruptionbudget maxUnavailable = %v, want 1", pdb.Spec.MaxUnavailable)
		}
		if pdb.Spec.Selector == nil || pdb.Spec.Selector.MatchLabels[testLabels().BoxIDLabel] != boxID ||
			pdb.Spec.Selector.MatchLabels["app.kubernetes.io/name"] != "example-gatekeeper" {
			t.Fatalf("poddisruptionbudget selector = %v, want box-id %s and name %q", pdb.Spec.Selector, boxID, "example-gatekeeper")
		}

		if _, err := kube.NetworkingV1().NetworkPolicies(testDeployment().Gatekeeper.Namespace).Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("get %s networkpolicy: err = %v, want a NotFound error", name, err)
		}
	})

	t.Run("ensure converges an existing single-replica companion", func(t *testing.T) {
		boxID := newBoxID()
		name := mustCompanionName(t, boxID)
		one, zero := int32(1), intstr.FromInt(0)
		old := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testDeployment().Gatekeeper.Namespace, Labels: testLabels().gatekeeperSelector(testDeployment().Gatekeeper.Labels, boxID)},
			Spec:       appsv1.DeploymentSpec{Replicas: &one},
		}
		oldPDB := &policyv1.PodDisruptionBudget{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testDeployment().Gatekeeper.Namespace},
			Spec:       policyv1.PodDisruptionBudgetSpec{MaxUnavailable: &zero},
		}
		c, kube := newGatekeeperTestClient(t, key, gatekeeperTemplateConfigMap(t), old, oldPDB)

		for range 2 {
			if _, err := c.EnsureGatekeeper(ctx, boxID, neonEnv(""), sandbox.Fence{}); err != nil {
				t.Fatalf("EnsureGatekeeper: %v", err)
			}
		}
		dep, err := kube.AppsV1().Deployments(testDeployment().Gatekeeper.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get %s deployment: %v", name, err)
		}
		if got := dep.Spec.Replicas; got == nil || *got != gatekeeperCompanionReplicas {
			t.Fatalf("replicas = %v, want %d", got, gatekeeperCompanionReplicas)
		}
		if dep.Spec.Template.Spec.Affinity == nil || dep.Spec.Template.Spec.Affinity.PodAntiAffinity == nil {
			t.Fatalf("existing companion got no pod anti-affinity: %+v", dep.Spec.Template.Spec.Affinity)
		}
		if ru := dep.Spec.Strategy.RollingUpdate; ru == nil || ru.MaxUnavailable.IntValue() != 0 || ru.MaxSurge.IntValue() != 1 {
			t.Fatalf("strategy = %+v, want maxUnavailable 0 maxSurge 1", dep.Spec.Strategy)
		}
		pdb, err := kube.PolicyV1().PodDisruptionBudgets(testDeployment().Gatekeeper.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get %s poddisruptionbudget: %v", name, err)
		}
		if pdb.Spec.MaxUnavailable == nil || pdb.Spec.MaxUnavailable.IntValue() != 1 {
			t.Fatalf("poddisruptionbudget maxUnavailable = %v, want 1", pdb.Spec.MaxUnavailable)
		}
	})

	t.Run("ensure reports a forbidden converge patch and leaves the existing companion as is", func(t *testing.T) {
		boxID := newBoxID()
		name := mustCompanionName(t, boxID)
		one := int32(1)
		old := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testDeployment().Gatekeeper.Namespace, Labels: testLabels().gatekeeperSelector(testDeployment().Gatekeeper.Labels, boxID)},
			Spec:       appsv1.DeploymentSpec{Replicas: &one},
		}
		c, kube := newGatekeeperTestClient(t, key, gatekeeperTemplateConfigMap(t), old)
		kube.PrependReactor("patch", "*", func(action ktesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewForbidden(action.GetResource().GroupResource(), name, errors.New("no patch verb"))
		})

		if _, err := c.EnsureGatekeeper(ctx, boxID, neonEnv(""), sandbox.Fence{}); err == nil {
			t.Fatalf("EnsureGatekeeper with a forbidden patch = nil error, want the Neon project converge failure")
		}
		dep, err := kube.AppsV1().Deployments(testDeployment().Gatekeeper.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get %s deployment: %v", name, err)
		}
		if got := dep.Spec.Replicas; got == nil || *got != 1 {
			t.Fatalf("replicas = %v, want the existing 1 left as is", got)
		}
	})

	t.Run("ensure creates no networkpolicy, delete still removes a pre-existing one last", func(t *testing.T) {
		boxID := newBoxID()
		name := mustCompanionName(t, boxID)
		c, kube := newGatekeeperTestClient(t, key, gatekeeperTemplateConfigMap(t))
		log := gatekeeperActionRecorder(kube)

		if _, err := c.EnsureGatekeeper(ctx, boxID, neonEnv(""), sandbox.Fence{}); err != nil {
			t.Fatalf("EnsureGatekeeper: %v", err)
		}
		if len(*log) != 4 || (*log)[0] != "create deployments" ||
			!slices.Equal(slices.Sorted(slices.Values((*log)[1:])), []string{"create poddisruptionbudgets", "create secrets", "create services"}) {
			t.Fatalf("creates = %v, want the deployment first, then the PDB, service and secret", *log)
		}

		seeded := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testDeployment().Gatekeeper.Namespace}}
		if _, err := kube.NetworkingV1().NetworkPolicies(testDeployment().Gatekeeper.Namespace).Create(ctx, seeded, metav1.CreateOptions{}); err != nil {
			t.Fatalf("seed pre-existing networkpolicy %q: %v", name, err)
		}

		*log = nil
		if err := c.DeleteGatekeeper(ctx, boxID, sandbox.OperatorFence(0)); err != nil {
			t.Fatalf("DeleteGatekeeper: %v", err)
		}
		wantDelete := []string{"delete deployments", "delete networkpolicies"}
		if !slices.Equal(*log, wantDelete) {
			t.Fatalf("delete order = %v, want %v", *log, wantDelete)
		}
		if _, err := kube.NetworkingV1().NetworkPolicies(testDeployment().Gatekeeper.Namespace).Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("get %s networkpolicy: err = %v, want a NotFound error after delete", name, err)
		}
	})

	t.Run("ensure twice is idempotent", func(t *testing.T) {
		boxID := newBoxID()
		c, kube := newGatekeeperTestClient(t, key, gatekeeperTemplateConfigMap(t))

		first, err := c.EnsureGatekeeper(ctx, boxID, neonEnv(""), sandbox.Fence{})
		if err != nil {
			t.Fatalf("first EnsureGatekeeper: %v", err)
		}
		second, err := c.EnsureGatekeeper(ctx, boxID, neonEnv(""), sandbox.Fence{})
		if err != nil {
			t.Fatalf("second EnsureGatekeeper: %v", err)
		}
		if first != second {
			t.Fatalf("cluster IP changed across repeat calls: %q then %q", first, second)
		}

		deps, err := kube.AppsV1().Deployments(testDeployment().Gatekeeper.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list deployments: %v", err)
		}
		if len(deps.Items) != 1 {
			t.Fatalf("deployment count = %d, want exactly 1", len(deps.Items))
		}
		svcs, err := kube.CoreV1().Services(testDeployment().Gatekeeper.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list services: %v", err)
		}
		if len(svcs.Items) != 1 {
			t.Fatalf("service count = %d, want exactly 1", len(svcs.Items))
		}
		secrets, err := kube.CoreV1().Secrets(testDeployment().Gatekeeper.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list secrets: %v", err)
		}
		if len(secrets.Items) != 1 {
			t.Fatalf("secret count = %d, want exactly 1", len(secrets.Items))
		}
		netpols, err := kube.NetworkingV1().NetworkPolicies(testDeployment().Gatekeeper.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list networkpolicies: %v", err)
		}
		if len(netpols.Items) != 0 {
			t.Fatalf("networkpolicy count = %d, want exactly 0", len(netpols.Items))
		}
	})

	t.Run("ensure returns a pre-existing service's own ClusterIP", func(t *testing.T) {
		boxID := newBoxID()
		name := mustCompanionName(t, boxID)
		c, _ := newGatekeeperTestClient(t, key, gatekeeperTemplateConfigMap(t), &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testDeployment().Gatekeeper.Namespace}, Spec: corev1.ServiceSpec{ClusterIP: "10.9.0.8"}})
		if ip, err := c.EnsureGatekeeper(ctx, boxID, neonEnv(""), sandbox.Fence{}); err != nil {
			t.Fatalf("EnsureGatekeeper: %v", err)
		} else if ip != "10.9.0.8" {
			t.Fatalf("EnsureGatekeeper ip = %q, want the pre-existing service's own 10.9.0.8", ip)
		}
	})

	t.Run("ensure refuses a terminating pre-existing service", func(t *testing.T) {
		boxID := newBoxID()
		name := mustCompanionName(t, boxID)
		now := metav1.Now()
		c, _ := newGatekeeperTestClient(t, key, gatekeeperTemplateConfigMap(t), &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         testDeployment().Gatekeeper.Namespace,
				DeletionTimestamp: &now,
				Finalizers:        []string{"kubernetes"},
			},
			Spec: corev1.ServiceSpec{ClusterIP: "10.9.0.9"},
		})

		if _, err := c.EnsureGatekeeper(ctx, boxID, neonEnv(""), sandbox.Fence{}); err == nil {
			t.Fatalf("EnsureGatekeeper = nil error, want an error for a service with a DeletionTimestamp")
		}
	})

	t.Run("empty key creates nothing", func(t *testing.T) {
		boxID := newBoxID()
		c, kube := newGatekeeperTestClient(t, nil, gatekeeperTemplateConfigMap(t))
		failGatekeeperNamespaceCalls(t, kube)

		ip, err := c.EnsureGatekeeper(ctx, boxID, neonEnv(""), sandbox.Fence{})
		if err != nil {
			t.Fatalf("EnsureGatekeeper: %v", err)
		}
		if ip != "" {
			t.Fatalf("EnsureGatekeeper ip = %q, want \"\" with an empty key", ip)
		}

		if err := c.DeleteGatekeeper(ctx, boxID, sandbox.OperatorFence(0)); err != nil {
			t.Fatalf("DeleteGatekeeper: %v, want nil with an empty key", err)
		}

		boxIDs, err := c.ListGatekeepers(ctx)
		if err != nil || boxIDs != nil {
			t.Fatalf("ListGatekeepers = %v, %v, want nil, nil with an empty key", boxIDs, err)
		}
	})

	t.Run("missing template configmap errors", func(t *testing.T) {
		boxID := newBoxID()
		c, kube := newGatekeeperTestClient(t, key)

		_, err := c.EnsureGatekeeper(ctx, boxID, neonEnv(""), sandbox.Fence{})
		if err == nil || !strings.Contains(err.Error(), "gatekeeper companion template not found") {
			t.Fatalf("EnsureGatekeeper error = %v, want it to contain %q", err, "gatekeeper companion template not found")
		}
		deps, err := kube.AppsV1().Deployments(testDeployment().Gatekeeper.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list deployments: %v", err)
		}
		if len(deps.Items) != 0 {
			t.Fatalf("missing template still created %d deployment(s)", len(deps.Items))
		}
		secrets, err := kube.CoreV1().Secrets(testDeployment().Gatekeeper.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list secrets: %v", err)
		}
		if len(secrets.Items) != 0 {
			t.Fatalf("missing template still created %d secret(s)", len(secrets.Items))
		}
	})

	t.Run("delete removes the deployment and is idempotent", func(t *testing.T) {
		boxID := newBoxID()
		c, kube := newGatekeeperTestClient(t, key, gatekeeperTemplateConfigMap(t))
		if _, err := c.EnsureGatekeeper(ctx, boxID, neonEnv(""), sandbox.Fence{}); err != nil {
			t.Fatalf("EnsureGatekeeper: %v", err)
		}

		if err := c.DeleteGatekeeper(ctx, boxID, sandbox.OperatorFence(0)); err != nil {
			t.Fatalf("first DeleteGatekeeper: %v", err)
		}
		assertGatekeeperGone(t, kube, boxID)

		if err := c.DeleteGatekeeper(ctx, boxID, sandbox.OperatorFence(0)); err != nil {
			t.Fatalf("second DeleteGatekeeper: want nil (already gone), got %v", err)
		}
	})

	t.Run("a failed secret create still leaves a deployment the reaper can see", func(t *testing.T) {
		boxID := newBoxID()
		c, kube := newGatekeeperTestClient(t, key, gatekeeperTemplateConfigMap(t))
		kube.PrependReactor("create", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewInternalError(errors.New("secret create failed"))
		})

		if _, err := c.EnsureGatekeeper(ctx, boxID, neonEnv(""), sandbox.Fence{}); err == nil {
			t.Fatalf("EnsureGatekeeper = nil error, want an error from the failed secret create")
		}

		boxIDs, err := c.ListGatekeepers(ctx)
		if err != nil {
			t.Fatalf("ListGatekeepers: %v", err)
		}
		if !slices.Contains(boxIDs, boxID) {
			t.Fatalf("ListGatekeepers = %v, want it to contain %q despite the failed secret create", boxIDs, boxID)
		}
	})

	t.Run("list returns only box-labeled companions, sorted", func(t *testing.T) {
		boxA, boxB := newBoxID(), newBoxID()
		want := []string{boxA, boxB}
		sort.Strings(want)
		c, kube := newGatekeeperTestClient(t, key, gatekeeperTemplateConfigMap(t))
		if _, err := c.EnsureGatekeeper(ctx, boxB, neonEnv(""), sandbox.Fence{}); err != nil {
			t.Fatalf("EnsureGatekeeper(boxB): %v", err)
		}
		if _, err := c.EnsureGatekeeper(ctx, boxA, neonEnv(""), sandbox.Fence{}); err != nil {
			t.Fatalf("EnsureGatekeeper(boxA): %v", err)
		}
		unlabeled := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "example-gatekeeper", Namespace: testDeployment().Gatekeeper.Namespace}}
		if _, err := kube.AppsV1().Deployments(testDeployment().Gatekeeper.Namespace).Create(ctx, unlabeled, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create unlabeled gatekeeper deployment: %v", err)
		}

		got, err := c.ListGatekeepers(ctx)
		if err != nil {
			t.Fatalf("ListGatekeepers: %v", err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("ListGatekeepers = %v, want %v", got, want)
		}
	})
}

func companionDeployment(t *testing.T, boxID string, availableReplicas int32) *appsv1.Deployment {
	t.Helper()
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      mustCompanionName(t, boxID),
			Namespace: testDeployment().Gatekeeper.Namespace,
			Labels:    map[string]string{testLabels().BoxIDLabel: boxID},
		},
		Status: appsv1.DeploymentStatus{AvailableReplicas: availableReplicas},
	}
}

func TestGatekeeperReady(t *testing.T) {
	key := []byte("gatekeeper-hmac-key")
	ctx := context.Background()

	t.Run("empty key reports ready with no calls", func(t *testing.T) {
		boxID := newBoxID()
		c, kube := newGatekeeperTestClient(t, nil)
		failGatekeeperNamespaceCalls(t, kube)

		if ready, err := c.GatekeeperReady(ctx, boxID, sandbox.CompanionDefault); err != nil || !ready {
			t.Fatalf("GatekeeperReady = (%v, %v), want (true, nil) with an empty key", ready, err)
		}
		unverified, _ := newGatekeeperTestClient(t, key)
		unverified.NodeEgressPolicyEnforced = false
		for _, c := range []*Client{c, unverified} {
			for _, mode := range append(restrictedModes, "unregistered") {
				if ready, err := c.GatekeeperReady(ctx, boxID, sandbox.CompanionTemplate(mode)); ready || !errors.Is(err, ErrRestrictedUnavailable) {
					t.Fatalf("%s GatekeeperReady = (%v, %v), want ErrRestrictedUnavailable without a key or a verified site", mode, ready, err)
				}
			}
		}
	})

	for _, mode := range restrictedModes {
		t.Run(mode, func(t *testing.T) { gatekeeperReadyRows(t, key, mode) })
	}
}

func gatekeeperReadyRows(t *testing.T, key []byte, mode string) {
	ctx := context.Background()
	runs := func(m string) func(*appsv1.Deployment) {
		return func(d *appsv1.Deployment) {
			d.Spec.Template.Labels = map[string]string{testLabels().GatekeeperModeLabel: m}
		}
	}
	restricted, other := sandbox.CompanionTemplate(mode), otherRestricted(mode)
	for _, tc := range []struct {
		name      string
		deploy    bool
		sameBox   bool
		replicas  int32
		tmpl      sandbox.CompanionTemplate
		mutate    func(*appsv1.Deployment)
		wantReady bool
	}{
		{"no companion deployment reports not ready", false, true, 0, sandbox.CompanionDefault, nil, false},
		{"zero available replicas reports not ready", true, true, 0, sandbox.CompanionDefault, nil, false},
		{"an available replica reports ready", true, true, 1, sandbox.CompanionDefault, nil, true},
		{"another box's ready companion never reports this box ready", true, false, 1, sandbox.CompanionDefault, nil, false},
		{"a ready companion of the mode reports it ready", true, true, 1, restricted, runs(mode), true},
		{"a ready default companion never reports a restricted one ready", true, true, 1, restricted, nil, false},
		{"a ready restricted companion never reports a default one ready", true, true, 1, sandbox.CompanionDefault, runs(mode), false},
		{"a ready companion of another restricted mode never reports this one ready", true, true, 1, restricted, runs(other), false},
		{"a spec change the controller has not observed reports not ready", true, true, 1, sandbox.CompanionDefault, func(d *appsv1.Deployment) { d.Generation = 2 }, false},
		{"pods of an earlier template still running report not ready", true, true, 1, sandbox.CompanionDefault, func(d *appsv1.Deployment) { d.Status.Replicas, d.Status.UpdatedReplicas = 3, 2 }, false},
		{"terminating pods report not ready", true, true, 1, sandbox.CompanionDefault, func(d *appsv1.Deployment) { d.Status.TerminatingReplicas = ptr.To[int32](1) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			boxID := newBoxID()
			var objs []runtime.Object
			if tc.deploy {
				target := boxID
				if !tc.sameBox {
					target = newBoxID()
				}
				d := companionDeployment(t, target, tc.replicas)
				if tc.mutate != nil {
					tc.mutate(d)
				}
				objs = append(objs, d)
			}

			c, _ := newGatekeeperTestClient(t, key, objs...)

			ready, err := c.GatekeeperReady(ctx, boxID, tc.tmpl)
			if err != nil {
				t.Fatalf("GatekeeperReady: %v", err)
			}
			if ready != tc.wantReady {
				t.Fatalf("GatekeeperReady = %v, want %v", ready, tc.wantReady)
			}
		})
	}

	t.Run("a terminating pod reports not ready where the status does not count them", func(t *testing.T) {
		boxID, now := newBoxID(), metav1.Now()
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "old", Namespace: testDeployment().Gatekeeper.Namespace, Labels: map[string]string{testLabels().BoxIDLabel: boxID}, DeletionTimestamp: &now, Finalizers: []string{"hold"}}}
		c, _ := newGatekeeperTestClient(t, key, companionDeployment(t, boxID, 1), pod)
		if ready, err := c.GatekeeperReady(ctx, boxID, sandbox.CompanionDefault); err != nil || ready {
			t.Fatalf("GatekeeperReady = (%v, %v), want not ready while a pod terminates", ready, err)
		}
	})

	t.Run("a failed list propagates an error", func(t *testing.T) {
		boxID := newBoxID()
		c, kube := newGatekeeperTestClient(t, key)
		kube.PrependReactor("list", "deployments", func(action ktesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewInternalError(errors.New("list failed"))
		})

		if _, err := c.GatekeeperReady(ctx, boxID, sandbox.CompanionDefault); err == nil {
			t.Fatal("GatekeeperReady = nil error, want an error from the failed list")
		}
	})
}

func TestEnsureGatekeeper_SetsNeonProjectEnv(t *testing.T) {
	ctx := context.Background()
	key := []byte("gatekeeper-hmac-key")
	neonProjectEnv := func(dep *appsv1.Deployment) []string {
		var got []string
		for _, ctr := range dep.Spec.Template.Spec.Containers {
			for _, e := range ctr.Env {
				if e.Name == "GATEKEEPER_NEON_PROJECT" {
					got = append(got, e.Value)
				}
			}
		}
		return got
	}
	existing := func(name, boxID string, env ...corev1.EnvVar) *appsv1.Deployment {
		one := int32(1)
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testDeployment().Gatekeeper.Namespace, Labels: testLabels().gatekeeperSelector(testDeployment().Gatekeeper.Labels, boxID)},
			Spec: appsv1.DeploymentSpec{
				Replicas: &one,
				Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "gatekeeper", Image: "gk:1", Env: env}}}},
			},
		}
	}
	tests := []struct {
		name    string
		project string
		seed    func(name, boxID string) *appsv1.Deployment
		want    string
	}{
		{"new companion gets the project", "proj-1", nil, "proj-1"},
		{"repo without a project gets an empty value", "", nil, ""},
		{"existing companion without the env converges", "proj-1", func(n, b string) *appsv1.Deployment { return existing(n, b) }, "proj-1"},
		{"existing companion with a project converges to none", "", func(n, b string) *appsv1.Deployment {
			return existing(n, b, corev1.EnvVar{Name: "GATEKEEPER_NEON_PROJECT", Value: "proj-1"})
		}, ""},
		{"existing companion with another project converges", "proj-2", func(n, b string) *appsv1.Deployment {
			return existing(n, b, corev1.EnvVar{Name: "GATEKEEPER_NEON_PROJECT", Value: "proj-1"})
		}, "proj-2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			boxID := newBoxID()
			name := mustCompanionName(t, boxID)
			objs := []runtime.Object{gatekeeperTemplateConfigMap(t)}
			if tt.seed != nil {
				objs = append(objs, tt.seed(name, boxID))
			}
			c, kube := newGatekeeperTestClient(t, key, objs...)
			if _, err := c.EnsureGatekeeper(ctx, boxID, neonEnv(tt.project), sandbox.Fence{}); err != nil {
				t.Fatalf("EnsureGatekeeper: %v", err)
			}
			dep, err := kube.AppsV1().Deployments(testDeployment().Gatekeeper.Namespace).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get deployment: %v", err)
			}
			if got := neonProjectEnv(dep); len(got) != 1 || got[0] != tt.want {
				t.Fatalf("%s values = %q, want exactly [%q]", "GATEKEEPER_NEON_PROJECT", got, tt.want)
			}
		})
	}
}

// The converge swaps the source of a token var and clears the other one. The
// failure it names: an unlisted box keeps its Secret reference, or a listed box
// keeps a literal beside the reference, which the API refuses.
func TestEnsureGatekeeper_ConvergeSwapsTheSourceOfAnEnvVar(t *testing.T) {
	ctx := context.Background()
	ref := &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "s"}, Key: "token"}}
	for _, tt := range []struct {
		name     string
		seed     corev1.EnvVar
		want     string
		wantFrom *corev1.EnvVarSource
	}{
		{"a reference becomes empty", corev1.EnvVar{ValueFrom: ref}, "", nil},
		{"a literal becomes a reference", corev1.EnvVar{Value: "x"}, sandbox.SecretRef("s", "token"), ref},
	} {
		t.Run(tt.name, func(t *testing.T) {
			boxID := newBoxID()
			name := mustCompanionName(t, boxID)
			one := int32(1)
			tt.seed.Name = "GATEKEEPER_MOTTE_USER_TOKEN"
			seed := &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testDeployment().Gatekeeper.Namespace, Labels: testLabels().gatekeeperSelector(testDeployment().Gatekeeper.Labels, boxID)},
				Spec:       appsv1.DeploymentSpec{Replicas: &one, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "gatekeeper", Image: "gk:1", Env: []corev1.EnvVar{tt.seed}}}}}},
			}
			c, kube := newGatekeeperTestClient(t, []byte("gatekeeper-hmac-key"), gatekeeperTemplateConfigMap(t), seed)
			if _, err := c.EnsureGatekeeper(ctx, boxID, map[string]string{"GATEKEEPER_MOTTE_USER_TOKEN": tt.want}, sandbox.Fence{}); err != nil {
				t.Fatalf("EnsureGatekeeper: %v", err)
			}
			dep, err := kube.AppsV1().Deployments(testDeployment().Gatekeeper.Namespace).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get deployment: %v", err)
			}
			got := dep.Spec.Template.Spec.Containers[0].Env[0]
			if !reflect.DeepEqual(got.ValueFrom, tt.wantFrom) || (tt.wantFrom == nil && got.Value != tt.want) || (tt.wantFrom != nil && got.Value != "") {
				t.Errorf("env after converge = %+v, want value %q and source %+v", got, tt.want, tt.wantFrom)
			}
		})
	}
}

func TestEnsureGatekeeper_ClaimsADependentOnlyWhenItHasNoOwner(t *testing.T) {
	for _, tt := range []struct {
		name        string
		owner       types.UID
		forbidRead  bool
		wantPatches int
		wantErr     error
	}{
		{"another deployment owns it", "other", false, 0, errForeignOwner},
		{"it has no owner", "", false, 1, nil},
		{"the current deployment owns it", "current", false, 0, nil},
		{"the Role forbids the read", "", true, 0, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, kube, boxID, d := ensuredCompanion(t, tt.forbidRead)
			secrets := kube.CoreV1().Secrets(testDeployment().Gatekeeper.Namespace)
			sec, _ := secrets.Get(t.Context(), mustCompanionName(t, boxID), metav1.GetOptions{})
			sec.ResourceVersion, sec.OwnerReferences = "9", nil
			if tt.owner != "" {
				sec.OwnerReferences = []metav1.OwnerReference{{Kind: "Deployment", UID: map[bool]types.UID{true: d.UID, false: tt.owner}[tt.owner == "current"]}}
			}
			_, _ = secrets.Update(t.Context(), sec, metav1.UpdateOptions{})
			var patches []string
			kube.PrependReactor("patch", "secrets", func(a ktesting.Action) (bool, runtime.Object, error) {
				patches = append(patches, string(a.(ktesting.PatchAction).GetPatch()))
				return false, nil, nil
			})
			if tt.forbidRead {
				kube.PrependReactor("get", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "s", errors.New("no get verb"))
				})
			}
			_, err := c.EnsureGatekeeper(t.Context(), boxID, neonEnv(""), sandbox.Fence{})
			if !errors.Is(err, tt.wantErr) || len(patches) != tt.wantPatches || (tt.wantPatches == 1 && !strings.Contains(patches[0], `"resourceVersion":"9"`)) {
				t.Fatalf("err = %v, patches = %q, want %v and %d patch fenced on resourceVersion 9", err, patches, tt.wantErr, tt.wantPatches)
			}
			if marked := dep(t, kube, boxID).Annotations[testLabels().GatekeeperDependentsOwnedAnnotation] == "true"; marked == tt.forbidRead && tt.wantErr == nil {
				t.Fatalf("deployment marked owned = %v after forbidRead = %v", marked, tt.forbidRead)
			}
		})
	}
}

func TestDeleteGatekeeper_ByNameDecisionUsesTheDeletedVersion(t *testing.T) {
	c, kube, boxID, d := ensuredCompanion(t, true)
	kube.PrependReactor("delete", "deployments", func(ktesting.Action) (bool, runtime.Object, error) {
		if d.Annotations[testLabels().GatekeeperDependentsOwnedAnnotation] == "true" {
			return false, nil, nil
		}
		d.Annotations[testLabels().GatekeeperDependentsOwnedAnnotation] = "true"
		_ = kube.Tracker().Update(appsv1.SchemeGroupVersion.WithResource("deployments"), d, testDeployment().Gatekeeper.Namespace)
		return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "deployments"}, "d", errors.New("changed"))
	})
	kube.PrependReactor("delete", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		t.Error("a delete of the marked version removed the secret by name")
		return false, nil, nil
	})
	_ = c.DeleteGatekeeper(t.Context(), boxID, sandbox.OperatorFence(1))
}
