// Package kubetest runs the cluster client against fake clientsets and plays
// the cluster controllers, so the kube driver can run the sandboxtest
// conformance suite without a cluster.
package kubetest

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/sandbox"
)

// Namespace is the workload namespace of the fake cluster.
const Namespace = "sandbox-test"

var (
	snapshotGVR = schema.GroupVersionResource{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshots"}
	metricsGVR  = schema.GroupVersionResource{Group: "metrics.k8s.io", Version: "v1beta1", Resource: "pods"}
	podGVR      = corev1.SchemeGroupVersion.WithResource("pods")
	eventGVR    = corev1.SchemeGroupVersion.WithResource("events")
	jobGVR      = batchv1.SchemeGroupVersion.WithResource("jobs")
	pvcGVR      = corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
	pvGVR       = corev1.SchemeGroupVersion.WithResource("persistentvolumes")
)

// Cluster is a fake cluster whose controllers run the pods of the runsc and plain profiles.
type Cluster struct {
	Client *cluster.Client
	Dyn    *dynamicfake.FakeDynamicClient
	Kube   *kubefake.Clientset
	t      *testing.T
	seq    atomic.Int64

	mu      sync.Mutex
	now     time.Time
	jobs    map[string]fakeJob
	strands map[string]bool
	task    func(args []string, env map[string]string) error
	publish func(ctx context.Context, attrs map[string]string) error
}

// RunTasks plays the container of every later task that has a boot Secret: run gets the command line and the
// boot env of the Job, and the Job succeeds when run returns nil and fails otherwise. Without it a task runs
// until it is failed.
func (c *Cluster) RunTasks(run func(args []string, env map[string]string) error) {
	c.mu.Lock()
	c.task = run
	c.mu.Unlock()
}

type fakeJob struct {
	created  time.Time
	deadline time.Duration
}

// New builds a fake cluster that runs the runsc profile.
func New(t *testing.T) *Cluster {
	c := build(t)
	c.Client.Runsc, c.Client.RunscNodeLabels = true, maps.Clone(NodePoolLabels)
	return c
}

func build(t *testing.T) *Cluster {
	t.Helper()
	kinds := map[schema.GroupVersionResource]string{
		snapshotGVR: "VolumeSnapshotList", metricsGVR: "PodMetricsList",
	}
	c := &Cluster{t: t, now: time.Unix(1_700_000_000, 0), jobs: map[string]fakeJob{}}
	c.Dyn = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), kinds)
	c.Kube = kubefake.NewSimpleClientset()
	c.Client = cluster.NewWithClients(c.Dyn, c.Kube, Namespace, Naming)
	c.Client.Placement = cluster.NodePlacement{MachineFamily: cluster.MachineFamilyC4A}
	c.Client.GatekeeperBoxTokenKey = []byte("kubetest")
	c.Client.SetGatekeeperBoxToken(boxToken)
	c.Client.SetPoolAgentProvisioner(PoolAgents)
	c.Client.SetReadiness(sandbox.HTTPProbe{Port: 4096, Path: "/health"})
	c.Client.SetRuntime(Runtime)
	c.Client.Region = "site"
	c.Client.Now = c.Now
	c.Client.DiskStorageClass = DiskStorageClass
	c.Client.Deployment = Deployment
	c.Client.DiskZones = []string{"site-a", "site-b"}
	c.Client.Compute = newFakeCompute(c.Now)
	if _, err := c.Kube.StorageV1().StorageClasses().Create(t.Context(), &storagev1.StorageClass{
		ObjectMeta: metav1.ObjectMeta{Name: DiskStorageClass},
		Parameters: map[string]string{"type": "hyperdisk-balanced"},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the storage class: %v", err)
	}
	c.Dyn.PrependReactor("create", "*", c.create)
	c.Dyn.PrependReactor("delete", "*", c.delete)
	c.Kube.PrependReactor("create", "secrets", c.stampSecret)
	c.Kube.PrependReactor("create", "leases", c.stampLease)
	for _, resource := range []string{"deployments", "services", "poddisruptionbudgets", "networkpolicies", "persistentvolumeclaims"} {
		c.Kube.PrependReactor("create", resource, c.stampObject)
	}
	c.Kube.PrependReactor("create", "persistentvolumeclaims", c.bindPrebound)
	c.Kube.PrependReactor("create", "jobs", c.createJob)
	c.Kube.PrependReactor("delete", "jobs", c.deleteJob)
	c.Kube.PrependReactor("create", "secrets", c.createTaskSecret)
	c.addCompanionTemplate()
	c.Kube.PrependReactor("update", "leases", c.updateLease)
	c.Kube.PrependReactor("delete", "leases", c.deleteLease)
	c.Kube.PrependReactor("delete", "persistentvolumeclaims", c.deletePVC)
	c.Kube.PrependReactor("update", "persistentvolumeclaims", c.versionPVC)
	c.plainMode()
	return c
}

func (c *Cluster) stamp(m metav1.Object) {
	n := c.seq.Add(1)
	m.SetUID(types.UID(fmt.Sprintf("uid-%d", n)))
	m.SetResourceVersion(strconv.FormatInt(100+n, 10))
	m.SetCreationTimestamp(metav1.Now())
}

func (c *Cluster) stampLease(a ktesting.Action) (bool, runtime.Object, error) {
	if l, ok := a.(ktesting.CreateAction).GetObject().(*coordinationv1.Lease); ok && l.ResourceVersion == "" {
		c.stamp(l)
	}
	return false, nil, nil
}

// stampObject gives a created object the UID and version the API server would,
// a Service its ClusterIP, and a Deployment its available replicas.
func (c *Cluster) stampObject(a ktesting.Action) (bool, runtime.Object, error) {
	obj := a.(ktesting.CreateAction).GetObject()
	m, ok := obj.(metav1.Object)
	if !ok || m.GetUID() != "" {
		return false, nil, nil
	}
	c.stamp(m)
	switch o := obj.(type) {
	case *corev1.Service:
		o.Spec.ClusterIP = fmt.Sprintf("10.96.0.%d", c.seq.Load()%250)
	case *appsv1.Deployment:
		o.Status.AvailableReplicas = 2
	}
	return false, nil, nil
}

// addCompanionTemplate stores the pod template that the gatekeeper companion is built from.
func (c *Cluster) addCompanionTemplate() {
	const tmpl = `metadata:
  labels:
    app.kubernetes.io/name: gatekeeper
spec:
  containers:
  - name: gatekeeper
    image: registry.example/gatekeeper
    ports:
    - name: proxy
      containerPort: 8080
    env:
    - name: GATEKEEPER_PROXY_AUTH_TOKEN
      value: placeholder
    - name: GATEKEEPER_NEON_PROJECT
      value: ""
  volumes:
  - name: config-rendered
    configMap:
      name: egress-companion
      items:
      - key: companion-gatekeeper.yaml
        path: gatekeeper.yaml
`
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: Deployment.CompanionConfigMap, Namespace: Deployment.Gatekeeper.Namespace},
		Data:       map[string]string{"pod-template.yaml": tmpl, "companion-gatekeeper.yaml": "proxy: {}\n"},
	}
	if _, err := c.Kube.CoreV1().ConfigMaps(Deployment.Gatekeeper.Namespace).Create(context.Background(), cm, metav1.CreateOptions{}); err != nil {
		c.t.Fatal(err)
	}
	configs := map[string]string{Deployment.CacheOnlyCompanionConfigMap: CacheOnlyCompanionConfig}
	for mode, name := range Deployment.RestrictedCompanions {
		configs[name] = RestrictedCompanionConfigs[mode]
	}
	for name, config := range configs {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: Deployment.Gatekeeper.Namespace},
			Data:       map[string]string{"pod-template.yaml": tmpl, "companion-gatekeeper.yaml": config},
		}
		if _, err := c.Kube.CoreV1().ConfigMaps(Deployment.Gatekeeper.Namespace).Create(context.Background(), cm, metav1.CreateOptions{}); err != nil {
			c.t.Fatal(err)
		}
	}
}

const CacheOnlyCompanionConfig = "proxy: {cacheOnly: true}\n"

// RestrictedModes are the restricted companion modes that Deployment registers.
var RestrictedModes = []string{"model-only", "allowlist"}

var RestrictedCompanionConfigs = map[string]string{
	"model-only": "network: {policy: strict}\n",
	"allowlist":  "network: {policy: strict, allow: [proxy.golang.org]}\n",
}

func (c *Cluster) stampSecret(a ktesting.Action) (bool, runtime.Object, error) {
	if s, ok := a.(ktesting.CreateAction).GetObject().(*corev1.Secret); ok && s.UID == "" {
		c.stamp(s)
	}
	return false, nil, nil
}

// updateLease bumps the resourceVersion and refuses a stale one, as the API server does.
func (c *Cluster) updateLease(a ktesting.Action) (bool, runtime.Object, error) {
	act := a.(ktesting.UpdateAction)
	next, ok := act.GetObject().(*coordinationv1.Lease)
	if !ok {
		return false, nil, nil
	}
	cur, err := c.Kube.Tracker().Get(a.GetResource(), act.GetNamespace(), next.Name)
	if err != nil {
		return true, nil, err
	}
	if cur.(*coordinationv1.Lease).ResourceVersion != next.ResourceVersion {
		return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), next.Name, fmt.Errorf("stale resourceVersion"))
	}
	next = next.DeepCopy()
	next.ResourceVersion = strconv.FormatInt(100+c.seq.Add(1), 10)
	if err := c.Kube.Tracker().Update(a.GetResource(), next, act.GetNamespace()); err != nil {
		return true, nil, err
	}
	return true, next, nil
}

// deleteLease refuses a delete whose resourceVersion precondition is stale, as the API server does.
func (c *Cluster) deleteLease(a ktesting.Action) (bool, runtime.Object, error) {
	act := a.(ktesting.DeleteActionImpl)
	p := act.DeleteOptions.Preconditions
	if p == nil || p.ResourceVersion == nil {
		return false, nil, nil
	}
	cur, err := c.Kube.Tracker().Get(a.GetResource(), act.GetNamespace(), act.GetName())
	if err != nil {
		return true, nil, err
	}
	if cur.(*coordinationv1.Lease).ResourceVersion != *p.ResourceVersion {
		return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), act.GetName(), fmt.Errorf("stale resourceVersion"))
	}
	return false, nil, nil
}

// versionPVC gives an updated PVC the new resourceVersion that the API server assigns.
// bindPrebound binds a claim that names its volume, as the volume binder does.
func (c *Cluster) bindPrebound(a ktesting.Action) (bool, runtime.Object, error) {
	if pvc, ok := a.(ktesting.CreateAction).GetObject().(*corev1.PersistentVolumeClaim); ok && pvc.Spec.VolumeName != "" {
		pvc.Status.Phase = corev1.ClaimBound
	}
	return false, nil, nil
}

func (c *Cluster) versionPVC(a ktesting.Action) (bool, runtime.Object, error) {
	if pvc, ok := a.(ktesting.UpdateAction).GetObject().(*corev1.PersistentVolumeClaim); ok {
		pvc.ResourceVersion = strconv.FormatInt(100+c.seq.Add(1), 10)
	}
	return false, nil, nil
}

// deletePVC enforces the UID and resourceVersion preconditions of a delete, as the API server does.
func (c *Cluster) deletePVC(a ktesting.Action) (bool, runtime.Object, error) {
	act := a.(ktesting.DeleteActionImpl)
	cur, err := c.Kube.Tracker().Get(a.GetResource(), act.GetNamespace(), act.GetName())
	if err != nil {
		return act.DeleteOptions.Preconditions != nil, nil, err
	}
	pvc := cur.(*corev1.PersistentVolumeClaim)
	if p := act.DeleteOptions.Preconditions; p != nil && (p.UID != nil && pvc.UID != *p.UID || p.ResourceVersion != nil && pvc.ResourceVersion != *p.ResourceVersion) {
		return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), act.GetName(), fmt.Errorf("precondition failed"))
	}
	c.reclaimVolume(pvc)
	return false, nil, nil
}

// reclaimVolume plays the volume controller of a deleted claim: the volume and
// the Compute disk behind it go with the claim, or a retaining volume is Released.
func (c *Cluster) reclaimVolume(pvc *corev1.PersistentVolumeClaim) {
	if pvc.Spec.VolumeName == "" {
		return
	}
	obj, err := c.Kube.Tracker().Get(schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumes"}, "", pvc.Spec.VolumeName)
	if err != nil {
		return
	}
	pv := obj.(*corev1.PersistentVolume)
	if ref := pv.Spec.ClaimRef; ref != nil && ref.Name != pvc.Name {
		return
	}
	if pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimRetain {
		c.release(pv)
		return
	}
	_ = c.Kube.Tracker().Delete(schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumes"}, "", pv.Name)
	if fc, ok := c.Client.Compute.(*fakeCompute); ok && pv.Spec.CSI != nil {
		_ = fc.deleteDisk(pv.Spec.CSI.VolumeHandle)
	}
}

func (c *Cluster) create(a ktesting.Action) (bool, runtime.Object, error) {
	act := a.(ktesting.CreateAction)
	obj, ok := act.GetObject().(*unstructured.Unstructured)
	if !ok {
		return false, nil, nil
	}
	obj = obj.DeepCopy()
	c.stamp(obj)
	gvr := act.GetResource()
	if err := c.Dyn.Tracker().Create(gvr, obj, act.GetNamespace()); err != nil {
		return true, nil, err
	}
	return true, obj, nil
}

func (c *Cluster) delete(a ktesting.Action) (bool, runtime.Object, error) {
	act := a.(ktesting.DeleteActionImpl)
	gvr, name := act.GetResource(), act.GetName()
	obj, err := c.Dyn.Tracker().Get(gvr, act.GetNamespace(), name)
	if err != nil {
		return true, nil, err
	}
	u := obj.(*unstructured.Unstructured)
	if p := act.DeleteOptions.Preconditions; p != nil {
		if p.UID != nil && *p.UID != u.GetUID() || p.ResourceVersion != nil && *p.ResourceVersion != u.GetResourceVersion() {
			return true, nil, apierrors.NewConflict(gvr.GroupResource(), name, fmt.Errorf("precondition failed"))
		}
	}
	if err := c.Dyn.Tracker().Delete(gvr, act.GetNamespace(), name); err != nil {
		return true, nil, err
	}
	return true, nil, nil
}

// Plant creates a sandbox with the fence of o, as an earlier or foreign holder left it.
func (c *Cluster) Plant(o sandbox.Object) {
	c.t.Helper()
	if o.Kind == sandbox.KindEgress {
		if _, err := c.Client.EnsureGatekeeper(c.t.Context(), string(o.Box), map[string]string{"GATEKEEPER_NEON_PROJECT": ""}, o.Fence); err != nil {
			c.t.Fatalf("plant egress: %v", err)
		}
		return
	}
	if o.Kind == sandbox.KindTask {
		c.plantTask(o)
		return
	}
	if o.Kind == sandbox.KindVolume {
		name, err := c.sandboxName(string(o.Box))
		if err != nil {
			c.t.Fatal(err)
		}
		if _, err := c.Client.EnsureDisk(c.t.Context(), name, 1, "", o.Fence); err != nil {
			c.t.Fatalf("plant volume: %v", err)
		}
		return
	}
	if o.Kind == sandbox.KindBootSecret {
		c.plantBootSecret(o)
		return
	}
	if o.Kind != sandbox.KindSandbox {
		c.t.Skipf("kube driver does not plant kind %d yet", o.Kind)
	}
	name, err := c.sandboxName(string(o.Box))
	if err != nil {
		c.t.Fatal(err)
	}
	c.plantPlain(name, o)
}

// PlantVolume names the create-time volume of b, as the kube driver does for a zero volume.
func (c *Cluster) PlantVolume(b sandbox.Key) sandbox.Volume {
	name, err := c.sandboxName(string(b))
	if err != nil {
		c.t.Fatal(err)
	}
	return sandbox.NewVolume("site", name)
}

// bindDisks binds the PVCs a new pod mounts, as the volume binder does.
func (c *Cluster) bindDisks(pod *corev1.Pod) {
	for _, v := range pod.Spec.Volumes {
		if v.PersistentVolumeClaim == nil {
			continue
		}
		obj, err := c.Kube.Tracker().Get(pvcGVR, Namespace, v.PersistentVolumeClaim.ClaimName)
		if err != nil {
			continue
		}
		c.bindDisk(obj.(*corev1.PersistentVolumeClaim).DeepCopy())
	}
}

// bindDisk binds pvc to a CSI volume of its own, as the volume binder does, and
// moves its resourceVersion as the API server does.
func (c *Cluster) bindDisk(pvc *corev1.PersistentVolumeClaim) {
	if pvc.Spec.VolumeName != "" {
		return
	}
	pvc.Status.Phase, pvc.Spec.VolumeName = corev1.ClaimBound, "pv-"+pvc.Name
	pvc.ResourceVersion = strconv.FormatInt(100+c.seq.Add(1), 10)
	_ = c.Kube.Tracker().Update(pvcGVR, pvc, Namespace)
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: pvc.Spec.VolumeName},
		Spec: corev1.PersistentVolumeSpec{PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete, PersistentVolumeSource: corev1.PersistentVolumeSource{
			CSI: &corev1.CSIPersistentVolumeSource{Driver: csiDriver, VolumeHandle: pvc.Name, VolumeAttributes: map[string]string{"type": "hyperdisk-balanced"}},
		}},
	}
	_ = c.Kube.Tracker().Create(pvGVR, pv, "")
	c.registerDisk(pvc, pv)
}

// Bind binds the unbound volume v, as mounting it would.
func (c *Cluster) Bind(v sandbox.Volume) {
	c.t.Helper()
	obj, err := c.Kube.Tracker().Get(pvcGVR, Namespace, v.Ref())
	if err != nil {
		c.t.Fatalf("bind %s: %v", v.Ref(), err)
	}
	if pvc := obj.(*corev1.PersistentVolumeClaim); pvc.Spec.VolumeName == "" {
		c.bindDisk(pvc.DeepCopy())
	}
}

// Terminate leaves the volume v present with a deletion timestamp.
func (c *Cluster) Terminate(v sandbox.Volume) {
	c.t.Helper()
	obj, err := c.Kube.Tracker().Get(pvcGVR, Namespace, v.Ref())
	if err != nil {
		c.t.Fatalf("terminate %s: %v", v.Ref(), err)
	}
	pvc := obj.(*corev1.PersistentVolumeClaim).DeepCopy()
	now := metav1.Now()
	pvc.DeletionTimestamp = &now
	if err := c.Kube.Tracker().Update(pvcGVR, pvc, Namespace); err != nil {
		c.t.Fatalf("terminate %s: %v", v.Ref(), err)
	}
}

// createJob plays the Job controller for a new Job: one running pod that the
// Job owns, and a deadline that Advance enforces.
func (c *Cluster) createJob(a ktesting.Action) (bool, runtime.Object, error) {
	job, ok := a.(ktesting.CreateAction).GetObject().(*batchv1.Job)
	if !ok {
		return false, nil, nil
	}
	if job.UID == "" {
		c.stamp(job)
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: jobPodName(job.Name), Namespace: Namespace, Labels: job.Spec.Template.Labels,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: job.UID, Controller: boolPtr(true)}},
		},
		Spec:   job.Spec.Template.Spec,
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	pod.Spec.NodeName = "node-1"
	c.stamp(pod)
	if err := c.Kube.Tracker().Create(podGVR, pod, Namespace); err != nil {
		return true, nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var deadline time.Duration
	if job.Spec.ActiveDeadlineSeconds != nil {
		deadline = time.Duration(*job.Spec.ActiveDeadlineSeconds) * time.Second
	}
	c.jobs[job.Name] = fakeJob{created: c.now, deadline: deadline}
	return false, nil, nil
}

// runTask runs the container of job with the env of its boot Secret and returns the condition it ends in.
func runTask(run func([]string, map[string]string) error, job *batchv1.Job, boot map[string]string) batchv1.JobCondition {
	ct := job.Spec.Template.Spec.Containers[0]
	env := map[string]string{}
	maps.Copy(env, boot)
	for _, e := range ct.Env {
		env[e.Name] = e.Value
	}
	if err := run(append(append([]string(nil), ct.Command...), ct.Args...), env); err != nil {
		return batchv1.JobCondition{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: err.Error()}
	}
	return batchv1.JobCondition{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}
}

// createTaskSecret starts the container of a task once its boot Secret exists, as the kubelet does.
func (c *Cluster) createTaskSecret(a ktesting.Action) (bool, runtime.Object, error) {
	sec, ok := a.(ktesting.CreateAction).GetObject().(*corev1.Secret)
	c.mu.Lock()
	run := c.task
	c.mu.Unlock()
	if !ok || run == nil || len(sec.OwnerReferences) == 0 || sec.OwnerReferences[0].Kind != "Job" {
		return false, nil, nil
	}
	obj, err := c.Kube.Tracker().Get(jobGVR, Namespace, sec.OwnerReferences[0].Name)
	if err != nil {
		return false, nil, nil
	}
	job := obj.(*batchv1.Job).DeepCopy()
	job.Status.Conditions = append(job.Status.Conditions, runTask(run, job, sec.StringData))
	return false, nil, c.Kube.Tracker().Update(jobGVR, job, Namespace)
}

func (c *Cluster) deleteJob(a ktesting.Action) (bool, runtime.Object, error) {
	name := a.(ktesting.DeleteAction).GetName()
	_ = c.Kube.Tracker().Delete(podGVR, Namespace, jobPodName(name))
	c.mu.Lock()
	delete(c.jobs, name)
	c.mu.Unlock()
	return false, nil, nil
}

// failJob marks a Job failed with reason.
func (c *Cluster) failJob(name, reason string) {
	c.t.Helper()
	jobs := c.Kube.BatchV1().Jobs(Namespace)
	job, err := jobs.Get(c.t.Context(), name, metav1.GetOptions{})
	if err != nil {
		c.t.Fatalf("fail job %s: %v", name, err)
	}
	job.Status.Conditions = append(job.Status.Conditions, batchv1.JobCondition{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: reason})
	if _, err := jobs.Update(c.t.Context(), job, metav1.UpdateOptions{}); err != nil {
		c.t.Fatalf("fail job %s: %v", name, err)
	}
}

// FailTask makes the Job of the task exit nonzero.
func (c *Cluster) FailTask(b sandbox.Key, name string) {
	c.t.Helper()
	list, err := c.Kube.BatchV1().Jobs(Namespace).List(c.t.Context(), metav1.ListOptions{LabelSelector: c.Client.Labels().TaskBoxLabel + "=" + string(b) + "," + c.Client.Labels().TaskNameLabel + "=" + name})
	if err != nil || len(list.Items) == 0 {
		c.t.Fatalf("fail task %s: %d jobs, %v", name, len(list.Items), err)
	}
	c.failJob(list.Items[0].Name, "BackoffLimitExceeded")
}

func (c *Cluster) FailTaskWithExit(b sandbox.Key, name string, code int32) {
	c.t.Helper()
	list, err := c.Kube.BatchV1().Jobs(Namespace).List(c.t.Context(), metav1.ListOptions{LabelSelector: c.Client.Labels().TaskBoxLabel + "=" + string(b) + "," + c.Client.Labels().TaskNameLabel + "=" + name})
	if err != nil || len(list.Items) == 0 {
		c.t.Fatalf("fail task %s: %d jobs, %v", name, len(list.Items), err)
	}
	pods := c.Kube.CoreV1().Pods(Namespace)
	pod, err := pods.Get(c.t.Context(), jobPodName(list.Items[0].Name), metav1.GetOptions{})
	if err != nil {
		c.t.Fatalf("fail task %s: %v", name, err)
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "run", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: code}}}}
	if _, err := pods.Update(c.t.Context(), pod, metav1.UpdateOptions{}); err != nil {
		c.t.Fatalf("fail task %s: %v", name, err)
	}
	c.failJob(list.Items[0].Name, "BackoffLimitExceeded")
}

// Advance moves the cluster clock and fails each Job that ran past its deadline.
func (c *Cluster) Advance(d time.Duration) {
	c.t.Helper()
	c.mu.Lock()
	c.now = c.now.Add(d)
	var late []string
	for name, j := range c.jobs {
		if j.deadline > 0 && !c.now.Before(j.created.Add(j.deadline)) {
			late = append(late, name)
			delete(c.jobs, name)
		}
	}
	c.mu.Unlock()
	for _, name := range late {
		c.failJob(name, "DeadlineExceeded")
	}
}

func boolPtr(b bool) *bool { return &b }

// PlantBoundDisk makes a bound PVC of name backed by a PV of diskType, for a test that reads the disk class.
func (c *Cluster) PlantBoundDisk(name, diskType string) {
	c.t.Helper()
	if _, err := c.Client.EnsureDisk(c.t.Context(), name, 1, "", sandbox.Fence{}); err != nil {
		c.t.Fatalf("plant disk: %v", err)
	}
	pvs := c.Kube.CoreV1().PersistentVolumes()
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-" + name},
		Spec: corev1.PersistentVolumeSpec{PersistentVolumeSource: corev1.PersistentVolumeSource{
			CSI: &corev1.CSIPersistentVolumeSource{Driver: csiDriver, VolumeHandle: name, VolumeAttributes: map[string]string{"type": diskType}},
		}},
	}
	if _, err := pvs.Create(c.t.Context(), pv, metav1.CreateOptions{}); err != nil {
		c.t.Fatalf("plant pv: %v", err)
	}
	obj, err := c.Kube.Tracker().Get(pvcGVR, Namespace, name)
	if err != nil {
		c.t.Fatal(err)
	}
	pvc := obj.(*corev1.PersistentVolumeClaim).DeepCopy()
	pvc.Status.Phase, pvc.Spec.VolumeName = corev1.ClaimBound, pv.Name
	if err := c.Kube.Tracker().Update(pvcGVR, pvc, Namespace); err != nil {
		c.t.Fatal(err)
	}
}

// Now is the cluster clock.
func (c *Cluster) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// jobPodName names the pod of a Job as the Job controller does: the Job name cut to 58 characters, then a suffix.
func jobPodName(job string) string {
	if len(job) > 58 {
		job = job[:58]
	}
	return job + "-xk2pq"
}

// EditPod rewrites the pod that the controller made for the claim name.
func (c *Cluster) EditPod(name string, edit func(*corev1.Pod)) {
	c.t.Helper()
	obj, err := c.Kube.Tracker().Get(podGVR, Namespace, name)
	if err != nil {
		c.t.Fatalf("edit pod %s: %v", name, err)
	}
	pod := obj.(*corev1.Pod).DeepCopy()
	edit(pod)
	if err := c.Kube.Tracker().Update(podGVR, pod, Namespace); err != nil {
		c.t.Fatalf("edit pod %s: %v", name, err)
	}
}

// SetPodReady makes the pod name Ready, or drops its Ready condition, as a pod that has not become Ready has none.
func (c *Cluster) SetPodReady(name string, ready bool) {
	c.t.Helper()
	c.EditPod(name, func(p *corev1.Pod) {
		p.Status.Conditions = slices.DeleteFunc(p.Status.Conditions, func(cond corev1.PodCondition) bool { return cond.Type == corev1.PodReady })
		if ready {
			p.Status.Conditions = append(p.Status.Conditions, corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()})
		}
	})
}

// plantBootSecret creates the boot Secret of o.
func (c *Cluster) plantBootSecret(o sandbox.Object) {
	c.t.Helper()
	sandboxName, err := c.sandboxName(string(o.Box))
	if err != nil {
		c.t.Fatal(err)
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: cluster.BootSecretName(sandboxName, o.Fence.Epoch), Namespace: Namespace, Labels: map[string]string{
		c.Client.Labels().BootSecretLabel: "true", c.Client.Labels().BoxIDLabel: string(o.Box), c.Client.Labels().SpawnTokenLabel: o.Fence.Token, c.Client.Labels().ClaimEpochLabel: strconv.FormatUint(o.Fence.Epoch, 10),
	}}}
	if _, err := c.Kube.CoreV1().Secrets(Namespace).Create(c.t.Context(), secret, metav1.CreateOptions{}); err != nil {
		c.t.Fatalf("plant boot secret: %v", err)
	}
}

// plantTask creates the Job of the task o.
func (c *Cluster) plantTask(o sandbox.Object) {
	c.t.Helper()
	labels := map[string]string{c.Client.Labels().TaskBoxLabel: string(o.Box), c.Client.Labels().TaskNameLabel: o.Name}
	if o.Fence.Token != "" {
		labels[c.Client.Labels().SpawnTokenLabel] = o.Fence.Token
	}
	if o.Fence.Epoch != 0 {
		labels[c.Client.Labels().ClaimEpochLabel] = strconv.FormatUint(o.Fence.Epoch, 10)
	}
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "planted-" + o.Name + "-" + string(o.Box)[len(string(o.Box))-6:], Namespace: Namespace, Labels: labels}}
	job.Spec.Template.Labels = map[string]string{cluster.JobNameLabel: job.Name}
	if _, err := c.Kube.BatchV1().Jobs(Namespace).Create(c.t.Context(), job, metav1.CreateOptions{}); err != nil {
		c.t.Fatalf("plant task: %v", err)
	}
}

func boxToken(key []byte, boxID string) string {
	if len(key) == 0 {
		return ""
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(boxID))
	return hex.EncodeToString(mac.Sum(nil))
}

// PoolAgents makes the pool access of the clients that New builds; a caller that needs a real agent identity replaces it.
var PoolAgents sandbox.PoolAgentProvisioner = poolAgents{}

type poolAgents struct{}

func (poolAgents) NewSeed() (sandbox.Secret, error) {
	seed := make([]byte, 32)
	_, err := rand.Read(seed)
	return seed, err
}

func (poolAgents) Derive(seed sandbox.Secret) (sandbox.PoolAgentMaterial, error) {
	pin := sha256.Sum256(append([]byte("pin"), seed...))
	token := "bat_" + hex.EncodeToString(seed)
	hash := sha256.Sum256([]byte(token))
	return sandbox.PoolAgentMaterial{
		Cert: []byte("cert"), Key: []byte("key"), TokenSHA256: []byte(hex.EncodeToString(hash[:])),
		Access: sandbox.AgentAccess{Pin: pin, Token: sandbox.Secret(token)},
	}, nil
}

var Deployment = cluster.Deployment{
	Gatekeeper:                  cluster.PeerRef{Namespace: "sandbox-system", Labels: map[string]string{"app.kubernetes.io/name": "egress"}},
	ControlPlane:                cluster.PeerRef{Namespace: "sandbox-system", Labels: map[string]string{"app.kubernetes.io/name": "controlplane"}},
	CompanionConfigMap:          "egress-companion",
	CacheOnlyCompanionConfigMap: "egress-companion-cache",
	RestrictedCompanions:        map[string]string{"model-only": "egress-companion-model", "allowlist": "egress-companion-allowlist"},
}

var Runtime = sandbox.Runtime{SourceDir: "/usr/local/bin", MountDir: "/opt/sandbox/bin", SeedDir: "/runtime-seed", RunDir: "/run/sandbox", CacheDir: "/var/cache/sandbox", Files: runtimeFiles, WorkspaceFiles: []sandbox.RuntimeFile{{Name: "motte-jj", Optional: true}, {Name: "ward", Optional: true}}}

var runtimeFiles = []sandbox.RuntimeFile{{Name: "harness"}, {Name: "tini", Optional: true}, {Name: "entrypoint.sh"}, {Name: "gcloud-helper", Optional: true}, {Name: "sh"}, {Name: "parcels-helper"}, {Name: "artifacts-helper"}, {Name: "uploads-helper", Optional: true}, {Name: "skills-helper"}, {Name: "init-helper", Optional: true}, {Name: "claude"}}

var DiskStorageClass = "test-disk"

var NodePoolLabels = map[string]string{"pool": "sandboxes"}

// Naming is the Naming of the fake cluster.
var Naming = sandbox.Naming{LabelDomain: "sandbox.example.test", KeyPrefix: "box", SandboxPrefix: "bx-", CompanionPrefix: "gk-", HostPrefix: "sbx-", WarmPoolPrefix: "warmpool-", ObjectPrefix: "obj-", KeyLabel: "key-id", DiskVolume: "disk", AgentBoxHeader: "X-Sandbox-Key", AgentEpochHeader: "X-Sandbox-Epoch"}

func (c *Cluster) sandboxName(boxID string) (string, error) {
	return c.Client.Naming().SandboxName(sandbox.Key(boxID))
}
