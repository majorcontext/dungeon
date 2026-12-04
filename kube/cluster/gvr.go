package cluster

import "k8s.io/apimachinery/pkg/runtime/schema"

// Group/version/resource identifiers of the non-core kinds this package drives.
var (
	volumeSnapshotGVR = schema.GroupVersionResource{
		Group:    "snapshot.storage.k8s.io",
		Version:  "v1",
		Resource: "volumesnapshots",
	}

	volumeSnapshotClassGVR = schema.GroupVersionResource{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshotclasses"}

	podMetricsGVR = schema.GroupVersionResource{
		Group:    "metrics.k8s.io",
		Version:  "v1beta1",
		Resource: "pods",
	}
)

const (
	computeClassBalanced = "Balanced"

	topologyZoneLabelKey = "topology.kubernetes.io/zone"

	// A spread constraint on this key spreads pods across distinct nodes.
	topologyHostnameLabelKey = "kubernetes.io/hostname"

	sandboxContainerName = "box"

	diskVolumeName = "disk"

	// warmDiskVolumeName differs from diskVolumeName so the two pod-spec paths stay
	// independent. It is the suffix of the ephemeral volume's PVC, <pod>-warmdisk.
	warmDiskVolumeName = "warmdisk"

	// warmDiskMountPath is required: CSI attaches only a volume some container
	// mounts. Nothing reads the path.
	warmDiskMountPath = "/mnt/warmdisk"

	// Warm placeholders hold no state, so a 1s grace shortens the wait for a
	// preempting box pod to bind. The field is immutable on a created pod. Only
	// WarmFastTerminationGrace selects it; golden-pool replicas keep the box grace.
	warmPodTerminationGracePeriodSeconds int64 = 1

	// boxPodTerminationGracePeriodSeconds must exceed the boxinit Close deadline.
	boxPodTerminationGracePeriodSeconds int64 = 30

	// These match the controller's default ingress rule. A custom networkPolicy
	// replaces that default, so buildBoxNetworkPolicySpec must repeat the rule.
	sandboxRouterNamespace = "agent-sandbox-system"
	sandboxRouterLabel     = "app"
	sandboxRouterValue     = "sandbox-router"
)

// fsGroupVolumeGID is the pod-level fsGroup buildPodSpec sets so a mounted
// PVC's volume is group-writable by the sandbox's non-root container.
const fsGroupVolumeGID = 1000

// sandboxRunAsUID is the sandbox image uid. A numeric uid lets the kubelet verify
// non-root when the image USER is a name. A repo_image with another uid is unsupported.
const sandboxRunAsUID int64 = 1000

// EphemeralStorageLimitMiB is the default container ephemeral-storage request
// and limit buildPodSpec applies, in mebibytes. It stays below GKE Autopilot's
// 10 GiB general-workload ceiling.
const EphemeralStorageLimitMiB = 8192

// defaultDiskStorageClass is GKE's built-in class, backed by pd-balanced. A
// Hyperdisk-only family (C4A) needs a Hyperdisk class; see buildPVC.
const defaultDiskStorageClass = "standard-rwo"

// templateName derives a golden pool template name from the pool name.
func templateName(resourceName string) string {
	return resourceName + "-template"
}

// GoldenPoolTemplateName returns the template name of a golden pool. Derive it here:
// a hand-built suffix breaks GoldenPoolOfTemplate.
func GoldenPoolTemplateName(poolName string) string {
	return templateName(poolName)
}
