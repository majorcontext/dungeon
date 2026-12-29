package cluster

import (
	"go.majorcontext.com/dungeon/sandbox"
	"go.majorcontext.com/dungeon/sandbox/vocab"
)

// SpawnPhase is a live spawn-progress signal, never a terminal verdict. It has no
// failed value on purpose: PhaseUnknown means the read failed, and a caller must
// not act on it destructively.
type SpawnPhase string

const (
	// PhaseProvisioning means the claim has no pod yet.
	PhaseProvisioning SpawnPhase = "provisioning"
	// PhasePreparing means the pod is scheduled and its container is being created.
	PhasePreparing SpawnPhase = "preparing"
	// PhaseStarting means the pod runs but the claim is not Ready.
	PhaseStarting SpawnPhase = "starting"
	// PhaseReady means the claim is Ready.
	PhaseReady SpawnPhase = "ready"
	// PhaseImageError means a container, main or init, cannot pull its image.
	// Detail carries the reason, prefixed "init:" for an init container.
	PhaseImageError SpawnPhase = "image_error"
	// PhaseInitContainerError means an init container exited non-zero.
	PhaseInitContainerError SpawnPhase = "init_container_error"
	// PhaseUnknown means the read failed. Never treat it as failed.
	PhaseUnknown SpawnPhase = "unknown"
	// PhaseRestoringVolume means a golden-sourced PVC is not yet Bound. It never
	// applies to a plain disk or to a Bound PVC.
	PhaseRestoringVolume SpawnPhase = "restoring_volume"
	// PhaseContainerCrashLoop means the main container crash-loops; Detail carries its
	// termination message.
	PhaseContainerCrashLoop SpawnPhase = "container_crash_loop"
	PhaseWorkspaceRefused   SpawnPhase = "workspace_refused"
)

// SpawnResult is one SpawnPhase read, plus the signals a caller renders
// alongside it.
type SpawnResult struct {
	Phase   SpawnPhase
	Detail  string
	Ready   bool
	PodName string
	// GoldenVolume is the golden-volume outcome recorded on the box's PVC:
	// "used", "fallback:<reason>", or empty when never set.
	GoldenVolume string

	// Scheduling is set only until the pod reports PodScheduled.
	Scheduling *SpawnScheduling
	// Image is set whenever a pod exists.
	Image *SpawnImagePull
	// Steps is the chronological timeline of observed milestones, each with a
	// real Kubernetes timestamp.
	Steps          []SpawnStepEvent
	Node           string
	DetachWait     *sandbox.Window
	ScheduleClass  string
	ScheduleZones  []string
	ScheduleEvents []sandbox.ScheduleEvent
}

// BoxSpec describes the sandbox that CreateSandbox builds.
type BoxSpec struct {
	// Name must be a valid RFC 1123 label: it names the claim and the template.
	Name string

	// Image must be digest-pinned; otherwise CreateSandbox returns ErrNotDigest.
	Image string

	// Placement is set from the Client's fleet placement unless the caller overrides it.
	Placement NodePlacement

	runtime plainRuntime

	CPUMillis int

	// CPULimitMillis zero sets the CPU limit to CPUMillis.
	CPULimitMillis int

	Class vocab.SizeClass

	// EphemeralStorageMiB zero selects EphemeralStorageLimitMiB.
	EphemeralStorageMiB int

	MemoryMiB int

	Readiness sandbox.HTTPProbe

	// Ports must list every container port: the router forwards only declared ports.
	Ports []int

	// Command overrides the image entrypoint. An image with no default entrypoint
	// needs it, or the kubelet rejects the pod.
	Command []string

	Env  map[string]string
	Boot sandbox.Secret

	// DiskRef is the PVC name from EnsureDisk. Empty means no persistent volume.
	DiskRef string

	Workspace *WorkspaceMount

	// MountPath is required when DiskRef is set.
	MountPath string

	DataSizeLimitMiB int
	DataCSIDriver    string

	// WarmDiskSizeGiB switches the disk to a per-replica ephemeral volume for warm-pool pods.
	// A literal DiskRef would give every replica of the shared PodSpec one claim name.
	WarmDiskSizeGiB int

	// WarmDiskStorageClass is required when WarmDiskSizeGiB > 0.
	WarmDiskStorageClass string

	// Labels apply to the template, the claim, and the pod.
	Labels map[string]string

	// Annotations apply to the template and the claim, never to the pod.
	Annotations map[string]string

	// PodLabels go on the pod template only. A pool sets c.labels.WarmPoolLabelKey; a box sets
	// c.labels.BoxIDLabel.
	PodLabels map[string]string

	WarmReadyFile string

	EnvFromSecret string

	// WarmNoReadinessProbe omits the readiness probe for pods that never answer /health.
	WarmNoReadinessProbe bool

	// FastTermination selects fastPodTerminationGracePeriodSeconds over
	// boxPodTerminationGracePeriodSeconds. The warm pool template and a disposable sandbox set it.
	FastTermination bool

	// GatekeeperEgressPort, when non-zero, adds the gatekeeper egress rule. The
	// network policy itself is always emitted.
	GatekeeperEgressPort int

	// DNSNameserver is an already-resolved ClusterIP, never a name: a box pod
	// resolves only public DNS. It is the primary nameserver.
	DNSNameserver string

	// CompanionOnly names a restricted companion mode and replaces every
	// egress rule with one to the pods of the box's own gatekeeper companion
	// that run that mode, on GatekeeperEgressPort.
	CompanionOnly string

	// NoPublicEgress leaves out the public-internet egress rule and the public
	// nameservers. DNSNameserver is then required.
	NoPublicEgress bool

	// ControlPlanePodCIDRs add an ipBlock peer to the control-plane ingress rule for a
	// remote region.
	ControlPlanePodCIDRs []string

	// PriorityClassName is empty for no priority class.
	PriorityClassName string

	// InjectRuntimeFrom names the runtime image whose runtime files are
	// copied into a foreign Image.
	InjectRuntimeFrom string

	WarmPoolTopologySpread bool

	// WarmPoolZoneCoverageRequired makes the zone spread constraint hard (DoNotSchedule).
	// Only the generic pool sets it, because durable wakes preempt its placeholders.
	// DoNotSchedule alone does not cover a zone with no node; see WarmPoolZoneMinDomains.
	WarmPoolZoneCoverageRequired bool

	// WarmPoolZoneMinDomains sets MinDomains on the zone constraint so an empty zone
	// leaves the pod Pending and triggers scale-up there. It applies only with
	// WarmPoolZoneCoverageRequired. Zero sets no MinDomains.
	WarmPoolZoneMinDomains int32

	// NodeName, when set, pins the box pod to this node with a required
	// metadata.name node affinity (never PodSpec.NodeName, which bypasses
	// the scheduler and so never preempts the warm placeholder). Set only
	// for a spawn that adopted a warm disk.
	NodeName string
}

// SandboxRef identifies a created sandbox for later calls.
type SandboxRef struct {
	// Name equals BoxSpec.Name and the claim name.
	Name      string
	Namespace string
}

// WarmPoolSpec describes a desired warm pool of generic placeholder pods built from
// one shared SandboxTemplate. Name identifies the pool, not a box.
type WarmPoolSpec struct {
	// Placement resolves like a box override: a non-zero value wins over the
	// fleet placement. The pool can move to a new machine family without moving the fleet.
	Placement NodePlacement

	// Name is the pool name; the template is templateName(Name).
	Name string

	Class vocab.SizeClass

	// Image must be digest-pinned. Use a minimal pause-style image: a placeholder
	// is never adopted, so a full box image only slows its teardown.
	Image string

	CPUMillis      int
	CPULimitMillis int
	MemoryMiB      int

	EphemeralStorageMiB int

	// Replicas must be positive; DeleteWarmPool removes a pool.
	Replicas int

	GatekeeperEgressPort int

	DNSNameserver string

	ControlPlanePodCIDRs []string

	// PriorityClassName is the low class of the preemption pair; empty sets none.
	PriorityClassName string

	// ZoneCount is the configured zone count, including a zone with no node. It
	// cannot come from live state, which never shows the empty zone it must fill.
	// warmPoolBoxSpec caps it by Replicas to set WarmPoolZoneMinDomains.
	ZoneCount int

	// PreAttachedDiskSizeGiB, when > 0, gives each placeholder a blank ephemeral disk
	// that attaches during warm-up, off the spawn path.
	PreAttachedDiskSizeGiB int

	// PreAttachedDiskStorageClass is required when PreAttachedDiskSizeGiB > 0.
	PreAttachedDiskStorageClass string
}

// WarmPoolStatus is a placeholder pool's live health.
type WarmPoolStatus struct {
	Name    string
	Desired int
	Ready   int
	Pods    []WarmPoolPod
	// Healthy is true only when every pod matches the desired shape and Ready >= Desired.
	Healthy bool
	// DriftReason is empty when Healthy. It is a fixed classification, never a raw
	// Kubernetes error or a secret.
	DriftReason string
}

// WarmPoolPod is one live pooled pod's health.
type WarmPoolPod struct {
	Name                string
	Phase               string
	Node                string
	Image               string
	ShapeMatchesDesired bool
}

// PrepullTarget is one digest that EnsurePrepull keeps cached on the node pool.
// Repo only annotates the object; Digest is the dedupe key.
type PrepullTarget struct {
	Repo   string
	Digest string
}

// PrepullSpec is the full desired set of pre-pull digests.
type PrepullSpec struct {
	// Placement resolves like WarmPoolSpec.Placement. A DaemonSet on the fleet
	// placement would warm the wrong nodes when the pool placement differs.
	Placement NodePlacement

	// Targets is complete: a digest absent from it is pruned.
	Targets []PrepullTarget
	// PriorityClassName must be <= the warm pool class so a real box always
	// preempts a pre-pull pod. Use the same config value as the pool.
	PriorityClassName string
}

// PrepullReconcileResult is the outcome of one EnsurePrepull call.
type PrepullReconcileResult struct {
	Ensured int
	Pruned  int
	// Errors counts per-digest failures. Pre-pull is an optimization, so a failure
	// is reported and never returned.
	Errors int
	// Forbidden is true if any failure was an RBAC 403, a permanent misconfiguration
	// that a caller must report apart from transient errors.
	Forbidden bool
}

func (s *BoxSpec) applyShape(shape vocab.Shape) {
	s.CPUMillis, s.CPULimitMillis, s.MemoryMiB = shape.CPUMillis, shape.CPULimitMillis, shape.MemoryMiB
	s.EphemeralStorageMiB = shape.EphemeralStorageMiB
}
