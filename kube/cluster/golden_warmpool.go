package cluster

import (
	"crypto/sha256"
	"encoding/hex"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"go.majorcontext.com/dungeon/sandbox"
	"go.majorcontext.com/dungeon/sandbox/vocab"
)

// Must equal kube's diskMountPath; this package cannot import it.
const goldenPoolDiskMountPath = "/data"

// Used as-is, never resolved against fleet placement: Hyperdisk needs a C4A node.
var goldenPoolPlacement = NodePlacement{ComputeClass: ComputeClassPerformance, MachineFamily: MachineFamilyC4A}

// GoldenPoolSpec describes one (repo, arch, region) golden pool.
type GoldenPoolSpec struct {
	// Name is the pool name; its template name is templateName(Name).
	Name string

	// Must be a real box runtime image: the replica is adopted as a box's compute.
	Image string

	// SnapshotName is the golden snapshot the template restores each replica from.
	SnapshotName string

	// Must fit SnapshotName's restore size.
	DiskSizeGiB int

	// DiskStorageClass must be a Hyperdisk class on C4A.
	DiskStorageClass string

	// RampGoldenWarmPool steps toward it one replica per call; EnsureGoldenWarmPool ignores it.
	Replicas int

	// CPUMillis, CPULimitMillis and MemoryMiB size each replica container.
	CPUMillis, CPULimitMillis, MemoryMiB int

	EphemeralStorageMiB int

	Class vocab.SizeClass

	// Not read: every golden replica carries goldenPoolPlacement.
	Placement NodePlacement

	// The egress and DNS settings mirror the BoxSpec fields of the same name.
	GatekeeperEgressPort int
	DNSNameserver        string
	NoPublicEgress       bool

	// Remote regions need these peers: the control plane dials the replica across clusters.
	ControlPlanePodCIDRs []string

	// PriorityClassName is the golden pool class, not the generic pool class.
	PriorityClassName string

	// Generic durable-storage env baked into the parked template; goldenPoolBoxSpec forces
	// BOX_WARM=1 over it.
	// Egress env is delivered at adopt time, not baked here.
	Env map[string]string

	Workspace        *WorkspaceMount
	EnvSecret        bool
	DataSizeLimitMiB int
	DataCSIDriver    string

	// poolAgentSecret names the pool access Secret that the template mounts.
	poolAgentSecret string

	// EgressClient is the EgressClientLabel of the next replica pod; empty draws a random one.
	EgressClient string
}

// GoldenPoolReplica is one live pooled pod, with the restore identity read back from
// the pod and its PVC.
type GoldenPoolReplica struct {
	PoolName    string // the golden pool that handed the replica out; set only by ClaimRunscGoldenReplica
	SandboxName string

	// Read back from the pod's volumes; an adopted replica breaks naming conventions.
	PVCName string

	Workspace string

	// EgressClient is the EgressClientLabel of the live pod; empty for a pod built before the label.
	EgressClient string

	// Fences the ownerReferences patch against a PVC recreated under the same name.
	PVCUID types.UID

	// Read from the live PVC; the template's dataSource can differ mid-roll.
	RestoredSnapshot string

	// Read from the live pod; the template's image can differ mid-roll.
	Image string

	// Agent is the pool access of the replica's pod, nil for none; set only by ClaimGoldenPoolReplica.
	Agent *sandbox.AgentAccess

	// Bound reports PVC status.phase Bound.
	Bound bool
	// Ready reports pod status.phase Running.
	Ready bool

	// Unschedulable reports a Pending pod that no node has room for.
	Unschedulable bool
	Created       time.Time
}

// Placement is always goldenPoolPlacement, never spec.Placement.
func (k LabelKeys) goldenPoolBoxSpec(spec GoldenPoolSpec) BoxSpec {
	// BOX_WARM=1 is set last so a caller cannot override parking; an unparked replica crash-loops.
	env := make(map[string]string, len(spec.Env)+1)
	for k, v := range spec.Env {
		env[k] = v
	}
	env["BOX_WARM"] = "1"
	bs := BoxSpec{
		Name:                 spec.Name,
		Image:                spec.Image,
		CPUMillis:            spec.CPUMillis,
		CPULimitMillis:       spec.CPULimitMillis,
		MemoryMiB:            spec.MemoryMiB,
		EphemeralStorageMiB:  spec.EphemeralStorageMiB,
		Placement:            goldenPoolPlacement,
		Labels:               map[string]string{k.GoldenPoolLabelKey: spec.Name},
		PodLabels:            map[string]string{k.GoldenPoolLabelKey: spec.Name},
		GatekeeperEgressPort: spec.GatekeeperEgressPort,
		DNSNameserver:        spec.DNSNameserver,
		NoPublicEgress:       spec.NoPublicEgress,
		ControlPlanePodCIDRs: spec.ControlPlanePodCIDRs,
		PriorityClassName:    spec.PriorityClassName,
		// Spread replicas across zones like the generic pool. Zone coverage stays unset:
		// an adopted replica has no zonal disk to match.
		WarmPoolTopologySpread: true,
		// No readiness probe: adoption gates on Bound, not Ready. The replica keeps the
		// normal termination grace, since it serves as a real box.
		WarmNoReadinessProbe: true,
		Env:                  env,
	}
	if spec.Workspace != nil {
		bs.Workspace, bs.DataSizeLimitMiB, bs.DataCSIDriver = spec.Workspace, spec.DataSizeLimitMiB, spec.DataCSIDriver
		bs.WarmNoReadinessProbe, bs.WarmReadyFile = false, jjWarmReadyFile
	}
	return bs
}

const jjWarmReadyFile = "warm-ready"

func PoolWorkspaceID(replica string) string {
	sum := sha256.Sum256([]byte(replica))
	return "pw_" + hex.EncodeToString(sum[:])[:24]
}

func (s GoldenPoolSpec) workspaceFor(replica string) *WorkspaceMount {
	if s.Workspace == nil {
		return nil
	}
	w := *s.Workspace
	w.Attributes = mergeStrings(w.Attributes, map[string]string{"workspace": PoolWorkspaceID(replica)})
	return &w
}
