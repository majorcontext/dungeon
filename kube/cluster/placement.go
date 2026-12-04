package cluster

// NodePlacement is shared by sandboxes, warm pods, and pre-pull DaemonSets: Autopilot
// provisions nodes per selector, so a divergent selector warms unusable nodes.
// The zero value is the Balanced class with no machine family.
type NodePlacement struct {
	// ComputeClass is the Autopilot compute class. Empty selects Balanced.
	ComputeClass string

	// MachineFamily requires the Performance compute class. Empty adds no
	// machine-family selector.
	MachineFamily string
}

const archNodeSelectorKey = "kubernetes.io/arch"

const (
	// Performance is the only Autopilot class that accepts a machine-family selector.
	computeClassPerformance = "Performance"
	// ComputeClassPerformance exports computeClassPerformance.
	ComputeClassPerformance = computeClassPerformance

	// MachineFamilyC4A is Google Axion (Arm).
	MachineFamilyC4A = "c4a"

	// MachineFamilyN4 is an amd64 family that attaches Hyperdisk.
	MachineFamilyN4 = "n4"
	// MachineFamilyC3 is amd64 and also supports Persistent Disk.
	MachineFamilyC3 = "c3"
)

// ArchAmd64 and ArchArm64 use the GOARCH spelling.
const (
	ArchAmd64 = "amd64"
	ArchArm64 = "arm64"
)

// arm64MachineFamilies names every known Arm family. A new family needs its
// Arch() classification in the same change.
var arm64MachineFamilies = map[string]bool{
	MachineFamilyC4A: true,
	"t2a":            true,
}

// amd64PerformanceMachineFamilies widens only Validate; Arch() reads amd64 for
// any family absent from arm64MachineFamilies.
var amd64PerformanceMachineFamilies = map[string]bool{
	MachineFamilyN4: true,
	MachineFamilyC3: true,
}

// Arch reports the CPU architecture of the selected nodes. Derive it from the
// machine family so it cannot disagree with where pods land.
func (p NodePlacement) Arch() string {
	if arm64MachineFamilies[p.MachineFamily] {
		return ArchArm64
	}
	return ArchAmd64
}

func (p NodePlacement) computeClass() string {
	if p.ComputeClass == "" {
		return computeClassBalanced
	}
	return p.ComputeClass
}

// Validate rejects a placement that cannot schedule. A machine family under the
// wrong class leaves pods Pending forever.
func (p NodePlacement) Validate() error {
	if p.MachineFamily != "" && p.computeClass() != computeClassPerformance {
		return &placementError{class: p.computeClass(), family: p.MachineFamily}
	}
	// Reject an unknown or case-mismatched family: Arch() would read it as amd64
	// and restore an amd64 golden volume onto Arm nodes. Selectors are case-sensitive.
	if p.MachineFamily != "" && !arm64MachineFamilies[p.MachineFamily] && !amd64PerformanceMachineFamilies[p.MachineFamily] {
		return &unknownMachineFamilyError{family: p.MachineFamily}
	}
	return nil
}

// resolvePlacement returns override when the caller set one, else the fleet
// placement. The zero value reads as unset.
func resolvePlacement(override, fleet NodePlacement) NodePlacement {
	if override == (NodePlacement{}) {
		return fleet
	}
	return override
}

// placementError is returned by Validate for a machine family outside the
// Performance class.
type placementError struct {
	class  string
	family string
}

func (e *placementError) Error() string {
	return "sandbox: machine family " + e.family + " requires the " +
		computeClassPerformance + " compute class, got " + e.class +
		" (only Performance accepts cloud.google.com/machine-family)"
}

// unknownMachineFamilyError is returned by Validate for an unclassified family.
type unknownMachineFamilyError struct {
	family string
}

func (e *unknownMachineFamilyError) Error() string {
	return "sandbox: machine family " + e.family + " is not a known machine family " +
		"(node selectors are case-sensitive; check spelling and case)"
}
