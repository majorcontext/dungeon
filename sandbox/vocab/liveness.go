package vocab

// Liveness is the tri-state result of a sandbox liveness check. Unknown means
// the check was indeterminate: it could not run, or the pod is in a
// transitional phase. A caller must never treat Unknown as Dead.
type Liveness int

const (
	LivenessUnknown Liveness = iota
	LivenessAlive
	LivenessDead
)

// String renders l as "alive", "dead" or "unknown". An out-of-range value
// renders as "unknown".
func (l Liveness) String() string {
	switch l {
	case LivenessAlive:
		return "alive"
	case LivenessDead:
		return "dead"
	default:
		return "unknown"
	}
}
