package sandbox

import "github.com/majorcontext/dungeon/sandbox/vocab"

// LivenessOf maps a Status to the liveness that the reapers read: Exited and
// Gone are Dead; Running, CrashLoop and a Starting whose Detail is "starting"
// are Alive; every other phase is Unknown.
func LivenessOf(st Status) vocab.Liveness {
	switch st.Phase {
	case PhaseGone, PhaseExited:
		return vocab.LivenessDead
	case PhaseRunning, PhaseCrashLoop:
		return vocab.LivenessAlive
	case PhaseStarting:
		if st.Detail == "starting" {
			return vocab.LivenessAlive
		}
	}
	return vocab.LivenessUnknown
}
