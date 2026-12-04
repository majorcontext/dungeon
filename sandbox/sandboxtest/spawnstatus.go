package sandboxtest

import (
	"time"

	"github.com/majorcontext/dungeon/sandbox"
)

// StatusOfSpawnState returns a Status that sandbox.SpawnStateOf renders as st,
// for a fake Inspect that must answer a given console spawn state.
func StatusOfSpawnState(st sandbox.SpawnView) sandbox.Status {
	out := sandbox.Status{Phase: sandbox.PhaseGone, Detail: st.Phase, Message: st.Detail}
	if sc := st.Scheduling; sc != nil {
		out.Schedule = &sandbox.Schedule{Substate: sc.Substate, Message: sc.Detail}
	}
	if st.GoldenVolume == "" && st.Image == nil && len(st.Steps) == 0 {
		return out
	}
	out.Progress = &sandbox.Progress{Volume: st.GoldenVolume}
	if im := st.Image; im != nil {
		out.Progress.Image = &sandbox.ImagePull{Pulling: im.Pulling, Cached: im.Cached}
		if im.PullDurationSeconds != nil {
			out.Progress.Image.Duration = time.Duration(*im.PullDurationSeconds * float64(time.Second))
		}
	}
	for _, s := range st.Steps {
		at, _ := time.Parse(time.RFC3339, s.At)
		out.Progress.Steps = append(out.Progress.Steps, sandbox.Step{Name: s.Step, At: at})
	}
	return out
}
