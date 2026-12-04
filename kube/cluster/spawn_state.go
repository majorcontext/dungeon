package cluster

import (
	"time"

	"github.com/majorcontext/dungeon/sandbox"
)

// State renders the result as the console spawn view.
func (r SpawnResult) State() sandbox.SpawnView {
	st := sandbox.SpawnView{
		Phase:        string(r.Phase),
		Detail:       r.Detail,
		Ready:        r.Ready,
		GoldenVolume: r.GoldenVolume,
	}
	if r.Scheduling != nil {
		st.Scheduling = &sandbox.SpawnSubstate{Substate: r.Scheduling.Substate, Detail: r.Scheduling.Detail}
	}
	if r.Image != nil {
		st.Image = &sandbox.SpawnPull{
			Pulling:             r.Image.Pulling,
			Cached:              r.Image.Cached,
			PullDurationSeconds: r.Image.PullDurationSeconds,
		}
	}
	for _, step := range r.Steps {
		st.Steps = append(st.Steps, sandbox.SpawnMilestone{Step: string(step.Step), At: step.At.UTC().Format(time.RFC3339)})
	}
	return st
}
