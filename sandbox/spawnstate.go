package sandbox

import "time"

// SpawnView is the console spawn progress of a box. Its JSON is the wire form
// of SpawnView.
type SpawnView struct {
	Phase        string           `json:"phase"`
	Detail       string           `json:"detail,omitempty"`
	Ready        bool             `json:"ready"`
	GoldenVolume string           `json:"golden_volume,omitempty"`
	Scheduling   *SpawnSubstate   `json:"scheduling,omitempty"`
	Image        *SpawnPull       `json:"image,omitempty"`
	Steps        []SpawnMilestone `json:"steps,omitempty"`
	BootStage    *SpawnBoot       `json:"boot_stage,omitempty"`
}

// SpawnSubstate is the scheduling sub-state of a pod that is not scheduled yet.
type SpawnSubstate struct {
	Substate string `json:"substate,omitempty"`
	Detail   string `json:"detail,omitempty"`
}

// SpawnPull is the image pull sub-state.
type SpawnPull struct {
	Pulling             bool     `json:"pulling,omitempty"`
	Cached              bool     `json:"cached,omitempty"`
	PullDurationSeconds *float64 `json:"pull_duration_seconds,omitempty"`
}

// SpawnMilestone is one spawn milestone with its RFC 3339 timestamp.
type SpawnMilestone struct {
	Step string `json:"step"`
	At   string `json:"at"`
}

// SpawnBoot is the boot stage that the box reports.
type SpawnBoot struct {
	Stage  string `json:"stage"`
	Detail string `json:"detail,omitempty"`
}

var consoleSteps = map[string]bool{"scheduled": true, "disk_attached": true, "image_pulled": true, "container_started": true, "ready": true}

// SpawnStateOf renders the spawn state of a box from its Status, as the console shows it.
func SpawnStateOf(st Status, spawning bool) SpawnView {
	var out SpawnView
	switch st.Phase {
	case PhaseRunning:
		out.Phase, out.Ready = "ready", true
		if spawning {
			out.Phase, out.Ready = "starting", false
		}
	case PhasePending, PhaseStarting:
		out.Phase, out.Detail = st.Detail, st.Message
	case PhaseGone, PhaseExited, PhaseUnknown:
		out.Phase, out.Detail, out.Ready = st.Detail, st.Message, st.Detail == "ready"
		if spawning && out.Ready {
			out.Phase, out.Ready = "starting", false
		}
	case PhaseImageError:
		out.Phase, out.Detail = "image_error", st.Detail
	case PhaseInitError:
		out.Phase, out.Detail = "init_container_error", st.Detail
	case PhaseCrashLoop:
		out.Phase, out.Detail = "container_crash_loop", st.Detail
	default:
		out.Phase, out.Detail = "unknown", st.Message
	}
	if sc := st.Schedule; sc != nil && sc.Substate != "" {
		out.Scheduling = &SpawnSubstate{Substate: sc.Substate, Detail: sc.Message}
	}
	if p := st.Progress; p != nil {
		out.GoldenVolume = p.Volume
		if im := p.Image; im != nil {
			out.Image = &SpawnPull{Pulling: im.Pulling, Cached: im.Cached}
			if im.Duration > 0 {
				secs := im.Duration.Seconds()
				out.Image.PullDurationSeconds = &secs
			}
		}
		for _, s := range p.Steps {
			if !consoleSteps[s.Name] {
				continue
			}
			out.Steps = append(out.Steps, SpawnMilestone{Step: s.Name, At: s.At.UTC().Format(time.RFC3339)})
		}
	}
	return out
}
