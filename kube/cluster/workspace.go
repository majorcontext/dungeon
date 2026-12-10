package cluster

import (
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"

	"go.majorcontext.com/motte/volume"

	"go.majorcontext.com/dungeon/sandbox"
)

const (
	workspaceVolumeName    = "workspace"
	workspaceCtlVolumeName = "workspace-ctl"
	reposVolumeName        = "repos"
	workspaceInitName      = "workspace"
	// WorkspaceDiskDir is the directory of the box disk that holds a materialized checkout.
	WorkspaceDiskDir = "workspace"
	// WorkspaceMarker is the file of the box disk that records a finished checkout.
	WorkspaceMarker = ".workspace-commit"
	// WorkspaceDiskAt is where the init container of a materialized workspace mounts the box disk.
	WorkspaceDiskAt = "/data"
)

// WorkspaceMount adds a virtual workspace to the pod of a box.
type WorkspaceMount struct {
	Mode sandbox.WorkspaceMode
	// CSIDriver and Attributes make the inline volume of the mount mode.
	CSIDriver  string
	Attributes map[string]string
	// ReposAttributes, when set, add a second inline volume of the same driver at sandbox.ReposPath.
	ReposAttributes map[string]string
	// Image, Args and Grant make the init container of the materialize mode: a digest-pinned image whose
	// entrypoint is motte-vfsd, the arguments of its materialize command, and the store grant, which the
	// boot Secret of the box holds.
	Image string
	Args  []string
	Grant sandbox.Secret
	// EnvSecret names a Secret whose keys become the environment of the init container.
	EnvSecret string
	// Preferred are soft node preferences of the mount mode. They never restrict where the pod can run.
	Preferred []PreferredNodeTerm
}

// PreferredNodeTerm is one preferred node-affinity term: the scheduler favors a node whose label Key
// matches Operator and Values, in proportion to Weight (1 to 100).
type PreferredNodeTerm struct {
	Key      string
	Operator corev1.NodeSelectorOperator
	Values   []string
	Weight   int32
}

// Validate refuses a term that the API server would refuse on every pod create.
func (t PreferredNodeTerm) Validate() error {
	if t.Weight < 1 || t.Weight > 100 {
		return fmt.Errorf("preferred node term %q: weight must be 1 to 100, got %d", t.Key, t.Weight)
	}
	if errs := validation.IsQualifiedName(t.Key); len(errs) > 0 {
		return fmt.Errorf("preferred node term key %q: %s", t.Key, strings.Join(errs, "; "))
	}
	switch t.Operator {
	case corev1.NodeSelectorOpIn, corev1.NodeSelectorOpNotIn:
		if len(t.Values) == 0 {
			return fmt.Errorf("preferred node term %q: operator %s needs values", t.Key, t.Operator)
		}
	case corev1.NodeSelectorOpExists, corev1.NodeSelectorOpDoesNotExist:
		if len(t.Values) != 0 {
			return fmt.Errorf("preferred node term %q: operator %s takes no values", t.Key, t.Operator)
		}
	case corev1.NodeSelectorOpGt, corev1.NodeSelectorOpLt:
		if _, err := strconv.ParseInt(strings.Join(t.Values, ","), 10, 64); err != nil || len(t.Values) != 1 {
			return fmt.Errorf("preferred node term %q: operator %s needs exactly one integer value", t.Key, t.Operator)
		}
		return nil
	default:
		return fmt.Errorf("preferred node term %q: operator %q", t.Key, t.Operator)
	}
	for _, v := range t.Values {
		if errs := validation.IsValidLabelValue(v); len(errs) > 0 {
			return fmt.Errorf("preferred node term %q: value %q: %s", t.Key, v, strings.Join(errs, "; "))
		}
	}
	return nil
}

func addPreferredNodeTerms(pod *corev1.PodSpec, terms []PreferredNodeTerm) {
	if len(terms) == 0 {
		return
	}
	if pod.Affinity == nil {
		pod.Affinity = &corev1.Affinity{}
	}
	if pod.Affinity.NodeAffinity == nil {
		pod.Affinity.NodeAffinity = &corev1.NodeAffinity{}
	}
	na := pod.Affinity.NodeAffinity
	for _, t := range terms {
		na.PreferredDuringSchedulingIgnoredDuringExecution = append(na.PreferredDuringSchedulingIgnoredDuringExecution, corev1.PreferredSchedulingTerm{
			Weight:     t.Weight,
			Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: t.Key, Operator: t.Operator, Values: t.Values}}},
		})
	}
}

var workspaceInitResources = corev1.ResourceList{
	corev1.ResourceCPU:              *resource.NewMilliQuantity(250, resource.DecimalSI),
	corev1.ResourceMemory:           *resource.NewQuantity(512*1024*1024, resource.BinarySI),
	corev1.ResourceEphemeralStorage: *resource.NewQuantity(256*1024*1024, resource.BinarySI),
}

// addWorkspace mounts the workspace of spec in the first container of pod.
func (k LabelKeys) addWorkspace(spec BoxSpec, pod *corev1.PodSpec) error {
	w := spec.Workspace
	if w == nil {
		return nil
	}
	main := &pod.Containers[0]
	switch w.Mode {
	case sandbox.WorkspaceMount:
		addPreferredNodeTerms(pod, w.Preferred)
		pod.Volumes = append(pod.Volumes, corev1.Volume{Name: workspaceVolumeName, VolumeSource: corev1.VolumeSource{
			CSI: &corev1.CSIVolumeSource{Driver: w.CSIDriver, VolumeAttributes: w.Attributes},
		}})
		pod.Volumes = append(pod.Volumes, corev1.Volume{Name: workspaceCtlVolumeName, VolumeSource: corev1.VolumeSource{
			CSI: &corev1.CSIVolumeSource{Driver: w.CSIDriver, VolumeAttributes: volume.CtlAttributes(w.Attributes["workspace"])},
		}})
		main.VolumeMounts = append(main.VolumeMounts,
			corev1.VolumeMount{Name: workspaceVolumeName, MountPath: sandbox.WorkspacePath},
			corev1.VolumeMount{Name: workspaceCtlVolumeName, MountPath: volume.CtlDir})
		main.Env = append(main.Env, corev1.EnvVar{Name: volume.SockEnv, Value: volume.CtlDir + "/" + volume.CtlSocket})
		if w.ReposAttributes != nil {
			pod.Volumes = append(pod.Volumes, corev1.Volume{Name: reposVolumeName, VolumeSource: corev1.VolumeSource{
				CSI: &corev1.CSIVolumeSource{Driver: w.CSIDriver, VolumeAttributes: w.ReposAttributes},
			}})
			main.VolumeMounts = append(main.VolumeMounts, corev1.VolumeMount{Name: reposVolumeName, MountPath: sandbox.ReposPath, ReadOnly: true})
		}
	case sandbox.WorkspaceMaterialize:
		if spec.DiskRef == "" {
			return fmt.Errorf("%w: a materialized workspace needs the disk of the box", sandbox.ErrWorkspaceInvalid)
		}
		if !isDigestPinned(w.Image) {
			return notDigestError(w.Image)
		}
		if len(w.Grant) == 0 {
			return fmt.Errorf("%w: a materialized workspace needs a store grant", sandbox.ErrWorkspaceInvalid)
		}
		secret, err := k.bootSecretNameFor(spec)
		if err != nil {
			return err
		}
		grant := &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: secret}, Key: volume.GrantEnv}
		main.VolumeMounts = append(main.VolumeMounts, corev1.VolumeMount{Name: diskVolumeName, MountPath: sandbox.WorkspacePath, SubPath: WorkspaceDiskDir})
		pod.InitContainers = append(pod.InitContainers, corev1.Container{
			Name:            workspaceInitName,
			Image:           w.Image,
			Args:            append([]string{"materialize"}, w.Args...),
			Env:             []corev1.EnvVar{{Name: volume.GrantEnv, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: grant}}},
			EnvFrom:         envFromSecret(w.EnvSecret),
			SecurityContext: sandboxSecurityContext(),
			VolumeMounts:    []corev1.VolumeMount{{Name: diskVolumeName, MountPath: WorkspaceDiskAt}},
			Resources:       corev1.ResourceRequirements{Requests: workspaceInitResources, Limits: workspaceInitResources},
		})
	default:
		return fmt.Errorf("%w: mode %q", sandbox.ErrWorkspaceInvalid, w.Mode)
	}
	return nil
}

func envFromSecret(name string) []corev1.EnvFromSource {
	if name == "" {
		return nil
	}
	optional := true
	return []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: name}, Optional: &optional}}}
}
