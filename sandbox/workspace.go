package sandbox

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// WorkspaceKind names the kind of workspace volume that EnsureVolume is asked for.
type WorkspaceKind string

// WorkspaceVirtual is a checkout that the provider serves from the version control store, in place of a clone on the box disk.
const WorkspaceVirtual WorkspaceKind = "virtual"

// WorkspaceMode is how a driver serves a virtual workspace. The driver chooses it and reports it in Ensured.Workspace.
type WorkspaceMode string

const (
	// WorkspaceMount: a node daemon serves the tree as a mounted file system and keeps the dirty edits in an overlay on the node.
	// A version control snapshot is the only durability of those edits, and the overlay goes with the sandbox.
	WorkspaceMount WorkspaceMode = "mount"
	// WorkspaceMaterialize: the checkout is written to the box disk when the box first starts, and the edits live on that disk.
	WorkspaceMaterialize WorkspaceMode = "materialize"
)

// ErrWorkspaceInvalid means a workspace spec or a Spec.Workspace is not one that the driver can serve.
var ErrWorkspaceInvalid = errors.New("sandbox: invalid workspace")

var ErrWorkspaceRefused = errors.New("sandbox: workspace refused")

// WorkspacePath is where a box sees its workspace.
const WorkspacePath = "/workspace"

// ReposPath is where a box sees the read-only repos volume of its site.
const ReposPath = "/repos"

// WorkspaceSpec asks EnsureVolume for a workspace volume. Repo is the "<forge>:<path>" text of a repository in the version control store and Commit is the full SHA that the checkout starts from.
type WorkspaceSpec struct {
	Kind WorkspaceKind
	// ID names the workspace at the version control store and in the volume ref.
	ID     string
	Repo   string
	Commit string
	Layers string
}

// Workspace is the volume fact that EnsureVolume returns for a WorkspaceSpec. A caller puts it in Spec.Workspace.
type Workspace struct {
	ID     string
	Volume Volume
	Mode   WorkspaceMode
	Repo   string
	Commit string
	Layers string
}

const (
	WorkspaceLayersAttribute = "layer-env"
	LayersEnv                = "BOX_LAYERS"
)

var commitSHA = regexp.MustCompile(`^[0-9a-f]{40}$`)

// Validate reports ErrWorkspaceInvalid for a spec that names no virtual workspace of a repository commit.
func (w WorkspaceSpec) Validate() error {
	switch {
	case w.Kind != WorkspaceVirtual:
		return fmt.Errorf("%w: kind %q", ErrWorkspaceInvalid, w.Kind)
	case w.ID == "":
		return fmt.Errorf("%w: no workspace id", ErrWorkspaceInvalid)
	case !strings.Contains(w.Repo, ":") || strings.HasSuffix(w.Repo, ":") || strings.HasPrefix(w.Repo, ":"):
		return fmt.Errorf("%w: repo %q is not <forge>:<path>", ErrWorkspaceInvalid, w.Repo)
	case !commitSHA.MatchString(w.Commit):
		return fmt.Errorf("%w: commit %q is not a full SHA", ErrWorkspaceInvalid, w.Commit)
	}
	return nil
}

// WorkspaceRefPrefix starts the ref of a workspace volume.
const WorkspaceRefPrefix = "ws-"

// WorkspaceVolume is the workspace volume of key at site.
func (n Naming) WorkspaceVolume(site string, key Key) Volume {
	return NewVolume(site, WorkspaceRefPrefix+strings.TrimPrefix(string(key), n.KeyPrefix+"_"))
}

// IsWorkspace reports whether v is a workspace volume.
func (v Volume) IsWorkspace() bool { return strings.HasPrefix(v.Ref(), WorkspaceRefPrefix) }
