package fake

import (
	"fmt"
	"maps"

	"github.com/majorcontext/dungeon/sandbox"
)

// workspaceFiles is the content of a workspace: path to bytes.
type workspaceFiles map[string][]byte

// SeedRepo stores the files of one commit of a repository, which a virtual workspace serves.
func (d *Driver) SeedRepo(repo, commit string, files map[string][]byte) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.repos[repo+"@"+commit] = maps.Clone(files)
}

func (d *Driver) mode() sandbox.WorkspaceMode {
	if d.Mode != "" {
		return d.Mode
	}
	return sandbox.WorkspaceMount
}

func (d *Driver) ensureWorkspace(spec sandbox.VolumeSpec) (sandbox.Ensured, error) {
	w := *spec.Workspace
	if err := w.Validate(); err != nil {
		return sandbox.Ensured{}, err
	}
	if !spec.Existing.IsZero() || !spec.From.IsZero() {
		return sandbox.Ensured{}, fmt.Errorf("%w: a workspace takes no Existing or From volume", sandbox.ErrWorkspaceInvalid)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.repos[w.Repo+"@"+w.Commit] == nil {
		return sandbox.Ensured{}, fmt.Errorf("%w: %s@%s is not in the store", sandbox.ErrWorkspaceInvalid, w.Repo, w.Commit)
	}
	v := d.Naming.WorkspaceVolume(Site, sandbox.Key(w.ID))
	return sandbox.Ensured{Volume: v, Workspace: sandbox.Workspace{ID: w.ID, Volume: v, Mode: d.mode(), Repo: w.Repo, Commit: w.Commit, Layers: w.Layers}}, nil
}

// serveWorkspace attaches the workspace of spec to the sandbox it starts. A mount gets a fresh overlay; a
// materialized checkout lives on the disk and is written once.
func (d *Driver) serveWorkspace(spec sandbox.Spec) error {
	w := spec.Workspace
	if w.Volume.IsZero() {
		return nil
	}
	base := d.repos[w.Repo+"@"+w.Commit]
	switch {
	case w.Volume != d.Naming.WorkspaceVolume(Site, sandbox.Key(w.ID)) || w.Mode != d.mode() || base == nil:
		return fmt.Errorf("%w: %v", sandbox.ErrWorkspaceInvalid, w.Volume)
	case w.Mode == sandbox.WorkspaceMount:
		d.overlays[spec.Box] = maps.Clone(base)
	case spec.Volume.IsZero():
		return fmt.Errorf("%w: materialize needs the disk of the box", sandbox.ErrWorkspaceInvalid)
	case d.checkouts[spec.Volume.Ref()] == nil:
		d.checkouts[spec.Volume.Ref()] = maps.Clone(base)
	}
	return nil
}

func (d *Driver) workspaceOf(box sandbox.Key) workspaceFiles {
	l := d.sandboxes[box]
	if l == nil {
		return nil
	}
	if l.workspace == sandbox.WorkspaceMount {
		return d.overlays[box]
	}
	return d.checkouts[l.created.Volume.Ref()]
}

// WorkspaceRead returns a file of the workspace of a running box.
func (d *Driver) WorkspaceRead(box sandbox.Key, path string) ([]byte, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	b, ok := d.workspaceOf(box)[path]
	return b, ok
}

// WorkspaceWrite writes a file as a process of the box does.
func (d *Driver) WorkspaceWrite(box sandbox.Key, path string, data []byte) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	files := d.workspaceOf(box)
	if files == nil {
		return fmt.Errorf("fake: %s has no workspace", box)
	}
	files[path] = data
	return nil
}

// WorkspaceResidue reports whether any overlay or checkout of the box remains.
func (d *Driver) WorkspaceResidue(box sandbox.Key) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.overlays[box] != nil {
		return true
	}
	for ref, v := range d.volumes {
		if v.box == box && d.checkouts[ref] != nil {
			return true
		}
	}
	return false
}

// taskWorkspaces serves the workspace of a task and its extra workspaces read-only, each as a copy of its commit.
func (d *Driver) taskWorkspaces(spec sandbox.TaskSpec) (map[string]workspaceFiles, error) {
	if !spec.Workspace.Volume.IsZero() && len(spec.Mounts) > 0 {
		return nil, fmt.Errorf("%w: task %q takes a workspace or a disk, not both", sandbox.ErrWorkspaceInvalid, spec.Name)
	}
	all := []sandbox.WorkspaceAt{{Workspace: spec.Workspace, Path: sandbox.WorkspacePath}}
	all = append(all, spec.Extra...)
	out := map[string]workspaceFiles{}
	for _, a := range all {
		w := a.Workspace
		if w.Volume.IsZero() {
			continue
		}
		base := d.repos[w.Repo+"@"+w.Commit]
		if w.Volume != d.Naming.WorkspaceVolume(Site, sandbox.Key(w.ID)) || w.Mode != d.mode() || base == nil {
			return nil, fmt.Errorf("%w: %v", sandbox.ErrWorkspaceInvalid, w.Volume)
		}
		out[a.Path] = maps.Clone(base)
	}
	return out, nil
}

// TaskRead returns a file of the workspace that a running task reads at mount.
func (d *Driver) TaskRead(box sandbox.Key, name, mount, file string) ([]byte, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	t := d.tasks[taskKey{box, name}]
	if t == nil {
		return nil, false
	}
	b, ok := t.workspaces[mount][file]
	return b, ok
}

// TaskResidue reports whether the node still holds a workspace of the task.
func (d *Driver) TaskResidue(box sandbox.Key, name string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	t := d.tasks[taskKey{box, name}]
	return t != nil && len(t.workspaces) > 0
}
