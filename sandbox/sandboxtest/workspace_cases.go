package sandboxtest

import (
	"bytes"
	"slices"
	"testing"

	"github.com/majorcontext/dungeon/sandbox"
)

// WorkspaceHooks reaches the virtual workspace of a box the way the box does. A subject that sets it runs the
// workspace cases.
type WorkspaceHooks struct {
	// Modes lists the modes the driver may report.
	Modes []sandbox.WorkspaceMode
	// Repo, Commit, File and Content name a repository commit that the subject stored, and one file of it.
	Repo, Commit, File string
	Content            []byte
	// Read returns the content of path in the workspace of a running box.
	Read func(box sandbox.Key, path string) ([]byte, bool)
	// Write creates or replaces path as a process of the box does.
	Write func(box sandbox.Key, path string, data []byte) error
	// Residue reports whether the node or the disk still holds state of the workspace of box.
	Residue func(box sandbox.Key) bool
}

func hasWorkspace(s Subject) bool { return s.Workspace != nil }

func workspaceSpec(box sandbox.Key, w *WorkspaceHooks) *sandbox.WorkspaceSpec {
	return &sandbox.WorkspaceSpec{Kind: sandbox.WorkspaceVirtual, ID: string(box), Repo: w.Repo, Commit: w.Commit}
}

// startWorkspace ensures the disk and the workspace of box 1 and creates the sandbox.
func startWorkspace(t *testing.T, s Subject, f sandbox.Fence) (ws sandbox.Workspace, disk sandbox.Volume) {
	t.Helper()
	e, err := s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box1(), Fence: f, Workspace: workspaceSpec(s.box1(), s.Workspace)})
	if err != nil {
		t.Fatalf("EnsureVolume(Workspace): %v", err)
	}
	disk = mountable(t, s, s.box1(), f)
	sp := spec(s.box1(), f, disk)
	sp.Workspace = e.Workspace
	if _, err := s.Driver.Create(t.Context(), sp); err != nil {
		t.Fatalf("Create with a workspace: %v", err)
	}
	return e.Workspace, disk
}

var workspaceCases = []testCase{
	{name: "a virtual workspace reports its mode and creates no volume", needs: hasWorkspace, run: func(t *testing.T, s Subject) {
		e, err := s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box1(), Fence: fence(1, "a"), Workspace: workspaceSpec(s.box1(), s.Workspace)})
		if err != nil {
			t.Fatalf("EnsureVolume(Workspace): %v", err)
		}
		w := e.Workspace
		if !slices.Contains(s.Workspace.Modes, w.Mode) || w.Volume.IsZero() || !w.Volume.IsWorkspace() || e.Volume != w.Volume || w.Repo != s.Workspace.Repo || w.Commit != s.Workspace.Commit {
			t.Fatalf("Ensured = %+v, want a workspace volume in one of %v for %s@%s", e, s.Workspace.Modes, s.Workspace.Repo, s.Workspace.Commit)
		}
		if got := objects(t, s.Driver, sandbox.KindVolume, s.box1()); len(got) != 0 {
			t.Fatalf("a workspace created %d volumes", len(got))
		}
	}},
	{name: "a workspace spec that names no repository commit fails ErrWorkspaceInvalid", needs: hasWorkspace, run: func(t *testing.T, s Subject) {
		good := *workspaceSpec(s.box1(), s.Workspace)
		for name, bad := range map[string]sandbox.WorkspaceSpec{
			"another kind": {Kind: "lazy", ID: good.ID, Repo: good.Repo, Commit: good.Commit},
			"no id":        {Kind: good.Kind, Repo: good.Repo, Commit: good.Commit},
			"no forge":     {Kind: good.Kind, ID: good.ID, Repo: "widgets", Commit: good.Commit},
			"a short SHA":  {Kind: good.Kind, ID: good.ID, Repo: good.Repo, Commit: good.Commit[:7]},
			"an upper SHA": {Kind: good.Kind, ID: good.ID, Repo: good.Repo, Commit: "ABCDEF0123456789ABCDEF0123456789ABCDEF01"},
		} {
			_, err := s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box1(), Fence: fence(1, "a"), Workspace: &bad})
			wantErr(t, "EnsureVolume("+name+")", err, sandbox.ErrWorkspaceInvalid)
		}
	}},
	{name: "the workspace is present, a write is visible, and the sandbox names its mode", needs: hasWorkspace, run: func(t *testing.T, s Subject) {
		w := s.Workspace
		ws, _ := startWorkspace(t, s, fence(1, "a"))
		if got, ok := w.Read(s.box1(), w.File); !ok || !bytes.Equal(got, w.Content) {
			t.Fatalf("Read(%s) = %q, %v; want the committed content", w.File, got, ok)
		}
		if objs := objects(t, s.Driver, sandbox.KindSandbox, s.box1()); len(objs) != 1 || objs[0].Workspace != ws.Mode {
			t.Fatalf("List(KindSandbox) = %+v, want one sandbox that serves the %s workspace", objs, ws.Mode)
		}
		for path, data := range map[string][]byte{"added.txt": []byte("new\n"), w.File: []byte("replaced\n")} {
			if err := w.Write(s.box1(), path, data); err != nil {
				t.Fatalf("Write(%s): %v", path, err)
			}
			if got, ok := w.Read(s.box1(), path); !ok || !bytes.Equal(got, data) {
				t.Fatalf("Read(%s) after a write = %q, %v; want %q", path, got, ok, data)
			}
		}
	}},
	{name: "a replaced sandbox keeps the edits of a materialized workspace and loses those of a mount", needs: hasWorkspace, run: func(t *testing.T, s Subject) {
		w := s.Workspace
		ws, disk := startWorkspace(t, s, fence(1, "a"))
		if err := w.Write(s.box1(), w.File, []byte("edited\n")); err != nil {
			t.Fatal(err)
		}
		if err := s.Driver.Delete(t.Context(), s.box1(), fence(1, "a")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		sp := spec(s.box1(), fence(2, "b"), disk)
		sp.Workspace = ws
		if _, err := s.Driver.Create(t.Context(), sp); err != nil {
			t.Fatalf("second Create: %v", err)
		}
		want := w.Content
		if ws.Mode == sandbox.WorkspaceMaterialize {
			want = []byte("edited\n")
		}
		if got, ok := w.Read(s.box1(), w.File); !ok || !bytes.Equal(got, want) {
			t.Fatalf("Read(%s) after the sandbox was replaced = %q, %v; mode %s wants %q", w.File, got, ok, ws.Mode, want)
		}
	}},
	{name: "deleting the sandbox and the volumes leaves no overlay and no checkout", needs: hasWorkspace, run: func(t *testing.T, s Subject) {
		w := s.Workspace
		ws, disk := startWorkspace(t, s, fence(1, "a"))
		if err := w.Write(s.box1(), "added.txt", []byte("new\n")); err != nil {
			t.Fatal(err)
		}
		if !w.Residue(s.box1()) {
			t.Fatal("a running workspace holds no state, so the cleanup check proves nothing")
		}
		if err := s.Driver.Delete(t.Context(), s.box1(), fence(1, "a")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if err := s.Driver.DeleteVolume(t.Context(), ws.Volume, fence(1, "a")); err != nil {
			t.Fatalf("DeleteVolume(workspace): %v", err)
		}
		if err := s.Driver.DeleteVolume(t.Context(), disk, fence(1, "a")); err != nil {
			t.Fatalf("DeleteVolume(disk): %v", err)
		}
		if w.Residue(s.box1()) {
			t.Fatal("state of the workspace remains after the sandbox and the volumes are deleted")
		}
	}},
}
