package kube

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"go.majorcontext.com/motte/volume"

	"go.majorcontext.com/dungeon/kube/cluster"
	"go.majorcontext.com/dungeon/sandbox"
	"go.majorcontext.com/dungeon/sandbox/imageref"
)

// GrantMinter signs the node grant of a workspace of the materialize mode.
type GrantMinter interface {
	Mint(box string, epoch uint64, repo string, ttl time.Duration) string
}

// WorkspaceConfig turns on virtual workspaces for a site. A nil Driver.Workspace keeps them off, and
// EnsureVolume with VolumeSpec.Workspace then returns errors.ErrUnsupported.
type WorkspaceConfig struct {
	// CSIDriver names the node plugin. A plain-profile site that sets it serves the mount mode.
	CSIDriver string
	// Image, StoreURL and Grants serve the materialize mode, which every other site uses: the digest-pinned
	// motte-vfsd image, the base URL of motte that the pod reaches, and the signer of the grant
	// that the init container presents. The boot Secret of the claim epoch holds the grant, so a checkout that needs more than GrantTTL fails every retry.
	Image     string
	StoreURL  string
	Grants    GrantMinter
	Runtime   string
	EnvSecret string
	// GrantTTL is the life of that grant; zero is 30 minutes.
	GrantTTL time.Duration
	// Repos, when set on a site that serves the mount mode, gives each sandbox with a workspace a read-only repos
	// volume at sandbox.ReposPath.
	Repos *ReposConfig
	// PreferredNodeTerms are preferred node-affinity terms that a pod mounting a workspace of the mount mode
	// carries. They are soft: they never restrict where the pod can run.
	PreferredNodeTerms []cluster.PreferredNodeTerm
}

// ReposConfig is the repos volume of the node plugin: the URL that the plugin asks to attach a repository, and the
// longest time that a lookup waits for it. A zero Budget keeps the plugin default.
type ReposConfig struct {
	AttachURL string
	Budget    time.Duration
}

const (
	defaultGrantTTL = 30 * time.Minute
)

// workspaceMode is the mode this site serves, or errors.ErrUnsupported while workspaces are off.
func (d *Driver) workspaceMode() (sandbox.WorkspaceMode, error) {
	cfg := d.Workspace
	switch {
	case cfg == nil:
		return "", errors.ErrUnsupported
	case cfg.CSIDriver != "" && d.Client.PlainProfile():
		return sandbox.WorkspaceMount, nil
	case cfg.Image != "" && cfg.StoreURL != "" && cfg.Grants != nil:
		return sandbox.WorkspaceMaterialize, nil
	}
	return "", fmt.Errorf("%w: the site has neither a node plugin nor the image and grant key of the checkout writer", errors.ErrUnsupported)
}

func (d *Driver) ensureWorkspace(spec sandbox.VolumeSpec) (sandbox.Ensured, error) {
	mode, err := d.workspaceMode()
	if err != nil {
		return sandbox.Ensured{}, err
	}
	w := *spec.Workspace
	if err := w.Validate(); err != nil {
		return sandbox.Ensured{}, err
	}
	if !spec.Existing.IsZero() || !spec.From.IsZero() {
		return sandbox.Ensured{}, fmt.Errorf("%w: a workspace takes no Existing or From volume", sandbox.ErrWorkspaceInvalid)
	}
	v := d.Client.Naming().WorkspaceVolume(d.Site, sandbox.Key(w.ID))
	return sandbox.Ensured{Volume: v, Workspace: sandbox.Workspace{ID: w.ID, Volume: v, Mode: mode, Repo: w.Repo, Commit: w.Commit, Layers: w.Layers}}, nil
}

// workspaceMount checks Spec.Workspace against what this site serves and returns what the pod needs. A spec
// without a workspace returns nil.
func (d *Driver) workspaceMount(spec sandbox.Spec) (*cluster.WorkspaceMount, error) {
	w := spec.Workspace
	if w.Volume.IsZero() {
		return nil, nil
	}
	mode, err := d.workspaceMode()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", sandbox.ErrWorkspaceInvalid, err)
	}
	if w.Volume != d.Client.Naming().WorkspaceVolume(d.Site, sandbox.Key(w.ID)) || w.Mode != mode {
		return nil, fmt.Errorf("%w: %s is not the %s workspace %s", sandbox.ErrWorkspaceInvalid, w.Volume.Ref(), mode, w.ID)
	}
	if err := (sandbox.WorkspaceSpec{Kind: sandbox.WorkspaceVirtual, ID: w.ID, Repo: w.Repo, Commit: w.Commit}).Validate(); err != nil {
		return nil, err
	}
	cfg := d.Workspace
	pub := volume.Publication{Workspace: w.ID, Epoch: spec.Fence.Epoch, Repo: w.Repo, Commit: w.Commit, Runtime: cfg.Runtime}
	if mode == sandbox.WorkspaceMount {
		m, err := d.mountOf(pub, w.Layers)
		if err != nil {
			return nil, err
		}
		if cfg.Repos != nil {
			m.ReposAttributes = volume.Repos{Workspace: w.ID, AttachURL: cfg.Repos.AttachURL, Budget: cfg.Repos.Budget}.Attributes()
			if _, err := volume.ParseRepos(m.ReposAttributes); err != nil {
				return nil, fmt.Errorf("%w: repos volume: %w", sandbox.ErrWorkspaceInvalid, err)
			}
		}
		return m, nil
	}
	ttl := cfg.GrantTTL
	if ttl == 0 {
		ttl = defaultGrantTTL
	}
	grant := cfg.Grants.Mint(pub.Workspace, pub.Epoch, pub.Repo, ttl)
	return &cluster.WorkspaceMount{
		Mode: mode, Image: imageref.RewriteImageRegistryHost(cfg.Image, d.ImageRegistryHost), EnvSecret: cfg.EnvSecret, Grant: sandbox.Secret(grant),
		Args: []string{
			"-api", cfg.StoreURL, "-commit", w.Commit,
			"-dest", cluster.WorkspaceDiskAt + "/" + cluster.WorkspaceDiskDir,
			"-marker", cluster.WorkspaceDiskAt + "/" + cluster.WorkspaceMarker,
			"-workspace", pub.Workspace, "-repo", pub.Repo, "-epoch", strconv.FormatUint(pub.Epoch, 10), "-runtime", cfg.Runtime, "-mount-id", "materialize-" + pub.Workspace,
		},
	}, nil
}

// mountOf builds the mount-mode workspace of a pod and validates the configured preferred node terms.
func (d *Driver) mountOf(pub volume.Publication, layers string) (*cluster.WorkspaceMount, error) {
	cfg := d.Workspace
	for _, t := range cfg.PreferredNodeTerms {
		if err := t.Validate(); err != nil {
			return nil, fmt.Errorf("%w: %w", sandbox.ErrWorkspaceInvalid, err)
		}
	}
	return &cluster.WorkspaceMount{Mode: sandbox.WorkspaceMount, CSIDriver: cfg.CSIDriver, Attributes: withLayers(pub.Attributes(), layers), Preferred: cfg.PreferredNodeTerms}, nil
}

// deleteWorkspace deletes a workspace volume. The volume names a mode and holds no provider object: the
// overlay of a mount goes with the pod that the kubelet unpublishes, and a materialized checkout goes with
// the disk of the box.
func (d *Driver) deleteWorkspace(ctx context.Context, v sandbox.Volume) error {
	d.logWrite(ctx, "DeleteVolume", v.Ref())
	_, err := d.volumeRef(v)
	return err
}

// withWorkspace adds the workspace of a create to the box spec and labels the sandbox with its mode.
func (d *Driver) withWorkspace(bs *cluster.BoxSpec, ws *cluster.WorkspaceMount, mode sandbox.WorkspaceMode) {
	if ws == nil {
		return
	}
	bs.Workspace = ws
	bs.Labels = mergeLabels(bs.Labels, map[string]string{d.Client.Labels().WorkspaceModeLabel: string(mode)})
}

func withLayers(attrs map[string]string, declared string) map[string]string {
	if declared != "" {
		attrs[sandbox.WorkspaceLayersAttribute] = declared
	}
	return attrs
}
