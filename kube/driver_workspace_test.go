package kube

import (
	"errors"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/majorcontext/dungeon/kube/kubetest"
	"github.com/majorcontext/dungeon/sandbox"
)

func reposDriver(t *testing.T, repos *ReposConfig) (*Driver, sandbox.Spec) {
	c := kubetest.New(t)
	c.Client.Plain = true
	d := &Driver{Client: c.Client, Site: "s", Workspace: &WorkspaceConfig{CSIDriver: "csi.example.test", Repos: repos}}
	w := sandbox.Workspace{ID: "w1", Mode: sandbox.WorkspaceMount, Repo: "forge:a/b", Commit: strings.Repeat("a", 40)}
	w.Volume = c.Client.Naming().WorkspaceVolume("s", sandbox.Key(w.ID))
	return d, sandbox.Spec{Workspace: w, Fence: sandbox.Fence{Epoch: 1}}
}

func TestWorkspaceMountCarriesTheReposVolumeOnlyWhenConfigured(t *testing.T) {
	d, spec := reposDriver(t, &ReposConfig{AttachURL: "http://attach.example.test/x", Budget: 10 * time.Second})
	m, err := d.workspaceMount(spec)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"volume": "repos", "workspace": "w1", "attach-url": "http://attach.example.test/x", "attach-budget": "10s"}
	if len(m.ReposAttributes) != len(want) {
		t.Errorf("repos attributes = %v; want %v", m.ReposAttributes, want)
	}
	for k, v := range want {
		if m.ReposAttributes[k] != v {
			t.Errorf("repos attribute %s = %q; want %q", k, m.ReposAttributes[k], v)
		}
	}
	d.Workspace.Repos.Budget = 0
	if m, _ = d.workspaceMount(spec); len(m.ReposAttributes) != 3 || m.ReposAttributes["attach-budget"] != "" {
		t.Errorf("repos attributes with a zero budget = %v; want no attach-budget", m.ReposAttributes)
	}
	d.Workspace.Repos = nil
	if m, _ = d.workspaceMount(spec); m.ReposAttributes != nil {
		t.Errorf("repos attributes without a repos config = %v; want none", m.ReposAttributes)
	}
}

func TestWorkspaceMountRefusesAReposConfigThatNodePluginRefuses(t *testing.T) {
	for _, repos := range []*ReposConfig{{}, {AttachURL: "http://u:p@attach.example.test"}, {AttachURL: "http://attach.example.test", Budget: time.Hour}} {
		d, spec := reposDriver(t, repos)
		if _, err := d.workspaceMount(spec); !errors.Is(err, sandbox.ErrWorkspaceInvalid) {
			t.Errorf("repos config %+v: err = %v; want ErrWorkspaceInvalid", *repos, err)
		}
	}
}

func TestInspectReportsThePodUIDOfTheSandbox(t *testing.T) {
	c := kubetest.New(t)
	d := &Driver{Client: c.Client, Site: "s"}
	const key = sandbox.Key("box_01h455vb4pex5vsknk084sn02q")
	if st, err := d.Inspect(t.Context(), key); err != nil || st.PodUID != "" {
		t.Fatalf("Inspect of no sandbox = %+v, %v; want an empty PodUID", st, err)
	}
	c.Plant(sandbox.Object{Kind: sandbox.KindSandbox, Box: key, Fence: sandbox.Fence{Epoch: 1, Token: "t"}})
	name, _ := c.Client.Naming().SandboxName(key)
	pod, err := c.Kube.CoreV1().Pods(kubetest.Namespace).Get(t.Context(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if st, err := d.Inspect(t.Context(), key); err != nil || st.PodUID == "" || st.PodUID != string(pod.UID) {
		t.Errorf("Inspect PodUID = %q, %v; want the pod UID %q", st.PodUID, err, pod.UID)
	}
}
