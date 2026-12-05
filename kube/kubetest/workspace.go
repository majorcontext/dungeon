package kubetest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/motte/volume"
)

// WorkspaceNode plays the node of a virtual workspace for the pods of the fake cluster. A pod with the inline
// CSI volume gets a fresh checkout when it is first read, as the kubelet publishes a volume for a new pod, and
// loses it when the pod is gone. The init container of a materialized workspace writes into a directory that
// stands for the box disk and lives as long as the claim of that disk. Both write the files of one commit.
type WorkspaceNode struct {
	c     *Cluster
	t     *testing.T
	dir   string
	files map[string][]byte

	// Repo, Commit, File and Content name the commit that the node serves and one of its files.
	Repo, Commit, File string
	Content            []byte

	mounts map[string]mount // by pod UID
}

type mount struct {
	box sandbox.Key
	dir string
}

// NewWorkspaceNode stores a commit with two files and returns the node.
func NewWorkspaceNode(t *testing.T, c *Cluster) *WorkspaceNode {
	t.Helper()
	files := map[string][]byte{"README.md": []byte("hello\n"), "src/main.go": []byte("package main\n")}
	return &WorkspaceNode{c: c, t: t, dir: t.TempDir(), files: files, Repo: "fake:acme/widgets", Commit: "0123456789abcdef0123456789abcdef01234567", File: "README.md", Content: files["README.md"], mounts: map[string]mount{}}
}

// checkout writes the files of the commit into dest and then the marker, unless the marker is there.
func (n *WorkspaceNode) checkout(dest, marker string) error {
	if _, err := os.Stat(marker); err == nil {
		return nil
	}
	for name, data := range n.files {
		p := filepath.Join(dest, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(p, data, 0o644); err != nil {
			return err
		}
	}
	return os.WriteFile(marker, nil, 0o644)
}

func (n *WorkspaceNode) pod(box sandbox.Key) *corev1.Pod {
	pod, err := n.c.Kube.CoreV1().Pods(Namespace).Get(context.Background(), Naming.SandboxPrefix+strings.TrimPrefix(string(box), Naming.KeyPrefix+"_"), metav1.GetOptions{})
	if err != nil {
		return nil
	}
	return pod
}

// root returns the directory that the pod sees as /workspace, running the publish or the init container on first use.
func (n *WorkspaceNode) root(pod *corev1.Pod) (string, error) {
	n.reap()
	box := sandbox.Key(pod.Labels[n.c.Client.Labels().BoxIDLabel])
	for _, v := range pod.Spec.Volumes {
		if v.CSI == nil || volume.IsCtl(v.CSI.VolumeAttributes) || volume.IsRepos(v.CSI.VolumeAttributes) {
			continue
		}
		m, ok := n.mounts[string(pod.UID)]
		if !ok {
			m = mount{box: box, dir: filepath.Join(n.dir, "mount-"+string(pod.UID))}
			n.mounts[string(pod.UID)] = m
			if err := os.MkdirAll(m.dir, 0o755); err != nil {
				return "", err
			}
			if err := n.checkout(filepath.Join(m.dir, "ws"), filepath.Join(m.dir, "done")); err != nil {
				return "", err
			}
		}
		return filepath.Join(m.dir, "ws"), nil
	}
	for _, init := range pod.Spec.InitContainers {
		if init.Name != "workspace" {
			continue
		}
		disk := n.diskDir(pod)
		if err := os.MkdirAll(disk, 0o755); err != nil {
			return "", err
		}
		dest := filepath.Join(disk, cluster.WorkspaceDiskDir)
		if err := n.checkout(dest, filepath.Join(disk, cluster.WorkspaceMarker)); err != nil {
			return "", err
		}
		return dest, nil
	}
	return "", errors.New("kubetest: the pod has no workspace")
}

func (n *WorkspaceNode) diskDir(pod *corev1.Pod) string {
	for _, v := range pod.Spec.Volumes {
		if v.PersistentVolumeClaim != nil {
			return filepath.Join(n.dir, "disk-"+v.PersistentVolumeClaim.ClaimName)
		}
	}
	return filepath.Join(n.dir, "disk-none")
}

// reap plays the kubelet and the volume provisioner: it unpublishes the volume of a pod that is gone and
// removes the checkout of a disk whose claim is gone.
func (n *WorkspaceNode) reap() {
	pods, err := n.c.Kube.CoreV1().Pods(Namespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		n.t.Fatalf("list pods: %v", err)
	}
	live := map[string]bool{}
	for _, p := range pods.Items {
		live[string(p.UID)] = true
	}
	for uid, m := range n.mounts {
		if !live[uid] {
			_ = os.RemoveAll(m.dir)
			delete(n.mounts, uid)
		}
	}
	entries, _ := os.ReadDir(n.dir)
	for _, e := range entries {
		name, ok := strings.CutPrefix(e.Name(), "disk-")
		if !ok {
			continue
		}
		if _, err := n.c.Kube.CoreV1().PersistentVolumeClaims(Namespace).Get(context.Background(), name, metav1.GetOptions{}); err != nil {
			_ = os.RemoveAll(filepath.Join(n.dir, e.Name()))
		}
	}
}

// Read returns a file of the workspace of the running box.
func (n *WorkspaceNode) Read(box sandbox.Key, path string) ([]byte, bool) {
	pod := n.pod(box)
	if pod == nil {
		return nil, false
	}
	root, err := n.root(pod)
	if err != nil {
		n.t.Fatalf("workspace of %s: %v", box, err)
	}
	b, err := os.ReadFile(filepath.Join(root, path))
	return b, err == nil
}

// Write writes a file as a process of the box does.
func (n *WorkspaceNode) Write(box sandbox.Key, path string, data []byte) error {
	pod := n.pod(box)
	if pod == nil {
		return errors.New("kubetest: no pod")
	}
	root, err := n.root(pod)
	if err != nil {
		return err
	}
	p := filepath.Join(root, path)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	return os.WriteFile(p, data, 0o644)
}

// Residue reports whether a published volume of box or a checkout on a disk remains.
func (n *WorkspaceNode) Residue(box sandbox.Key) bool {
	n.reap()
	for _, m := range n.mounts {
		if m.box == box {
			return true
		}
	}
	entries, _ := os.ReadDir(n.dir)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	for _, name := range names {
		if strings.HasPrefix(name, "disk-") && strings.Contains(name, strings.TrimPrefix(string(box), Naming.KeyPrefix+"_")) {
			return true
		}
	}
	return false
}

// MountWorkspaces plays the CSI node plugin for the workspace volume of every later plain pod: publish gets the
// volume attributes with the pod UID, as the kubelet passes them. A pod whose publish fails stays creating, with
// the FailedMount event that the kubelet records.
func (c *Cluster) MountWorkspaces(publish func(ctx context.Context, attrs map[string]string) error) {
	c.mu.Lock()
	c.publish = publish
	c.mu.Unlock()
}

// publishWorkspace publishes the workspace volume of pod and reports false when the publish fails.
func (c *Cluster) publishWorkspace(pod *corev1.Pod) bool {
	c.mu.Lock()
	publish := c.publish
	c.mu.Unlock()
	if publish == nil {
		return true
	}
	for _, v := range pod.Spec.Volumes {
		if v.CSI == nil || volume.IsCtl(v.CSI.VolumeAttributes) || volume.IsRepos(v.CSI.VolumeAttributes) {
			continue
		}
		attrs := maps.Clone(v.CSI.VolumeAttributes)
		attrs[volume.PodUIDAttr] = string(pod.UID)
		err := publish(context.Background(), attrs)
		if err == nil {
			continue
		}
		pod.Status = corev1.PodStatus{
			Phase:             corev1.PodPending,
			ContainerStatuses: []corev1.ContainerStatus{{Name: "sandbox", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}}},
			Conditions:        []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue}},
		}
		ev := &corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{Name: pod.Name + "." + string(pod.UID), Namespace: Namespace},
			InvolvedObject: corev1.ObjectReference{Kind: "Pod", Name: pod.Name, Namespace: Namespace, UID: pod.UID},
			Type:           corev1.EventTypeWarning, Reason: "FailedMount", LastTimestamp: metav1.NewTime(c.Now()),
			Message: fmt.Sprintf("MountVolume.SetUp failed for volume %q : %v", v.Name, err),
		}
		if err := c.Kube.Tracker().Create(eventGVR, ev, Namespace); err != nil {
			c.t.Errorf("record the FailedMount event: %v", err)
		}
		return false
	}
	return true
}
