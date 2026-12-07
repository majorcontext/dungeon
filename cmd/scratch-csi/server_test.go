package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/majorcontext/dungeon/kube/scratch"
)

const (
	testUID    = "0b4f9a52-8c1e-4d7a-9f3b-2a6c5e8d1f00"
	selfUID    = "5e1f0c3a-7b2d-4e8f-a1c9-3d6b8f2e4a00"
	testVolume = "csi-0123abcd"
)

type fakeHost struct {
	mu        sync.Mutex
	mounts    map[string]string
	attached  map[string]bool
	mkfsCalls int
	failMkfs  error
	failMount error
}

func (h *fakeHost) holds(target, image string) (bool, bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	held, ok := h.mounts[target]
	return ok, ok && held == image, nil
}

func (h *fakeHost) inUse(image string) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.attached[image], nil
}

func (h *fakeHost) mkfs(context.Context, string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.mkfsCalls++
	return h.failMkfs
}

func (h *fakeHost) mount(image, target string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.failMount != nil {
		return h.failMount
	}
	h.mounts[target], h.attached[image] = image, true
	return nil
}

func (h *fakeHost) unmount(target string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.attached, h.mounts[target])
	delete(h.mounts, target)
	return nil
}

func (h *fakeHost) detach(image string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	for target, held := range h.mounts {
		if held == image {
			return fmt.Errorf("%s is mounted at %s", image, target)
		}
	}
	delete(h.attached, image)
	return nil
}

func newTestServer(t *testing.T) (*server, *fakeHost) {
	root := t.TempDir()
	h := &fakeHost{mounts: map[string]string{}, attached: map[string]bool{}}
	s := newServer(config{
		driver: "scratch.example.com", nodeID: "node-a", selfPodUID: selfUID, maxSizeMiB: 1024, budgetMiB: 1024, formats: 1,
		stateDir: filepath.Join(root, "state"), kubeletDir: filepath.Join(root, "kubelet"),
		allowedNamespaces: []string{"sandboxes"},
	}, h)
	for _, d := range []string{s.cfg.stateDir, filepath.Join(s.cfg.kubeletDir, "pods", selfUID)} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	return s, h
}

func (s *server) target(uid string) string {
	return filepath.Join(s.cfg.kubeletDir, "pods", uid, "volumes", "kubernetes.io~csi", "disk", "mount")
}

func publishRequest(s *server, uid string) *csi.NodePublishVolumeRequest {
	if err := os.MkdirAll(filepath.Dir(s.target(uid)), 0o750); err != nil {
		panic(err)
	}
	return &csi.NodePublishVolumeRequest{
		VolumeId:   testVolume,
		TargetPath: s.target(uid),
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
			AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
		},
		VolumeContext: map[string]string{
			scratch.SizeAttribute:                    "512",
			"csi.storage.k8s.io/ephemeral":           "true",
			"csi.storage.k8s.io/pod.uid":             uid,
			"csi.storage.k8s.io/pod.namespace":       "sandboxes",
			"csi.storage.k8s.io/pod.name":            "bx-a",
			"csi.storage.k8s.io/serviceAccount.name": "default",
		},
	}
}

func unpublishRequest(s *server) *csi.NodeUnpublishVolumeRequest {
	return &csi.NodeUnpublishVolumeRequest{VolumeId: testVolume, TargetPath: s.target(testUID)}
}

func pendingOf(s *server, uid string) string {
	return strings.TrimSuffix(s.imagePath(uid, testVolume), imageSuffix) + pendingSuffix
}

func TestPublishMountsOneImageOfTheSizeAndRepeatsAsANoOp(t *testing.T) {
	s, h := newTestServer(t)
	for range 2 {
		if _, err := s.NodePublishVolume(context.Background(), publishRequest(s, testUID)); err != nil {
			t.Fatalf("NodePublishVolume: %v", err)
		}
	}
	image := s.imagePath(testUID, testVolume)
	if info, err := os.Stat(image); err != nil || info.Size() != 512*mib {
		t.Fatalf("image %s: %v, %v; want 512 MiB", image, info, err)
	}
	if h.mkfsCalls != 1 || h.mounts[s.target(testUID)] != image {
		t.Fatalf("mkfs calls %d, mounts %v; want one format and the image at the target", h.mkfsCalls, h.mounts)
	}
}

func TestPublishReusesTheImageOfThePodAfterARestart(t *testing.T) {
	s, h := newTestServer(t)
	if _, err := s.NodePublishVolume(context.Background(), publishRequest(s, testUID)); err != nil {
		t.Fatal(err)
	}
	h.mounts, h.attached = map[string]string{}, map[string]bool{}
	if _, err := s.NodePublishVolume(context.Background(), publishRequest(s, testUID)); err != nil || h.mkfsCalls != 1 {
		t.Fatalf("publish after a restart: %v, mkfs calls %d; want the image kept", err, h.mkfsCalls)
	}
}

func TestPublishRefusesAKeptImageOfAnotherSize(t *testing.T) {
	s, h := newTestServer(t)
	if _, err := s.NodePublishVolume(context.Background(), publishRequest(s, testUID)); err != nil {
		t.Fatal(err)
	}
	h.mounts, h.attached = map[string]string{}, map[string]bool{}
	req := publishRequest(s, testUID)
	req.VolumeContext[scratch.SizeAttribute] = "256"
	if _, err := s.NodePublishVolume(context.Background(), req); status.Code(err) != codes.Internal || len(h.mounts) != 0 {
		t.Fatalf("publish of 256 MiB over a 512 MiB image: %v, mounts %v; want Internal and no mount", err, h.mounts)
	}
}

func TestPublishRefusesEveryInputButTheSize(t *testing.T) {
	cases := map[string]func(s *server, r *csi.NodePublishVolumeRequest){
		"unknown attribute": func(_ *server, r *csi.NodePublishVolumeRequest) { r.VolumeContext["path"] = "/etc" },
		"size not integer":  func(_ *server, r *csi.NodePublishVolumeRequest) { r.VolumeContext[scratch.SizeAttribute] = "1Gi" },
		"size padded":       func(_ *server, r *csi.NodePublishVolumeRequest) { r.VolumeContext[scratch.SizeAttribute] = "0512" },
		"size too small":    func(_ *server, r *csi.NodePublishVolumeRequest) { r.VolumeContext[scratch.SizeAttribute] = "1" },
		"size over the max": func(_ *server, r *csi.NodePublishVolumeRequest) { r.VolumeContext[scratch.SizeAttribute] = "1025" },
		"size missing":      func(_ *server, r *csi.NodePublishVolumeRequest) { delete(r.VolumeContext, scratch.SizeAttribute) },
		"not ephemeral": func(_ *server, r *csi.NodePublishVolumeRequest) {
			delete(r.VolumeContext, "csi.storage.k8s.io/ephemeral")
		},
		"other namespace":     func(_ *server, r *csi.NodePublishVolumeRequest) { r.VolumeContext[podNamespaceKey] = "kube-system" },
		"other pod's target":  func(_ *server, r *csi.NodePublishVolumeRequest) { r.VolumeContext[podUIDKey] = selfUID },
		"target outside pods": func(_ *server, r *csi.NodePublishVolumeRequest) { r.TargetPath = "/etc/mount" },
		"target traversal": func(s *server, r *csi.NodePublishVolumeRequest) {
			r.TargetPath = filepath.Join(s.cfg.kubeletDir, "pods", testUID) + "/volumes/kubernetes.io~csi/../../x/mount"
		},
		"volume id traversal": func(_ *server, r *csi.NodePublishVolumeRequest) { r.VolumeId = "../escape" },
		"read only":           func(_ *server, r *csi.NodePublishVolumeRequest) { r.Readonly = true },
		"secrets":             func(_ *server, r *csi.NodePublishVolumeRequest) { r.Secrets = map[string]string{"k": "v"} },
		"fs type":             func(_ *server, r *csi.NodePublishVolumeRequest) { r.VolumeCapability.GetMount().FsType = "xfs" },
		"mount flags": func(_ *server, r *csi.NodePublishVolumeRequest) {
			r.VolumeCapability.GetMount().MountFlags = []string{"exec"}
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			s, h := newTestServer(t)
			req := publishRequest(s, testUID)
			mutate(s, req)
			_, err := s.NodePublishVolume(context.Background(), req)
			if status.Code(err) != codes.InvalidArgument || h.mkfsCalls != 0 || len(h.mounts) != 0 {
				t.Fatalf("err %v, mkfs calls %d, mounts %v; want InvalidArgument and nothing created", err, h.mkfsCalls, h.mounts)
			}
		})
	}
}

func TestPublishFailsLoudlyAndLeavesNoImageOrPodDirectory(t *testing.T) {
	cases := map[string]func(h *fakeHost){
		"mkfs fails":  func(h *fakeHost) { h.failMkfs = errors.New("mkfs.ext4: no space") },
		"mount fails": func(h *fakeHost) { h.failMount = errors.New("mount: no loop device") },
	}
	for name, breakHost := range cases {
		t.Run(name, func(t *testing.T) {
			s, h := newTestServer(t)
			breakHost(h)
			_, err := s.NodePublishVolume(context.Background(), publishRequest(s, testUID))
			_, dirErr := os.Lstat(filepath.Join(s.cfg.stateDir, testUID))
			if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "no ") || len(h.mounts) != 0 || !errors.Is(dirErr, os.ErrNotExist) {
				t.Fatalf("err %v, mounts %v, pod directory %v; want Internal with the cause, no mount and no pod directory left", err, h.mounts, dirErr)
			}
		})
	}
}

func TestPublishKeepsAnImageItDidNotCreateWhenTheMountFails(t *testing.T) {
	s, h := newTestServer(t)
	if _, err := s.NodePublishVolume(context.Background(), publishRequest(s, testUID)); err != nil {
		t.Fatal(err)
	}
	h.mounts, h.attached, h.failMount = map[string]string{}, map[string]bool{}, errors.New("mount: busy")
	_, err := s.NodePublishVolume(context.Background(), publishRequest(s, testUID))
	if _, statErr := os.Stat(s.imagePath(testUID, testVolume)); status.Code(err) != codes.Internal || statErr != nil {
		t.Fatalf("err %v, image %v; want Internal and the kept image still there", err, statErr)
	}
}

func TestPublishOfACanceledRequestNeitherFormatsNorMounts(t *testing.T) {
	s, h := newTestServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := s.NodePublishVolume(ctx, publishRequest(s, testUID))
	if status.Code(err) != codes.Aborted || h.mkfsCalls != 0 || len(h.mounts) != 0 {
		t.Fatalf("err %v, mkfs calls %d, mounts %v; want Aborted and nothing done", err, h.mkfsCalls, h.mounts)
	}
}

func TestPublishOfASecondVolumeAtAMountedTargetIsRefused(t *testing.T) {
	s, h := newTestServer(t)
	if _, err := s.NodePublishVolume(context.Background(), publishRequest(s, testUID)); err != nil {
		t.Fatal(err)
	}
	req := publishRequest(s, testUID)
	req.VolumeId = "csi-other"
	if _, err := s.NodePublishVolume(context.Background(), req); status.Code(err) != codes.FailedPrecondition || len(h.mounts) != 1 {
		t.Fatalf("err %v, mounts %v; want FailedPrecondition and one mount", err, h.mounts)
	}
}

func TestUnpublishAtAnotherTargetKeepsAnImageThatIsStillMounted(t *testing.T) {
	s, h := newTestServer(t)
	if _, err := s.NodePublishVolume(context.Background(), publishRequest(s, testUID)); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(filepath.Dir(filepath.Dir(s.target(testUID))), "other", "mount")
	_, err := s.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{VolumeId: testVolume, TargetPath: other})
	if _, statErr := os.Stat(s.imagePath(testUID, testVolume)); status.Code(err) != codes.Internal || statErr != nil || len(h.mounts) != 1 {
		t.Fatalf("err %v, image %v, mounts %v; want Internal, the image kept and still mounted", err, statErr, h.mounts)
	}
}

func TestConcurrentPublishesStayWithinTheBudget(t *testing.T) {
	s, h := newTestServer(t)
	var wg sync.WaitGroup
	codesSeen := make(chan codes.Code, 8)
	for i := range 8 {
		req := publishRequest(s, fmt.Sprintf("%s%02d", testUID[:34], i))
		req.VolumeContext[scratch.SizeAttribute] = "300"
		wg.Go(func() {
			_, err := s.NodePublishVolume(context.Background(), req)
			codesSeen <- status.Code(err)
		})
	}
	wg.Wait()
	close(codesSeen)
	count := map[codes.Code]int{}
	for c := range codesSeen {
		count[c]++
	}
	if used, err := s.usedMiB(); err != nil || used > 1024 || len(h.mounts) != 3 || count[codes.OK] != 3 || count[codes.ResourceExhausted] != 5 {
		t.Fatalf("used %d MiB, %v, mounts %d, codes %v; want 3 volumes of 300 MiB and 5 ResourceExhausted", used, err, len(h.mounts), count)
	}
}

func TestPublishRefusesAnImageAttachedElsewhere(t *testing.T) {
	s, h := newTestServer(t)
	if _, err := s.NodePublishVolume(context.Background(), publishRequest(s, testUID)); err != nil {
		t.Fatal(err)
	}
	delete(h.mounts, s.target(testUID))
	_, err := s.NodePublishVolume(context.Background(), publishRequest(s, testUID))
	if status.Code(err) != codes.Internal || len(h.mounts) != 0 {
		t.Fatalf("err %v, mounts %v; want Internal and no second mount of an attached image", err, h.mounts)
	}
}

func TestPublishAndUnpublishLeaveAForeignMountAlone(t *testing.T) {
	s, h := newTestServer(t)
	req := publishRequest(s, testUID)
	h.mounts[s.target(testUID)] = "/elsewhere/other.img"
	_, pubErr := s.NodePublishVolume(context.Background(), req)
	_, unpubErr := s.NodeUnpublishVolume(context.Background(), unpublishRequest(s))
	if status.Code(pubErr) != codes.FailedPrecondition || status.Code(unpubErr) != codes.FailedPrecondition || h.mounts[s.target(testUID)] != "/elsewhere/other.img" {
		t.Fatalf("publish %v, unpublish %v, mounts %v; want FailedPrecondition for both and the foreign mount kept", pubErr, unpubErr, h.mounts)
	}
}

func TestPublishRefusesATargetUnderASymlink(t *testing.T) {
	s, h := newTestServer(t)
	req := publishRequest(s, testUID)
	csiDir := filepath.Dir(filepath.Dir(s.target(testUID)))
	if err := os.RemoveAll(csiDir); err != nil {
		t.Fatal(err)
	}
	elsewhere := t.TempDir()
	if err := os.Mkdir(filepath.Join(elsewhere, "disk"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(elsewhere, csiDir); err != nil {
		t.Fatal(err)
	}
	if _, err := s.NodePublishVolume(context.Background(), req); status.Code(err) != codes.Internal || len(h.mounts) != 0 {
		t.Fatalf("err %v, mounts %v; want Internal and no mount through a symlink", err, h.mounts)
	}
}

func TestPublishPastTheNodeBudgetIsRefused(t *testing.T) {
	s, h := newTestServer(t)
	if _, err := s.NodePublishVolume(context.Background(), publishRequest(s, testUID)); err != nil {
		t.Fatal(err)
	}
	other := strings.Replace(testUID, "0b", "0d", 1)
	req := publishRequest(s, other)
	req.VolumeContext[scratch.SizeAttribute] = "600"
	_, err := s.NodePublishVolume(context.Background(), req)
	if _, statErr := os.Lstat(filepath.Dir(pendingOf(s, other))); status.Code(err) != codes.ResourceExhausted || len(h.mounts) != 1 || !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("err %v, mounts %v, pod directory %v; want ResourceExhausted with 512+600 MiB over a 1024 MiB budget and no pod directory", err, h.mounts, statErr)
	}
}

func TestUnpublishReleasesEverythingAndRepeatsAsANoOp(t *testing.T) {
	s, h := newTestServer(t)
	if _, err := s.NodePublishVolume(context.Background(), publishRequest(s, testUID)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := s.NodeUnpublishVolume(context.Background(), unpublishRequest(s)); err != nil {
			t.Fatalf("NodeUnpublishVolume: %v", err)
		}
	}
	for _, p := range []string{s.target(testUID), filepath.Dir(s.imagePath(testUID, testVolume))} {
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s: %v, want it removed", p, err)
		}
	}
	if len(h.mounts) != 0 || len(h.attached) != 0 {
		t.Fatalf("mounts %v, attached %v; want none", h.mounts, h.attached)
	}
}

func TestCollectRemovesOnlyPluginImagesOfPodsTheKubeletNoLongerHas(t *testing.T) {
	s, h := newTestServer(t)
	gone := strings.Replace(testUID, "0b", "0d", 1)
	for _, uid := range []string{testUID, gone} {
		req := publishRequest(s, uid)
		req.VolumeContext[scratch.SizeAttribute] = "256"
		if _, err := s.NodePublishVolume(context.Background(), req); err != nil {
			t.Fatal(err)
		}
	}
	stray := filepath.Join(s.cfg.stateDir, gone, "notes.txt")
	strayDir := filepath.Join(s.cfg.stateDir, gone, "csi-dir.img")
	if err := os.Mkdir(strayDir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{strings.TrimSuffix(s.imagePath(gone, "csi-half"), imageSuffix) + pendingSuffix, stray} {
		if err := os.WriteFile(f, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.RemoveAll(filepath.Join(s.cfg.kubeletDir, "pods", gone)); err != nil {
		t.Fatal(err)
	}
	delete(h.mounts, s.target(gone))
	if err := s.collect(); err != nil {
		t.Fatalf("collect: %v", err)
	}
	left, _ := filepath.Glob(filepath.Join(s.cfg.stateDir, gone, "*"))
	if len(left) != 2 || left[0] != strayDir || left[1] != stray || h.attached[s.imagePath(gone, testVolume)] {
		t.Errorf("files of the gone pod %v, attached %v; want only the stray directory and file, nothing attached", left, h.attached)
	}
	if _, err := os.Stat(s.imagePath(testUID, testVolume)); err != nil {
		t.Errorf("image of the live pod: %v; want it kept", err)
	}
}

func TestCollectRemovesTheEmptyDirectoryOfAGonePod(t *testing.T) {
	s, _ := newTestServer(t)
	dir := filepath.Join(s.cfg.stateDir, testUID)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := s.collect(); err != nil {
		t.Fatalf("collect: %v", err)
	}
	if _, err := os.Lstat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("pod directory %s: %v; want it removed", dir, err)
	}
}

func TestCollectRefusesAKubeletDirThatDoesNotListThisPod(t *testing.T) {
	s, _ := newTestServer(t)
	if _, err := s.NodePublishVolume(context.Background(), publishRequest(s, testUID)); err != nil {
		t.Fatal(err)
	}
	s.cfg.kubeletDir = t.TempDir()
	if err := s.collect(); err == nil {
		t.Fatal("collect over an empty kubelet dir succeeded; want an error")
	}
	if _, err := os.Stat(s.imagePath(testUID, testVolume)); err != nil {
		t.Fatalf("image: %v; want it kept", err)
	}
}

func TestMountSourceReadsTheLastMountAtTheEscapedTarget(t *testing.T) {
	info := "36 25 7:3 / /k/pods/u/volumes/kubernetes.io~csi/my\\040disk/mount rw shared:1 - ext4 /dev/loop3 rw\n" +
		"37 36 7:4 / /k/pods/u/volumes/kubernetes.io~csi/my\\040disk/mount rw - ext4 /dev/loop4 rw\n" +
		"38 25 0:5 /k/pods/u/x /other rw - tmpfs none rw\n"
	cases := map[string]struct {
		source string
		found  bool
	}{
		"/k/pods/u/volumes/kubernetes.io~csi/my disk/mount": {"/dev/loop4", true},
		"/k/pods/u/x": {"", false},
	}
	for target, want := range cases {
		source, found, err := mountSource(bufio.NewScanner(strings.NewReader(info)), target)
		if err != nil || source != want.source || found != want.found {
			t.Errorf("mountSource(%q) = %q, %v, %v; want %q, %v", target, source, found, err, want.source, want.found)
		}
	}
}
