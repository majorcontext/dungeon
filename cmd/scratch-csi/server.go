package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/majorcontext/dungeon/kube/scratch"
)

const mib = 1 << 20

const (
	podUIDKey       = "csi.storage.k8s.io/pod.uid"
	podNamespaceKey = "csi.storage.k8s.io/pod.namespace"
	imageSuffix     = ".img"
	pendingSuffix   = ".img.new"
)

var kubeletKeys = []string{
	"csi.storage.k8s.io/ephemeral",
	"csi.storage.k8s.io/pod.name",
	podNamespaceKey,
	podUIDKey,
	"csi.storage.k8s.io/serviceAccount.name",
}

var (
	podUIDPattern   = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	volumeIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$`)
	volNamePattern  = regexp.MustCompile(`^[a-z0-9]([a-z0-9.-]{0,251}[a-z0-9])?$`)
)

var (
	errInvalid = errors.New("invalid request")
	errBudget  = errors.New("the node budget of scratch volumes is spent")
	errForeign = errors.New("the target holds another volume")
)

type host interface {
	holds(target, image string) (mounted, ours bool, err error)
	inUse(image string) (bool, error)
	mkfs(ctx context.Context, image string) error
	mount(image, target string) error
	unmount(target string) error
	detach(image string) error
}

type config struct {
	driver            string
	nodeID            string
	selfPodUID        string
	stateDir          string
	kubeletDir        string
	maxSizeMiB        int
	budgetMiB         int
	formats           int
	allowedNamespaces []string
}

type server struct {
	csi.UnimplementedIdentityServer
	csi.UnimplementedNodeServer
	cfg      config
	host     host
	locks    keyedLocks
	budgetMu sync.Mutex
	formats  chan struct{}
}

func newServer(cfg config, h host) *server {
	return &server{cfg: cfg, host: h, formats: make(chan struct{}, max(cfg.formats, 1))}
}

func (s *server) GetPluginInfo(context.Context, *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	return &csi.GetPluginInfoResponse{Name: s.cfg.driver, VendorVersion: "1"}, nil
}

func (s *server) GetPluginCapabilities(context.Context, *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	return &csi.GetPluginCapabilitiesResponse{}, nil
}

func (s *server) Probe(context.Context, *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	return &csi.ProbeResponse{}, nil
}

func (s *server) NodeGetCapabilities(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	return &csi.NodeGetCapabilitiesResponse{}, nil
}

func (s *server) NodeGetInfo(context.Context, *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	return &csi.NodeGetInfoResponse{NodeId: s.cfg.nodeID}, nil
}

func (s *server) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	sizeMiB, image, err := s.validatePublish(req)
	if err != nil {
		return nil, rpcError(err)
	}
	unlock, err := s.lockVolume(ctx, image, req.GetTargetPath())
	if err != nil {
		return nil, rpcError(err)
	}
	defer unlock()
	if err := s.publish(ctx, image, req.GetTargetPath(), sizeMiB); err != nil {
		log.Printf("publish %s: %v", req.GetTargetPath(), err)
		return nil, rpcError(err)
	}
	return &csi.NodePublishVolumeResponse{}, nil
}

func (s *server) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	if !volumeIDPattern.MatchString(req.GetVolumeId()) {
		return nil, rpcError(fmt.Errorf("%w: volume id", errInvalid))
	}
	uid, err := s.targetPodUID(req.GetTargetPath())
	if err != nil {
		return nil, rpcError(err)
	}
	image := s.imagePath(uid, req.GetVolumeId())
	unlock, err := s.lockVolume(ctx, image, req.GetTargetPath())
	if err != nil {
		return nil, rpcError(err)
	}
	defer unlock()
	if err := s.unpublish(image, req.GetTargetPath()); err != nil {
		log.Printf("unpublish %s: %v", req.GetTargetPath(), err)
		return nil, rpcError(err)
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

func rpcError(err error) error {
	switch {
	case errors.Is(err, errInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, errBudget):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, errForeign):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.Aborted, err.Error())
	}
	return status.Error(codes.Internal, err.Error())
}

func (s *server) validatePublish(req *csi.NodePublishVolumeRequest) (int, string, error) {
	if !volumeIDPattern.MatchString(req.GetVolumeId()) {
		return 0, "", fmt.Errorf("%w: volume id", errInvalid)
	}
	if req.GetReadonly() || len(req.GetSecrets()) > 0 || len(req.GetPublishContext()) > 0 || req.GetStagingTargetPath() != "" {
		return 0, "", fmt.Errorf("%w: only a writable volume without secrets, staging or publish context is served", errInvalid)
	}
	vc := req.GetVolumeCapability()
	m := vc.GetMount()
	if m == nil || (m.GetFsType() != "" && m.GetFsType() != "ext4") || len(m.GetMountFlags()) > 0 || m.GetVolumeMountGroup() != "" {
		return 0, "", fmt.Errorf("%w: only a mount volume with no fsType, flags or group is served", errInvalid)
	}
	if mode := vc.GetAccessMode().GetMode(); mode != csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER && mode != csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER {
		return 0, "", fmt.Errorf("%w: only a single node writer volume is served", errInvalid)
	}
	attrs := req.GetVolumeContext()
	if attrs["csi.storage.k8s.io/ephemeral"] != "true" {
		return 0, "", fmt.Errorf("%w: only an inline ephemeral volume is served", errInvalid)
	}
	for k := range attrs {
		if k != scratch.SizeAttribute && !slices.Contains(kubeletKeys, k) {
			return 0, "", fmt.Errorf("%w: attribute %q", errInvalid, k)
		}
	}
	if !slices.Contains(s.cfg.allowedNamespaces, attrs[podNamespaceKey]) {
		return 0, "", fmt.Errorf("%w: namespace %q may not publish a scratch volume", errInvalid, attrs[podNamespaceKey])
	}
	raw := attrs[scratch.SizeAttribute]
	sizeMiB, err := strconv.Atoi(raw)
	if err != nil || strconv.Itoa(sizeMiB) != raw || sizeMiB < 64 || sizeMiB > s.cfg.maxSizeMiB {
		return 0, "", fmt.Errorf("%w: %s %q must be an integer from 64 to %d", errInvalid, scratch.SizeAttribute, raw, s.cfg.maxSizeMiB)
	}
	uid, err := s.targetPodUID(req.GetTargetPath())
	if err != nil {
		return 0, "", err
	}
	if uid != attrs[podUIDKey] {
		return 0, "", fmt.Errorf("%w: the target path does not belong to the pod", errInvalid)
	}
	return sizeMiB, s.imagePath(uid, req.GetVolumeId()), nil
}

func (s *server) targetPodUID(target string) (string, error) {
	rest, ok := strings.CutPrefix(target, filepath.Join(s.cfg.kubeletDir, "pods")+"/")
	parts := strings.Split(rest, "/")
	if !ok || filepath.Clean(target) != target || len(parts) != 5 || !podUIDPattern.MatchString(parts[0]) ||
		parts[1] != "volumes" || parts[2] != "kubernetes.io~csi" || !volNamePattern.MatchString(parts[3]) || parts[4] != "mount" {
		return "", fmt.Errorf("%w: target path %q is not a pod CSI volume of the kubelet", errInvalid, target)
	}
	return parts[0], nil
}

func (s *server) imagePath(podUID, volumeID string) string {
	return filepath.Join(s.cfg.stateDir, podUID, volumeID+imageSuffix)
}

func (s *server) lockVolume(ctx context.Context, image, target string) (func(), error) {
	unlockImage, err := s.locks.lock(ctx, "image:"+image)
	if err != nil {
		return nil, err
	}
	unlockTarget, err := s.locks.lock(ctx, "target:"+target)
	if err != nil {
		unlockImage()
		return nil, err
	}
	return func() { unlockTarget(); unlockImage() }, nil
}

func (s *server) publish(ctx context.Context, image, target string, sizeMiB int) error {
	mounted, ours, err := s.host.holds(target, image)
	if err != nil {
		return err
	}
	if mounted {
		if !ours {
			return fmt.Errorf("%w: %s", errForeign, target)
		}
		return checkImage(image, sizeMiB)
	}
	if err := prepareTarget(target); err != nil {
		return err
	}
	created, err := s.ensureImage(ctx, image, sizeMiB)
	if err != nil {
		return err
	}
	err = s.attach(ctx, image, target)
	if err != nil && created {
		err = errors.Join(err, s.drop(image))
	}
	return err
}

func (s *server) attach(ctx context.Context, image, target string) error {
	if busy, err := s.host.inUse(image); err != nil || busy {
		return errors.Join(err, errorIf(busy, "image %s is attached but not mounted at the target", image))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.host.mount(image, target)
}

func (s *server) drop(image string) error {
	s.budgetMu.Lock()
	defer s.budgetMu.Unlock()
	return errors.Join(removeFile(image), removeEmptyDir(filepath.Dir(image)))
}

func resolvesToItself(dir string) error {
	real, err := filepath.EvalSymlinks(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return errorIf(real != dir, "%s resolves to %s", dir, real)
}

func prepareTarget(target string) error {
	parent := filepath.Dir(target)
	if real, err := filepath.EvalSymlinks(parent); err != nil || real != parent {
		return errors.Join(err, errorIf(err == nil, "%s resolves to %s", parent, real))
	}
	if err := os.Mkdir(target, 0o750); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	return requireDir(target)
}

func requireDir(p string) error {
	info, err := os.Lstat(p)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", p)
	}
	return nil
}

func checkImage(image string, sizeMiB int) error {
	info, err := os.Lstat(image)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file", image)
	}
	if info.Size() != int64(sizeMiB)*mib {
		return fmt.Errorf("image %s has %d bytes, want %d MiB", image, info.Size(), sizeMiB)
	}
	return nil
}

func (s *server) ensureImage(ctx context.Context, image string, sizeMiB int) (bool, error) {
	if err := resolvesToItself(filepath.Dir(image)); err != nil {
		return false, err
	}
	err := checkImage(image, sizeMiB)
	if !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	tmp := strings.TrimSuffix(image, imageSuffix) + pendingSuffix
	if err := s.reserve(tmp, sizeMiB); err != nil {
		return false, err
	}
	if err := s.format(ctx, tmp); err != nil {
		return false, errors.Join(err, s.drop(tmp))
	}
	s.budgetMu.Lock()
	defer s.budgetMu.Unlock()
	if err := os.Rename(tmp, image); err != nil {
		return false, errors.Join(err, removeFile(tmp), removeEmptyDir(filepath.Dir(tmp)))
	}
	return true, nil
}

func (s *server) reserve(tmp string, sizeMiB int) error {
	s.budgetMu.Lock()
	defer s.budgetMu.Unlock()
	dir := filepath.Dir(tmp)
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	if err := s.create(tmp, sizeMiB); err != nil {
		return errors.Join(err, removeEmptyDir(dir))
	}
	return nil
}

func (s *server) create(tmp string, sizeMiB int) error {
	if err := errors.Join(requireDir(filepath.Dir(tmp)), resolvesToItself(filepath.Dir(tmp))); err != nil {
		return err
	}
	if err := removeFile(tmp); err != nil {
		return err
	}
	used, err := s.usedMiB()
	if err != nil {
		return err
	}
	if used+int64(sizeMiB) > int64(s.cfg.budgetMiB) {
		return fmt.Errorf("%w: %d MiB used, %d MiB asked, %d MiB budget", errBudget, used, sizeMiB, s.cfg.budgetMiB)
	}
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if err := errors.Join(f.Truncate(int64(sizeMiB)*mib), f.Close()); err != nil {
		return errors.Join(err, removeFile(tmp))
	}
	return nil
}

func (s *server) format(ctx context.Context, image string) error {
	select {
	case s.formats <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-s.formats }()
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.host.mkfs(ctx, image)
}

func (s *server) usedMiB() (int64, error) {
	var total int64
	for _, pattern := range []string{"*/*" + imageSuffix, "*/*" + pendingSuffix} {
		files, err := filepath.Glob(filepath.Join(s.cfg.stateDir, pattern))
		if err != nil {
			return 0, err
		}
		for _, f := range files {
			info, err := os.Lstat(f)
			if err != nil {
				return 0, err
			}
			total += (info.Size() + mib - 1) / mib
		}
	}
	return total, nil
}

func (s *server) unpublish(image, target string) error {
	if err := resolvesToItself(filepath.Dir(target)); err != nil {
		return err
	}
	mounted, ours, err := s.host.holds(target, image)
	if err != nil {
		return err
	}
	if mounted {
		if !ours {
			return fmt.Errorf("%w: %s", errForeign, target)
		}
		if err := s.host.unmount(target); err != nil {
			return err
		}
	}
	if info, err := os.Lstat(target); err == nil && !info.IsDir() {
		return fmt.Errorf("%s is not a directory", target)
	}
	if err := os.Remove(target); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return s.release(image)
}

func (s *server) release(image string) error {
	dir := filepath.Dir(image)
	if err := resolvesToItself(dir); err != nil {
		return err
	}
	if err := s.host.detach(image); err != nil {
		return err
	}
	s.budgetMu.Lock()
	defer s.budgetMu.Unlock()
	for _, p := range []string{image, strings.TrimSuffix(image, imageSuffix) + pendingSuffix} {
		if err := removeFile(p); err != nil {
			return err
		}
	}
	return removeEmptyDir(dir)
}

func removeEmptyDir(dir string) error {
	info, err := os.Lstat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", dir)
	}
	if err := os.Remove(dir); err != nil && !errors.Is(err, fs.ErrNotExist) && !isNotEmpty(err) {
		return err
	}
	return nil
}

func removeFile(p string) error {
	info, err := os.Lstat(p)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file", p)
	}
	return os.Remove(p)
}

func (s *server) collect() error {
	pods := filepath.Join(s.cfg.kubeletDir, "pods")
	if err := requireDir(filepath.Join(pods, s.cfg.selfPodUID)); err != nil {
		return fmt.Errorf("the kubelet pod directory %s does not list this pod, so no image is collected: %w", pods, err)
	}
	entries, err := os.ReadDir(s.cfg.stateDir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.IsDir() || !podUIDPattern.MatchString(e.Name()) {
			continue
		}
		if _, err := os.Lstat(filepath.Join(pods, e.Name())); !errors.Is(err, fs.ErrNotExist) {
			if err != nil {
				log.Printf("collect: %v", err)
			}
			continue
		}
		s.collectPod(filepath.Join(s.cfg.stateDir, e.Name()))
	}
	return nil
}

func (s *server) collectPod(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		log.Printf("collect: %v", err)
		return
	}
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), pendingSuffix)
		if !ok {
			name, ok = strings.CutSuffix(e.Name(), imageSuffix)
		}
		if !ok || !e.Type().IsRegular() || !volumeIDPattern.MatchString(name) {
			log.Printf("collect: leaving %s, which is not an image of the plugin", filepath.Join(dir, e.Name()))
			continue
		}
		image := filepath.Join(dir, name+imageSuffix)
		log.Printf("collect %s: its pod is gone", image)
		if err := s.release(image); err != nil {
			log.Printf("collect %s: %v", image, err)
		}
	}
	s.budgetMu.Lock()
	defer s.budgetMu.Unlock()
	if err := removeEmptyDir(dir); err != nil {
		log.Printf("collect: %v", err)
	}
}

type keyedLocks struct {
	mu   sync.Mutex
	held map[string]chan struct{}
}

func (l *keyedLocks) lock(ctx context.Context, key string) (func(), error) {
	for {
		l.mu.Lock()
		if l.held == nil {
			l.held = map[string]chan struct{}{}
		}
		busy, ok := l.held[key]
		if !ok {
			mine := make(chan struct{})
			l.held[key] = mine
			l.mu.Unlock()
			return func() {
				l.mu.Lock()
				delete(l.held, key)
				l.mu.Unlock()
				close(mine)
			}, nil
		}
		l.mu.Unlock()
		select {
		case <-busy:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func errorIf(cond bool, format string, args ...any) error {
	if !cond {
		return nil
	}
	return fmt.Errorf(format, args...)
}

func isNotEmpty(err error) bool {
	return errors.Is(err, syscall.ENOTEMPTY) || errors.Is(err, syscall.EEXIST)
}

func mountSource(sc *bufio.Scanner, target string) (string, bool, error) {
	var source string
	var found bool
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		sep := slices.Index(fields, "-")
		if len(fields) < 5 || sep < 0 || len(fields) < sep+3 || unescapeMountinfo(fields[4]) != target {
			continue
		}
		source, found = unescapeMountinfo(fields[sep+2]), true
	}
	return source, found, sc.Err()
}

func unescapeMountinfo(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if n, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(n))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
