package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const dropIn = "/host/etc/containerd/conf.d/runsc.toml"

var installName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)

type installPaths struct {
	hostDir, restartMarker, verifiedMarker, quarantinedMarker, runscBinary, tempPattern, smokePattern, smokePrefix string
	build, verifyHandler, runscConfig, containerdConfig, verifyConfig                                              string
}

func newInstallPaths(name string) installPaths {
	nodeDir := "/var/lib/google/" + name
	// containerd can record only the type for a container; a name off its PATH loses the container at a restart.
	shim := nodeDir + "/containerd-shim-runsc-v1"
	runtime := func(handler string) string {
		return `[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.` + handler + `]
  runtime_type = "` + shim + `"
  runtime_path = "` + shim + `"
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.` + handler + `.options]
  TypeUrl = "io.containerd.runsc.v1.options"
  ConfigPath = "` + nodeDir + `/runsc.toml"
`
	}
	verifyHandler := name + "-verify"
	return installPaths{
		hostDir:           "/host" + nodeDir,
		restartMarker:     "/host/etc/containerd/conf.d/." + name + "-restart",
		verifiedMarker:    "/host/run/" + name + "-verified",
		quarantinedMarker: "/" + name + "-quarantined",
		runscBinary:       nodeDir + "/runsc",
		tempPattern:       "." + name + "-*",
		smokePattern:      name + "-smoke-*.json",
		smokePrefix:       name + "-smoke-",
		verifyHandler:     verifyHandler,
		runscConfig: `binary_name = "` + nodeDir + `/runsc"
[runsc_config]
  platform = "systrap"
  file-access-mounts = "exclusive"
  dcache = "100000"
  host-uds = "all"
`,
		containerdConfig: "version = 2\n" + runtime("runsc") + runtime(verifyHandler),
		verifyConfig:     "version = 2\n" + runtime(verifyHandler),
	}
}

func (p installPaths) verified() bool {
	data, err := os.ReadFile(p.verifiedMarker)
	return err == nil && p.build != "" && string(data) == p.build+"\n"
}

func (p installPaths) wantDropIn() string {
	if p.verified() {
		return p.containerdConfig
	}
	return p.verifyConfig
}

func (p installPaths) ready(drop string) error {
	if _, err := os.Lstat(p.quarantinedMarker); err == nil {
		return nil
	}
	if !p.verified() {
		return errors.New("the runtime is not verified on this boot")
	}
	if !sameFile(drop, []byte(p.containerdConfig), 0644) {
		return errors.New("the runsc handler is not enabled")
	}
	if _, err := os.Lstat(p.restartMarker); !errors.Is(err, fs.ErrNotExist) {
		return errors.New("a containerd restart is pending")
	}
	return nil
}

func (p installPaths) setVerified(verified bool, reconcile func(config string) error) error {
	if verified {
		if err := p.writeFile(p.verifiedMarker, []byte(p.build+"\n"), 0644); err != nil {
			return err
		}
		return reconcile(p.containerdConfig)
	}
	if err := os.Remove(p.verifiedMarker); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return reconcile(p.verifyConfig)
}

func (p installPaths) reconcileHost(ctx context.Context) func(config string) error {
	return func(config string) error {
		return reconcileContainerd(p, containerdMain, dropIn, p.restartMarker, config, p.writeFile, func() error {
			_, err := hostCommand(ctx, "systemctl", "restart", "containerd")
			return err
		})
	}
}

func sameFile(path string, data []byte, mode fs.FileMode) bool {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != mode {
		return false
	}
	existing, err := os.ReadFile(path)
	return err == nil && bytes.Equal(existing, data)
}

func (p installPaths) writeFile(path string, data []byte, mode fs.FileMode) error {
	if sameFile(path, data, mode) {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), p.tempPattern)
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(f.Name()) }()
	if _, err = f.Write(data); err == nil {
		err = f.Chmod(mode)
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

type hostFile struct {
	data []byte
	mode fs.FileMode
}

func install(ctx context.Context, p installPaths) (fileSnapshot, error) {
	config := filepath.Join(p.hostDir, "runsc.toml")
	targets := map[string]hostFile{config: {[]byte(p.runscConfig), 0644}}
	err := filepath.WalkDir("/binaries", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		targets[filepath.Join(p.hostDir, strings.TrimPrefix(path, "/binaries"))] = hostFile{data, 0755}
		return err
	})
	if err != nil {
		return nil, err
	}
	if err := p.revokeIfChanged(targets, p.reconcileHost(ctx)); err != nil {
		return nil, err
	}
	files := make(fileSnapshot)
	for path, f := range targets {
		if err := p.writeFile(path, f.data, f.mode); err != nil {
			return nil, err
		}
		if path == config {
			continue
		}
		info, err := os.Lstat(path)
		if err != nil {
			return nil, err
		}
		files[path] = info
	}
	if err := p.reconcileHost(ctx)(p.wantDropIn()); err != nil {
		return nil, err
	}
	return files, nil
}

func (p installPaths) revokeIfChanged(targets map[string]hostFile, reconcile func(config string) error) error {
	for path, f := range targets {
		if !sameFile(path, f.data, f.mode) {
			return p.setVerified(false, reconcile)
		}
	}
	return nil
}

func reconcileContainerd(p installPaths, main, drop, marker, dropConfig string, write func(string, []byte, fs.FileMode) error, restart func() error) error {
	info, err := os.Lstat(main)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("containerd config is not a regular file")
	}
	config, err := os.ReadFile(main)
	if err != nil {
		return err
	}
	updated, err := ensureContainerdImport(config)
	if err != nil {
		return err
	}
	mainChanged := !bytes.Equal(config, updated)
	dropChanged := !sameFile(drop, []byte(dropConfig), 0644)
	if mainChanged || dropChanged {
		if err := write(marker, []byte("pending\n"), 0644); err != nil {
			return err
		}
	}
	if mainChanged {
		if err := write(main, updated, info.Mode().Perm()); err != nil {
			return err
		}
	}
	if dropChanged {
		if err := write(drop, []byte(dropConfig), 0644); err != nil {
			return err
		}
	}
	if _, err := os.Stat(marker); err == nil {
		if err := restart(); err != nil {
			return err
		}
		if err := os.Remove(marker); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	return nil
}

func hostCommand(ctx context.Context, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/proc/self/exe", append([]string{"host-exec"}, args...)...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	output, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("%s: %w: %s", args[0], err, strings.TrimSpace(stderr.String()))
	}
	return strings.TrimSpace(string(output)), nil
}

func verify(ctx context.Context, p installPaths, version, smokeLabel string) error {
	out, err := hostCommand(ctx, p.runscBinary, "--version")
	if err != nil {
		return err
	}
	fields := strings.Fields(out)
	if len(fields) < 3 || fields[2] != "release-"+version {
		return fmt.Errorf("runsc version does not match release-%s", version)
	}
	return smoke(ctx, p, smokeLabel)
}
