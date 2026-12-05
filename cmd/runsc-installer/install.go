package main

import (
	"bytes"
	"context"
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
	hostDir, restartMarker, runscBinary, tempPattern, smokePattern, smokePrefix, runscConfig, containerdConfig string
}

func newInstallPaths(name string) installPaths {
	nodeDir := "/var/lib/google/" + name
	return installPaths{
		hostDir:       "/host" + nodeDir,
		restartMarker: "/host/etc/containerd/conf.d/." + name + "-restart",
		runscBinary:   nodeDir + "/runsc",
		tempPattern:   "." + name + "-*",
		smokePattern:  name + "-smoke-*.json",
		smokePrefix:   name + "-smoke-",
		runscConfig: `binary_name = "` + nodeDir + `/runsc"
[runsc_config]
  platform = "systrap"
  file-access-mounts = "exclusive"
  dcache = "100000"
  host-uds = "all"
`,
		containerdConfig: `version = 2
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.runsc]
  runtime_type = "io.containerd.runsc.v1"
  runtime_path = "` + nodeDir + `/containerd-shim-runsc-v1"
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.runsc.options]
  TypeUrl = "io.containerd.runsc.v1.options"
  ConfigPath = "` + nodeDir + `/runsc.toml"
`,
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

func install(ctx context.Context, p installPaths) (fileSnapshot, error) {
	files := make(fileSnapshot)
	err := filepath.WalkDir("/binaries", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		hostPath := filepath.Join(p.hostDir, strings.TrimPrefix(path, "/binaries"))
		if err := p.writeFile(hostPath, data, 0755); err != nil {
			return err
		}
		info, err := os.Lstat(hostPath)
		if err != nil {
			return err
		}
		files[hostPath] = info
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := p.writeFile(filepath.Join(p.hostDir, "runsc.toml"), []byte(p.runscConfig), 0644); err != nil {
		return nil, err
	}
	if err := reconcileContainerd(p, containerdMain, dropIn, p.restartMarker, p.writeFile, func() error {
		_, err := hostCommand(ctx, "systemctl", "restart", "containerd")
		return err
	}); err != nil {
		return nil, err
	}
	return files, nil
}

func reconcileContainerd(p installPaths, main, drop, marker string, write func(string, []byte, fs.FileMode) error, restart func() error) error {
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
	dropChanged := !sameFile(drop, []byte(p.containerdConfig), 0644)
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
		if err := write(drop, []byte(p.containerdConfig), 0644); err != nil {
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
