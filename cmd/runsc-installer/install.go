package main

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

const hostDir = "/host/var/lib/google/boxes-runsc"
const dropIn = "/host/etc/containerd/conf.d/runsc.toml"
const restartMarker = "/host/etc/containerd/conf.d/.boxes-runsc-restart"
const runscConfig = `binary_name = "/var/lib/google/boxes-runsc/runsc"
[runsc_config]
  platform = "systrap"
  file-access-mounts = "exclusive"
  dcache = "100000"
  host-uds = "all"
`
const containerdConfig = `version = 2
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.runsc]
  runtime_type = "io.containerd.runsc.v1"
  runtime_path = "/var/lib/google/boxes-runsc/containerd-shim-runsc-v1"
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.runsc.options]
  TypeUrl = "io.containerd.runsc.v1.options"
  ConfigPath = "/var/lib/google/boxes-runsc/runsc.toml"
`

func sameFile(path string, data []byte, mode fs.FileMode) bool {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != mode {
		return false
	}
	existing, err := os.ReadFile(path)
	return err == nil && bytes.Equal(existing, data)
}

func writeFile(path string, data []byte, mode fs.FileMode) error {
	if sameFile(path, data, mode) {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".boxes-runsc-*")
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

func install(ctx context.Context) (fileSnapshot, error) {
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
		hostPath := filepath.Join(hostDir, strings.TrimPrefix(path, "/binaries"))
		if err := writeFile(hostPath, data, 0755); err != nil {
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
	if err := writeFile(filepath.Join(hostDir, "runsc.toml"), []byte(runscConfig), 0644); err != nil {
		return nil, err
	}
	if err := reconcileContainerd(containerdMain, dropIn, restartMarker, writeFile, func() error {
		_, err := hostCommand(ctx, "systemctl", "restart", "containerd")
		return err
	}); err != nil {
		return nil, err
	}
	return files, nil
}

func reconcileContainerd(main, drop, marker string, write func(string, []byte, fs.FileMode) error, restart func() error) error {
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
	dropChanged := !sameFile(drop, []byte(containerdConfig), 0644)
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
		if err := write(drop, []byte(containerdConfig), 0644); err != nil {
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

func verify(ctx context.Context, version, smokeLabel string) error {
	out, err := hostCommand(ctx, "/var/lib/google/boxes-runsc/runsc", "--version")
	if err != nil {
		return err
	}
	fields := strings.Fields(out)
	if len(fields) < 3 || fields[2] != "release-"+version {
		return fmt.Errorf("runsc version does not match release-%s", version)
	}
	return smoke(ctx, smokeLabel)
}
