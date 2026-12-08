package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

var errDrift = errors.New("runsc installation changed")

type fileSnapshot map[string]os.FileInfo

func checkHealth(ctx context.Context, p installPaths, files fileSnapshot) error {
	if err := containerdHealth(containerdMain, p.restartMarker); err != nil {
		return err
	}
	if !sameFile(dropIn, []byte(p.wantDropIn()), 0644) || !sameFile(filepath.Join(p.hostDir, "runsc.toml"), []byte(p.runscConfig), 0644) {
		return fmt.Errorf("%w: configuration", errDrift)
	}
	for path, old := range files {
		info, err := os.Lstat(path)
		if err != nil {
			return fmt.Errorf("%w: %s", errDrift, path)
		}
		if !os.SameFile(old, info) || old.Size() != info.Size() || old.Mode() != info.Mode() || !old.ModTime().Equal(info.ModTime()) {
			return fmt.Errorf("%w: %s", errDrift, path)
		}
	}
	out, err := hostCommand(ctx, "crictl", "-t", "60s", "info")
	if err != nil {
		return err
	}
	if !strings.Contains(out, `"`+p.verifyHandler+`"`) || (p.verified() && !strings.Contains(out, `"runsc"`)) {
		return errors.New("runsc handler missing from CRI")
	}
	return nil
}

func containerdHealth(main, marker string) error {
	if _, err := os.Lstat(marker); err == nil || !os.IsNotExist(err) {
		return fmt.Errorf("%w: pending containerd restart", errDrift)
	}
	config, err := os.ReadFile(main)
	if err != nil {
		return fmt.Errorf("%w: containerd configuration: %v", errDrift, err)
	}
	updated, err := ensureContainerdImport(config)
	if err != nil || !bytes.Equal(config, updated) {
		return fmt.Errorf("%w: containerd import", errDrift)
	}
	return nil
}
