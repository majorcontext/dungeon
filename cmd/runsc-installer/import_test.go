package main

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/pelletier/go-toml/v2"
)

func TestContainerdImportRejectsInvalidConfig(t *testing.T) {
	for _, input := range []string{"imports = 'bad'\n", "imports = ['/a', 1]\n", "imports = ['/a'\n", "imports = []\nimports = []\n"} {
		if out, err := ensureContainerdImport([]byte(input)); err == nil {
			t.Errorf("accepted invalid config %q: %s", input, out)
		}
	}
}
func TestContainerdImportPreservesConfig(t *testing.T) {
	for _, input := range []string{
		"version = 2\n[plugins.example]\nx = 'keep'\n",
		"imports = ['/other/*.toml'] # keep\n[plugins.example]\nx = 1\n",
		"imports = [\n '/other/*.toml', # keep\n \"/more/*.toml\",\n]\n[plugins.example]\nx = 1\n",
		"imports = ['/etc/containerd/conf.d/*.toml']\n[plugins.example]\nx = 1\n",
		"version = 2 # note\nimports = [ # empty\n]\n[plugins.example]\nx = 1\n",
		"'imports' = [\"/other/*.toml\"]\n",
		"[plugins.example]\nimports = ['nested']\n",
	} {
		t.Run(input, func(t *testing.T) {
			out, err := ensureContainerdImport([]byte(input))
			if err != nil {
				t.Fatal(err)
			}
			if input == "version = 2\n[plugins.example]\nx = 'keep'\n" && string(out) != "version = 2\nimports = [\"/etc/containerd/conf.d/*.toml\"]\n[plugins.example]\nx = 'keep'\n" {
				t.Fatalf("import not after version: %s", out)
			}
			var before, after map[string]any
			if err := toml.Unmarshal([]byte(input), &before); err != nil {
				t.Fatal(err)
			}
			if err := toml.Unmarshal(out, &after); err != nil {
				t.Fatal(err)
			}
			imports, ok := after["imports"].([]any)
			if !ok {
				t.Fatalf("missing imports: %s", out)
			}
			found := false
			for _, v := range imports {
				if v == "/etc/containerd/conf.d/*.toml" {
					found = true
				}
			}
			if !found {
				t.Fatalf("missing drop-in import: %s", out)
			}
			if old, ok := before["imports"].([]any); ok {
				for _, entry := range old {
					present := false
					for _, got := range imports {
						if got == entry {
							present = true
						}
					}
					if !present {
						t.Fatalf("lost import %v: %s", entry, out)
					}
				}
				for _, entry := range old {
					if entry == containerdImport && !bytes.Equal([]byte(input), out) {
						t.Fatalf("existing import changed: %s", out)
					}
				}
			}
			delete(before, "imports")
			delete(after, "imports")
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("unrelated config changed: %s", out)
			}
			twice, err := ensureContainerdImport(out)
			if err != nil || !bytes.Equal(out, twice) {
				t.Fatalf("not idempotent: %s %v", twice, err)
			}
		})
	}
}

func TestContainerdRestartRecovery(t *testing.T) {
	dir := t.TempDir()
	main := filepath.Join(dir, "config.toml")
	drop := filepath.Join(dir, "conf.d", "runsc.toml")
	marker := filepath.Join(dir, "conf.d", "restart")
	if err := os.WriteFile(main, []byte("version = 2\n"), 0600); err != nil {
		t.Fatal(err)
	}
	p := newInstallPaths("runsc")
	if err := p.writeFile(drop, []byte(p.containerdConfig), 0644); err != nil {
		t.Fatal(err)
	}
	writes, restarts := 0, 0
	write := func(path string, data []byte, mode fs.FileMode) error {
		if path == main {
			writes++
			if _, err := os.Stat(marker); err != nil {
				t.Errorf("config write before restart marker: %v", err)
			}
		}
		return p.writeFile(path, data, mode)
	}
	failure := errors.New("restart failed")
	restart := func() error {
		restarts++
		if restarts == 1 {
			return failure
		}
		return nil
	}
	if err := reconcileContainerd(p, main, drop, marker, p.containerdConfig, write, restart); !errors.Is(err, failure) {
		t.Fatalf("first restart: %v", err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("marker lost after failed restart: %v", err)
	}
	if err := reconcileContainerd(p, main, drop, marker, p.containerdConfig, write, restart); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("marker after retry: %v", err)
	}
	if err := reconcileContainerd(p, main, drop, marker, p.containerdConfig, write, restart); err != nil {
		t.Fatal(err)
	}
	if restarts != 2 || writes != 1 {
		t.Fatalf("restarts=%d writes=%d", restarts, writes)
	}
	info, err := os.Stat(main)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("permissions: %v %v", info, err)
	}
}

func TestContainerdHealthMissingImport(t *testing.T) {
	dir := t.TempDir()
	main := filepath.Join(dir, "config.toml")
	marker := filepath.Join(dir, "restart")
	if err := os.WriteFile(main, []byte("version = 2\nimports = ['/etc/containerd/conf.d/*.toml']\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := containerdHealth(main, marker); err != nil {
		t.Fatalf("valid import: %v", err)
	}
	if err := os.WriteFile(marker, []byte("pending"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := containerdHealth(main, marker); !errors.Is(err, errDrift) {
		t.Fatalf("pending restart: %v", err)
	}
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(main, []byte("version = 2\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := containerdHealth(main, marker); !errors.Is(err, errDrift) {
		t.Fatalf("missing import: %v", err)
	}
}

func TestWorkloadHandlerExistsOnlyAfterVerificationOnThisBoot(t *testing.T) {
	dir := t.TempDir()
	main, drop := filepath.Join(dir, "config.toml"), filepath.Join(dir, "conf.d", "runsc.toml")
	if err := os.WriteFile(main, []byte("version = 2\n"), 0600); err != nil {
		t.Fatal(err)
	}
	p := newInstallPaths("runsc")
	p.verifiedMarker = filepath.Join(dir, "run", "runsc-verified")
	reconcile := func(config string) error {
		return reconcileContainerd(p, main, drop, filepath.Join(dir, "restart"), config, p.writeFile, func() error { return nil })
	}
	workload := func() bool {
		data, err := os.ReadFile(drop)
		return err != nil || strings.Contains(string(data), "containerd.runtimes.runsc]")
	}
	steps := []struct {
		name string
		step func() error
		want bool
	}{
		{"boot before the smoke", func() error { return reconcile(p.wantDropIn()) }, false},
		{"smoke passed", func() error { return p.setVerified(true, reconcile) }, true},
		{"smoke failed", func() error { return p.setVerified(false, reconcile) }, false},
	}
	binary := filepath.Join(dir, "runsc")
	if err := p.writeFile(binary, []byte("v1"), 0755); err != nil {
		t.Fatal(err)
	}
	steps = append(steps, []struct {
		name string
		step func() error
		want bool
	}{
		{"smoke passed again", func() error { return p.setVerified(true, reconcile) }, true},
		{"same binaries", func() error { return p.revokeIfChanged(map[string]hostFile{binary: {[]byte("v1"), 0755}}, reconcile) }, true},
		{"new binaries", func() error { return p.revokeIfChanged(map[string]hostFile{binary: {[]byte("v2"), 0755}}, reconcile) }, false},
	}...)
	for _, s := range steps {
		if err := s.step(); err != nil || workload() != s.want || p.verified() != s.want {
			t.Fatalf("%s: err %v, workload handler %v, verified %v; want %v", s.name, err, workload(), p.verified(), s.want)
		}
	}
}

func TestReadyOnlyAfterTheWorkloadHandlerIsEnabled(t *testing.T) {
	dir := t.TempDir()
	main, drop := filepath.Join(dir, "config.toml"), filepath.Join(dir, "conf.d", "runsc.toml")
	if err := os.WriteFile(main, []byte("version = 2\n"), 0600); err != nil {
		t.Fatal(err)
	}
	p := newInstallPaths("runsc")
	p.verifiedMarker, p.restartMarker = filepath.Join(dir, "run", "runsc-verified"), filepath.Join(dir, "restart")
	reconcile := func(config string) error {
		return reconcileContainerd(p, main, drop, p.restartMarker, config, p.writeFile, func() error { return nil })
	}
	if err := reconcile(p.wantDropIn()); err != nil || p.ready(drop) == nil {
		t.Fatalf("before the smoke: reconcile %v, ready %v; want not ready", err, p.ready(drop))
	}
	if err := p.setVerified(true, reconcile); err != nil || p.ready(drop) != nil {
		t.Fatalf("after the smoke: setVerified %v, ready %v; want ready", err, p.ready(drop))
	}
}
