package agentserver

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestSealedDirRefusesADirectoryThatAnotherUserCanChange(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(dir string) error
		want  error
	}{
		{"missing is created", func(string) error { return nil }, nil},
		{"private directory", func(dir string) error { return os.Mkdir(dir, 0o755) }, nil},
		{"group writable", func(dir string) error { return errors.Join(os.Mkdir(dir, 0o775), os.Chmod(dir, 0o775)) }, errWrongKind},
		{"world writable", func(dir string) error { return errors.Join(os.Mkdir(dir, 0o777), os.Chmod(dir, 0o777)) }, errWrongKind},
		{"symlink to a directory", func(dir string) error { return os.Symlink(t.TempDir(), dir) }, errWrongKind},
		{"regular file", func(dir string) error { return os.WriteFile(dir, nil, 0o644) }, errWrongKind},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "sealed")
			if err := tc.setup(dir); err != nil {
				t.Fatal(err)
			}
			if err := sealedDir(dir); !errors.Is(err, tc.want) {
				t.Fatalf("sealedDir = %v, want %v", err, tc.want)
			}
		})
	}
}
