package agentserver

import (
	"context"
	"crypto/tls"
	"errors"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/majorcontext/dungeon/sandbox/agentwire"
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

func TestServeRefusesASealedDirThatIsNotAbsoluteAndClean(t *testing.T) {
	for _, dir := range []string{"sealed", "./sealed", "/run/../sealed", "/run/sealed/"} {
		t.Run(dir, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = ln.Close() }()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := New(Config{SealedDir: dir}).Serve(ctx, ln, &tls.Config{}); err == nil {
				t.Fatalf("Serve with SealedDir %q returned nil, want an error", dir)
			}
		})
	}
}

type allowAll struct{}

func (allowAll) Authorize(string) bool { return true }

type openSource struct{}

func (openSource) Access(Route) (Access, bool) { return Access{Token: allowAll{}}, true }

func TestHandlerRefusesASealedWriteUnderARelativeSealedDir(t *testing.T) {
	t.Chdir(t.TempDir())
	srv := httptest.NewServer(New(Config{Source: openSource{}, SealedDir: "sealed", TempPrefix: ".agent-", BoxHeader: "Box", EpochHeader: "Epoch"}).Handler())
	defer srv.Close()
	req, err := http.NewRequest(http.MethodPut, srv.URL+agentwire.FSPathSealed+"?name=input.diff", strings.NewReader("x"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer token")
	req.Header.Set("Box", "box")
	req.Header.Set("Epoch", "1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("PUT of a sealed file under a relative SealedDir: status %d, want the route to refuse it with 500", resp.StatusCode)
	}
	if _, err := os.Lstat("sealed"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the relative sealed dir exists after the refused write: %v", err)
	}
}
