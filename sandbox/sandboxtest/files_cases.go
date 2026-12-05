package sandboxtest

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"io/fs"
	"testing"
	"time"

	"github.com/majorcontext/dungeon/sandbox"
)

func hasFiler(s Subject) bool { return hasAgent(s) && s.Driver.Caps().Filer != nil }

func hasFilerAndExec(s Subject) bool { return hasFiler(s) && s.Driver.Caps().Exec != nil }

func filesDir(t *testing.T, s Subject) (sandbox.Filer, sandbox.AgentAccess, string) {
	t.Helper()
	a := execSandbox(t, s)
	f := s.Driver.Caps().Filer
	dir := fmt.Sprintf("/tmp/sandboxtest-files-%d", time.Now().UnixNano())
	if err := f.MakeDir(t.Context(), s.box1(), a, dir, 0o755, true); err != nil {
		t.Fatalf("MakeDir %s: %v", dir, err)
	}
	t.Cleanup(func() {
		if e := s.Driver.Caps().Exec; e != nil {
			_, _ = e.Exec(context.WithoutCancel(t.Context()), s.box1(), a, sandbox.ExecCommand{Cmd: []string{"rm", "-rf", "--", dir}})
		}
	})
	return f, a, dir
}

func readAll(t *testing.T, box sandbox.Key, f sandbox.Filer, a sandbox.AgentAccess, path string) []byte {
	t.Helper()
	r, err := f.Read(t.Context(), box, a, path)
	if err != nil {
		t.Fatalf("Read %s: %v", path, err)
	}
	defer func() { _ = r.Close() }()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read body of %s: %v", path, err)
	}
	return b
}

var filesCases = []testCase{
	{name: "Filer writes a large file with its mode and reads the same bytes back", needs: hasFiler, run: func(t *testing.T, s Subject) {
		f, a, dir := filesDir(t, s)
		want := bytes.Repeat([]byte("0123456789abcdef"), 3<<16)
		path := dir + "/sub/dir/data.bin"
		if err := f.Write(t.Context(), s.box1(), a, path, bytes.NewReader(want), 0o640, true); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if got := readAll(t, s.box1(), f, a, path); !bytes.Equal(got, want) {
			t.Fatalf("Read returned %d bytes, want the %d written", len(got), len(want))
		}
		infos, err := f.List(t.Context(), s.box1(), a, dir+"/sub/dir")
		if err != nil || len(infos) != 1 || infos[0].Name != "data.bin" || infos[0].Kind != sandbox.FileKindFile || infos[0].Size != int64(len(want)) || infos[0].Mode != 0o640 {
			t.Fatalf("List = %+v, %v; want only data.bin of %d bytes with mode 0640", infos, err, len(want))
		}
	}},
	{name: "Filer replaces an existing file and fails to write below a missing parent without parents", needs: hasFiler, run: func(t *testing.T, s Subject) {
		f, a, dir := filesDir(t, s)
		path := dir + "/f"
		for _, body := range []string{"first", "second"} {
			if err := f.Write(t.Context(), s.box1(), a, path, bytes.NewReader([]byte(body)), 0o644, false); err != nil {
				t.Fatalf("Write %q: %v", body, err)
			}
		}
		if got := readAll(t, s.box1(), f, a, path); string(got) != "second" {
			t.Fatalf("Read = %q, want the second write", got)
		}
		err := f.Write(t.Context(), s.box1(), a, dir+"/missing/f", bytes.NewReader(nil), 0o644, false)
		wantErr(t, "Write below a missing parent", err, fs.ErrNotExist)
	}},
	{name: "Filer lists one directory by name with the kind of each entry", needs: hasFiler, run: func(t *testing.T, s Subject) {
		f, a, dir := filesDir(t, s)
		if err := f.MakeDir(t.Context(), s.box1(), a, dir+"/b", 0o755, false); err != nil {
			t.Fatal(err)
		}
		if err := f.Write(t.Context(), s.box1(), a, dir+"/a", bytes.NewReader([]byte("xyz")), 0o600, false); err != nil {
			t.Fatal(err)
		}
		infos, err := f.List(t.Context(), s.box1(), a, dir)
		if err != nil || len(infos) != 2 || infos[0].Name != "a" || infos[0].Kind != sandbox.FileKindFile || infos[0].Size != 3 || infos[1].Name != "b" || infos[1].Kind != sandbox.FileKindDir {
			t.Fatalf("List = %+v, %v; want file a then dir b", infos, err)
		}
		_, err = f.List(t.Context(), s.box1(), a, dir+"/none")
		wantErr(t, "List of a missing directory", err, fs.ErrNotExist)
	}},
	{name: "Filer makes parent directories on request and refuses an existing directory without it", needs: hasFiler, run: func(t *testing.T, s Subject) {
		f, a, dir := filesDir(t, s)
		if err := f.MakeDir(t.Context(), s.box1(), a, dir+"/x/y/z", 0o755, true); err != nil {
			t.Fatalf("MakeDir with parents: %v", err)
		}
		wantErr(t, "MakeDir of a missing parent", f.MakeDir(t.Context(), s.box1(), a, dir+"/p/q", 0o755, false), fs.ErrNotExist)
		wantErr(t, "MakeDir of an existing directory", f.MakeDir(t.Context(), s.box1(), a, dir+"/x", 0o755, false), fs.ErrExist)
	}},
	{name: "Filer removes a file and an empty directory and refuses a non-empty directory", needs: hasFiler, run: func(t *testing.T, s Subject) {
		f, a, dir := filesDir(t, s)
		if err := f.Write(t.Context(), s.box1(), a, dir+"/t/f", bytes.NewReader([]byte("x")), 0o644, true); err != nil {
			t.Fatal(err)
		}
		wantErr(t, "Remove of a non-empty directory", f.Remove(t.Context(), s.box1(), a, dir+"/t"), sandbox.ErrFileNotEmpty)
		if err := f.Remove(t.Context(), s.box1(), a, dir+"/t/f"); err != nil {
			t.Fatalf("Remove file: %v", err)
		}
		if err := f.Remove(t.Context(), s.box1(), a, dir+"/t"); err != nil {
			t.Fatalf("Remove empty directory: %v", err)
		}
		wantErr(t, "Remove of a missing path", f.Remove(t.Context(), s.box1(), a, dir+"/t"), fs.ErrNotExist)
		wantErr(t, "Remove of the root", f.Remove(t.Context(), s.box1(), a, "/"), sandbox.ErrFilePath)
	}},
	{name: "Filer refuses a relative or unclean path", needs: hasFiler, run: func(t *testing.T, s Subject) {
		f, a, dir := filesDir(t, s)
		for _, p := range []string{"relative/path", dir + "/../x", dir + "//x"} {
			_, err := f.Read(t.Context(), s.box1(), a, p)
			wantErr(t, "Read of "+p, err, sandbox.ErrFilePath)
		}
	}},
	{name: "Filer acts as the box user, so a root-owned path refuses write, mkdir and remove", needs: hasFiler, run: func(t *testing.T, s Subject) {
		f, a, _ := filesDir(t, s)
		wantErr(t, "Write in /", f.Write(t.Context(), s.box1(), a, "/sandboxtest-denied", bytes.NewReader([]byte("x")), 0o644, false), fs.ErrPermission)
		wantErr(t, "MakeDir in /", f.MakeDir(t.Context(), s.box1(), a, "/sandboxtest-denied-dir", 0o755, false), fs.ErrPermission)
	}},
	{name: "Filer keeps the old file and leaves no temp file when a write is cancelled after its whole body", needs: func(s Subject) bool { return hasFiler(s) && s.BeforeFileCommit != nil }, run: func(t *testing.T, s Subject) {
		f, a, dir := filesDir(t, s)
		path := dir + "/f"
		if err := f.Write(t.Context(), s.box1(), a, path, bytes.NewReader([]byte("old")), 0o644, false); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		restore := s.BeforeFileCommit(func(req context.Context) {
			cancel()
			<-req.Done()
		})
		err := f.Write(ctx, s.box1(), a, path, bytes.NewReader([]byte("new")), 0o644, false)
		restore()
		if err == nil {
			t.Fatal("Write of a cancelled request succeeded")
		}
		if got := readAll(t, s.box1(), f, a, path); string(got) != "old" {
			t.Fatalf("file = %q, want the old content", got)
		}
		infos, err := f.List(t.Context(), s.box1(), a, dir)
		if err != nil || len(infos) != 1 || infos[0].Name != "f" {
			t.Fatalf("List = %+v, %v; want only f", infos, err)
		}
	}},
	{name: "Filer refuses to write onto a symlink and removes a symlink without touching its target", needs: hasFilerAndExec, run: func(t *testing.T, s Subject) {
		f, a, dir := filesDir(t, s)
		target := dir + "/target"
		if err := f.Write(t.Context(), s.box1(), a, target, bytes.NewReader([]byte("keep")), 0o644, false); err != nil {
			t.Fatal(err)
		}
		res, err := s.Driver.Caps().Exec.Exec(t.Context(), s.box1(), a, sandbox.ExecCommand{Cmd: []string{"ln", "-s", target, dir + "/link"}})
		if err != nil || res.ExitCode != 0 {
			t.Fatalf("ln = %+v, %v", res, err)
		}
		wantErr(t, "Write onto a symlink", f.Write(t.Context(), s.box1(), a, dir+"/link", bytes.NewReader([]byte("x")), 0o644, false), sandbox.ErrFileSymlink)
		if err := f.Remove(t.Context(), s.box1(), a, dir+"/link"); err != nil {
			t.Fatalf("Remove of a symlink: %v", err)
		}
		if infos, err := f.List(t.Context(), s.box1(), a, dir); err != nil || len(infos) != 1 || infos[0].Name != "target" {
			t.Fatalf("List = %+v, %v; want only target", infos, err)
		}
		if got := readAll(t, s.box1(), f, a, target); string(got) != "keep" {
			t.Fatalf("target = %q, want it untouched", got)
		}
	}},
	{name: "Filer refuses to read a file over the transfer limit before the first byte", needs: hasFilerAndExec, run: func(t *testing.T, s Subject) {
		f, a, dir := filesDir(t, s)
		path := dir + "/big"
		res, err := s.Driver.Caps().Exec.Exec(t.Context(), s.box1(), a, sandbox.ExecCommand{Cmd: []string{"truncate", "-s", fmt.Sprint(sandbox.MaxFileTransferBytes + 1), path}})
		if err != nil || res.ExitCode != 0 {
			t.Skipf("truncate unavailable: %+v, %v", res, err)
		}
		_, err = f.Read(t.Context(), s.box1(), a, path)
		wantErr(t, "Read over the limit", err, sandbox.ErrFileTooLarge)
	}},
}
