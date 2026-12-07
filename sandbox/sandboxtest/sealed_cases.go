package sandboxtest

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/majorcontext/dungeon/sandbox"
)

func hasSealer(s Subject) bool {
	c := s.Driver.Caps()
	return hasFiler(s) && c.Exec != nil && c.Sealer != nil
}

func execFails(t *testing.T, s Subject, a sandbox.AgentAccess, what string, cmd ...string) {
	t.Helper()
	res, err := s.Driver.Caps().Exec.Exec(t.Context(), s.box1(), a, sandbox.ExecCommand{Cmd: cmd})
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	if res.ExitCode == 0 {
		t.Errorf("%s as the box user succeeded, want it refused", what)
	}
}

var sealedCases = []testCase{
	{name: "Sealer writes a read-only file that the box user reads and cannot change", needs: hasSealer, run: func(t *testing.T, s Subject) {
		a := execSandbox(t, s)
		c := s.Driver.Caps()
		path, err := c.Sealer.WriteSealed(t.Context(), s.box1(), a, "input.diff", bytes.NewReader([]byte("one")))
		if err != nil {
			t.Fatalf("WriteSealed: %v", err)
		}
		if !filepath.IsAbs(path) || filepath.Base(path) != "input.diff" {
			t.Fatalf("WriteSealed path = %q, want an absolute path named input.diff", path)
		}
		if got := readAll(t, s.box1(), c.Filer, a, path); string(got) != "one" {
			t.Fatalf("Read = %q, want one", got)
		}
		infos, err := c.Filer.List(t.Context(), s.box1(), a, filepath.Dir(path))
		if err != nil {
			t.Fatal(err)
		}
		for _, info := range infos {
			if info.Name == "input.diff" && info.Mode.Perm() != 0o444 {
				t.Errorf("sealed file mode = %v, want 0444", info.Mode.Perm())
			}
		}
		execFails(t, s, a, "overwrite", "sh", "-c", `printf x > "$1"`, "sh", path)
		if path2, err := c.Sealer.WriteSealed(t.Context(), s.box1(), a, "input.diff", bytes.NewReader([]byte("two"))); err != nil || path2 != path {
			t.Fatalf("second WriteSealed = %q, %v; want %q", path2, err, path)
		}
		if got := readAll(t, s.box1(), c.Filer, a, path); string(got) != "two" {
			t.Fatalf("Read after the second write = %q, want two", got)
		}
		if !s.SealedByOtherUser {
			return
		}
		res, err := c.Exec.Exec(t.Context(), s.box1(), a, sandbox.ExecCommand{Cmd: []string{"sh", "-c", `test "$(stat -c %u "$1")" != "$(id -u)"`, "sh", path}})
		if err != nil || res.ExitCode != 0 {
			t.Errorf("owner check = %+v, %v; want the sealed file owned by another user than the box user", res, err)
		}
		execFails(t, s, a, "chmod", "chmod", "u+w", path)
		execFails(t, s, a, "rm", "rm", "-f", path)
		execFails(t, s, a, "mv", "mv", path, path+".moved")
		execFails(t, s, a, "create beside it", "sh", "-c", `printf x > "$1"`, "sh", filepath.Join(filepath.Dir(path), "planted"))
	}},
	{name: "Sealer refuses a name that is not one plain file name", needs: hasSealer, run: func(t *testing.T, s Subject) {
		a := execSandbox(t, s)
		for _, name := range []string{"", ".", "..", "../x", "a/b", ".hidden", "x\x00y"} {
			_, err := s.Driver.Caps().Sealer.WriteSealed(t.Context(), s.box1(), a, name, bytes.NewReader([]byte("x")))
			wantErr(t, "WriteSealed "+name, err, sandbox.ErrFilePath)
		}
	}},
}
