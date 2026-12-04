package agentserver

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
)

const dropHelperEnv = "AGENTSERVER_DROP_HELPER_DIR"

type dropReport struct {
	WorkerUID      int
	SecretOpenErr  string
	UserFileOpenOK bool
	UserWriteOK    bool
	MainUID        int
	OtherUID       int
}

func TestRunAsBoxUserDropsOnlyItsOwnThread(t *testing.T) {
	if dir := os.Getenv(dropHelperEnv); dir != "" {
		runDropHelper(dir)
		return
	}
	if os.Getuid() != 0 {
		t.Skip("needs root")
	}
	dir, err := os.MkdirTemp("", "agentserver-drop-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	secret, user := filepath.Join(dir, "secret"), filepath.Join(dir, "user")
	for path, owner := range map[string]int{secret: 0, user: 1000} {
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chown(path, owner, owner); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestRunAsBoxUserDropsOnlyItsOwnThread$")
	cmd.Env = append(os.Environ(), dropHelperEnv+"="+dir)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("helper: %v", err)
	}
	var got dropReport
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("helper output %q: %v", out, err)
	}
	if got.WorkerUID != 1000 || got.SecretOpenErr != syscall.EACCES.Error() || !got.UserFileOpenOK || !got.UserWriteOK {
		t.Fatalf("worker = %+v, want uid %d, the root-owned file denied, the user file read and written", got, 1000)
	}
	if got.MainUID != 0 || got.OtherUID != 0 {
		t.Fatalf("after the worker: main uid %d, other goroutine uid %d, want both 0", got.MainUID, got.OtherUID)
	}
	if os.Getuid() != 0 {
		t.Fatal("the test process lost root")
	}
}

func runDropHelper(dir string) {
	var rep dropReport
	err := runAsBoxUser(1000, func() error {
		rep.WorkerUID = syscall.Getuid()
		if f, err := os.Open(filepath.Join(dir, "secret")); err != nil {
			rep.SecretOpenErr = err.(*os.PathError).Err.Error()
		} else {
			_ = f.Close()
		}
		if f, err := os.OpenFile(filepath.Join(dir, "user"), os.O_RDWR, 0); err == nil {
			rep.UserFileOpenOK = true
			_, werr := f.Write([]byte("y"))
			rep.UserWriteOK = werr == nil
			_ = f.Close()
		}
		return nil
	})
	if err != nil {
		_, _ = os.Stderr.WriteString(err.Error())
		os.Exit(2)
	}
	rep.MainUID = syscall.Getuid()
	done := make(chan int)
	go func() { done <- syscall.Getuid() }()
	rep.OtherUID = <-done
	_ = json.NewEncoder(os.Stdout).Encode(rep)
	os.Exit(0)
}
