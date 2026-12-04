package agentserver

import (
	"bufio"
	"io"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

func TestKillGroupFallsBackToTheTreeWhenTheGroupKillFails(t *testing.T) {
	signalProcess = func(pid int, sig syscall.Signal) error {
		if pid < 0 {
			return syscall.ESRCH
		}
		return syscall.Kill(pid, sig)
	}
	t.Cleanup(func() { signalProcess = syscall.Kill })
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pr.Close() }()
	cmd := exec.Command("sh", "-c", "sleep 3170 & echo ready; wait")
	cmd.Stdout = pw
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	_ = pw.Close()
	t.Cleanup(func() {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		_ = cmd.Wait()
	})
	r := bufio.NewReader(pr)
	if _, err := r.ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	_ = killGroup(cmd)
	_ = pr.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.Copy(io.Discard, r); err != nil {
		t.Fatalf("a member of the command survived a failed group kill: %v", err)
	}
}
