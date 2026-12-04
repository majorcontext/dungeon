package agentserver

import (
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
)

const maxTreeScans = 5

var signalProcess = syscall.Kill

func killGroup(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return nil
	}
	pid := cmd.Process.Pid
	err := signalProcess(-pid, syscall.SIGKILL)
	if err == nil || signalProcess(pid, 0) != nil {
		return err
	}
	var errno syscall.Errno
	errors.As(err, &errno)
	members := killTree(pid)
	slog.Default().Warn("sandbox: group kill failed for a live leader", "pgid", pid, "errno", int(errno), "error", err, "tree_members", members)
	return nil
}

func killTree(root int) int {
	seen := map[int]bool{}
	for range maxTreeScans {
		fresh := false
		for _, pid := range descendants(root) {
			if !seen[pid] {
				seen[pid] = true
				fresh = true
				_ = signalProcess(pid, syscall.SIGSTOP)
			}
		}
		if !fresh {
			break
		}
	}
	for pid := range seen {
		_ = signalProcess(pid, syscall.SIGKILL)
	}
	return len(seen)
}

func descendants(root int) []int {
	entries, _ := os.ReadDir("/proc")
	children := map[int][]int{}
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		b, err := os.ReadFile("/proc/" + e.Name() + "/stat")
		if err != nil {
			continue
		}
		s := string(b)
		f := strings.Fields(s[strings.LastIndex(s, ")")+1:])
		if len(f) < 2 || f[0] == "Z" {
			continue
		}
		if ppid, err := strconv.Atoi(f[1]); err == nil {
			children[ppid] = append(children[ppid], pid)
		}
	}
	out := []int{root}
	for i := 0; i < len(out); i++ {
		out = append(out, children[out[i]]...)
	}
	return out
}
