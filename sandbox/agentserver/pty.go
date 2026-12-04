package agentserver

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/majorcontext/dungeon/sandbox/agentwire"
)

func startPTY(ctx context.Context, base []string, f agentwire.Frame, uid int) (*os.File, *exec.Cmd, error) {
	master, slave, err := openPTY()
	if err != nil {
		return nil, nil, err
	}
	defer slave.Close()
	if f.Rows > 0 && f.Cols > 0 {
		_ = setPTYSize(master, f.Rows, f.Cols)
	}
	cmd := exec.CommandContext(ctx, f.Cmd[0], f.Cmd[1:]...)
	cmd.Env = append(base, "TERM=xterm-256color")
	for k, v := range f.Env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	resolveIn(cmd)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = slave, slave, slave
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true}
	if os.Getuid() == 0 {
		cmd.SysProcAttr.Credential = &syscall.Credential{Uid: uint32(uid), Gid: uint32(uid)}
	}
	cmd.Cancel = func() error { return killGroup(cmd) }
	cmd.WaitDelay = execWaitDelay
	if err := cmd.Start(); err != nil {
		master.Close()
		return nil, nil, err
	}
	return master, cmd, nil
}

func setPTYSize(master *os.File, rows, cols uint16) error {
	return unix.IoctlSetWinsize(int(master.Fd()), unix.TIOCSWINSZ, &unix.Winsize{Row: rows, Col: cols})
}

// resolveIn points cmd at the executable that its own env PATH names, so a
// PATH set for the box applies to the lookup, not only to the child.
func resolveIn(cmd *exec.Cmd) {
	if strings.Contains(cmd.Args[0], "/") {
		return
	}
	var path string
	for _, kv := range cmd.Env {
		if v, ok := strings.CutPrefix(kv, "PATH="); ok {
			path = v
		}
	}
	for _, dir := range filepath.SplitList(path) {
		p := filepath.Join(dir, cmd.Args[0])
		if info, err := os.Stat(p); err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
			cmd.Path, cmd.Err = p, nil
			return
		}
	}
}
