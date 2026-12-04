package agentserver

import (
	"os"
	"runtime"
	"syscall"
)

// runAsBoxUser runs fn on a goroutine whose OS thread holds the box user's
// credentials when the agent is root. The goroutine never unlocks its thread,
// so the thread ends with it and no other work runs on dropped credentials.
func runAsBoxUser(uid int, fn func() error) error {
	done := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		if err := dropToBoxUser(uid); err != nil {
			done <- err
			return
		}
		done <- fn()
	}()
	return <-done
}

func dropToBoxUser(uid int) error {
	if os.Getuid() != 0 {
		return nil
	}
	if _, _, e := syscall.RawSyscall(syscall.SYS_SETGROUPS, 0, 0, 0); e != 0 {
		return e
	}
	if _, _, e := syscall.RawSyscall(syscall.SYS_SETRESGID, uintptr(uid), uintptr(uid), uintptr(uid)); e != 0 {
		return e
	}
	if _, _, e := syscall.RawSyscall(syscall.SYS_SETRESUID, uintptr(uid), uintptr(uid), uintptr(uid)); e != 0 {
		return e
	}
	return nil
}
