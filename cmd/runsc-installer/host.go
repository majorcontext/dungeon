//go:build linux

package main

import (
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"syscall"

	"golang.org/x/sys/unix"
)

func execHost(args []string) error {
	runtime.LockOSThread()
	if err := unix.Unshare(unix.CLONE_FS); err != nil {
		return fmt.Errorf("unshare filesystem state: %w", err)
	}
	f, err := os.Open("/proc/1/ns/mnt")
	if err != nil {
		return err
	}
	err = unix.Setns(int(f.Fd()), 0)
	_ = f.Close()
	if err != nil {
		return fmt.Errorf("enter mnt namespace: %w", err)
	}
	if err := os.Setenv("PATH", "/home/kubernetes/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"); err != nil {
		return err
	}
	path, err := exec.LookPath(args[0])
	if err != nil {
		return err
	}
	return syscall.Exec(path, args, os.Environ())
}
