package agentserver

import (
	"os"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

func openPTY() (master, slave *os.File, err error) {
	master, err = os.OpenFile("/dev/ptmx", os.O_RDWR|syscall.O_NOCTTY, 0)
	if err != nil {
		return nil, nil, err
	}
	fd := master.Fd()
	var name [128]byte
	if err = ioctlPtr(fd, unix.TIOCPTYGRANT, nil); err == nil {
		if err = ioctlPtr(fd, unix.TIOCPTYUNLK, nil); err == nil {
			if err = ioctlPtr(fd, unix.TIOCPTYGNAME, unsafe.Pointer(&name[0])); err == nil {
				n := 0
				for n < len(name) && name[n] != 0 {
					n++
				}
				if slave, err = os.OpenFile(string(name[:n]), os.O_RDWR|syscall.O_NOCTTY, 0); err == nil {
					return master, slave, nil
				}
			}
		}
	}
	master.Close()
	return nil, nil, err
}

func ioctlPtr(fd uintptr, req uint, arg unsafe.Pointer) error {
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, fd, uintptr(req), uintptr(arg)); errno != 0 {
		return errno
	}
	return nil
}
