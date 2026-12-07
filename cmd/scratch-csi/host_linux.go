package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

type linuxHost struct {
	mkfsPath string
}

type fileID struct{ device, inode uint64 }

func newHost(mkfs string) host { return linuxHost{mkfsPath: mkfs} }

func idOf(image string) (fileID, bool, error) {
	info, err := os.Lstat(image)
	if errors.Is(err, fs.ErrNotExist) {
		return fileID{}, false, nil
	}
	if err != nil {
		return fileID{}, false, err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.Mode().IsRegular() {
		return fileID{}, false, fmt.Errorf("%s is not a regular file", image)
	}
	return fileID{uint64(st.Dev), st.Ino}, true, nil
}

func backingOf(dev string) (fileID, bool, error) {
	f, err := os.OpenFile(dev, os.O_RDONLY, 0)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, unix.ENXIO) {
		return fileID{}, false, nil
	}
	if err != nil {
		return fileID{}, false, err
	}
	defer f.Close()
	info, err := unix.IoctlLoopGetStatus64(int(f.Fd()))
	if errors.Is(err, unix.ENXIO) {
		return fileID{}, false, nil
	}
	if err != nil {
		return fileID{}, false, fmt.Errorf("status of %s: %w", dev, err)
	}
	return fileID{info.Device, info.Inode}, true, nil
}

func mountinfo() (*os.File, error) { return os.Open("/proc/self/mountinfo") }

func (h linuxHost) holds(target, image string) (bool, bool, error) {
	f, err := mountinfo()
	if err != nil {
		return false, false, err
	}
	defer f.Close()
	source, mounted, err := mountSource(bufio.NewScanner(f), target)
	if err != nil || !mounted {
		return mounted, false, err
	}
	if !isLoop(source) {
		return true, false, nil
	}
	want, exists, err := idOf(image)
	if err != nil || !exists {
		return true, false, err
	}
	got, attached, err := backingOf(source)
	return true, attached && got == want, err
}

func isLoop(source string) bool {
	dev, ok := strings.CutPrefix(source, "/dev/loop")
	return ok && dev != "" && strings.Trim(dev, "0123456789") == ""
}

func loopsOf(image string) ([]string, error) {
	want, exists, err := idOf(image)
	if err != nil || !exists {
		return nil, err
	}
	names, err := filepath.Glob("/sys/block/loop*")
	if err != nil {
		return nil, err
	}
	var devs []string
	for _, n := range names {
		dev := "/dev/" + filepath.Base(n)
		if !isLoop(dev) {
			continue
		}
		got, attached, err := backingOf(dev)
		if err != nil {
			return nil, err
		}
		if attached && got == want {
			devs = append(devs, dev)
		}
	}
	return devs, nil
}

func (h linuxHost) inUse(image string) (bool, error) {
	devs, err := loopsOf(image)
	return len(devs) > 0, err
}

func (h linuxHost) mkfs(ctx context.Context, image string) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, h.mkfsPath, "-q", "-F", "-m", "0", "-b", "4096",
		"-E", "lazy_itable_init=1,lazy_journal_init=1,nodiscard", image).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s: %w: %s", h.mkfsPath, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (h linuxHost) mount(image, target string) error {
	img, err := os.OpenFile(image, os.O_RDWR|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer img.Close()
	loop, err := attachLoop(img)
	if err != nil {
		return err
	}
	defer loop.Close()
	if err := unix.Mount(loop.Name(), target, "ext4", unix.MS_NOSUID|unix.MS_NODEV, "discard,noinit_itable"); err != nil {
		return fmt.Errorf("mount %s at %s: %w", loop.Name(), target, err)
	}
	return nil
}

func attachLoop(img *os.File) (*os.File, error) {
	ctl, err := os.OpenFile("/dev/loop-control", os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	defer ctl.Close()
	var last error
	for range 10 {
		n, err := unix.IoctlRetInt(int(ctl.Fd()), unix.LOOP_CTL_GET_FREE)
		if err != nil {
			return nil, fmt.Errorf("loop-control: %w", err)
		}
		loop, err := openLoop(fmt.Sprintf("/dev/loop%d", n))
		if err != nil {
			return nil, err
		}
		cfg := unix.LoopConfig{Fd: uint32(img.Fd()), Size: 4096}
		cfg.Info.Flags = unix.LO_FLAGS_AUTOCLEAR | unix.LO_FLAGS_DIRECT_IO
		last = unix.IoctlLoopConfigure(int(loop.Fd()), &cfg)
		if last == nil {
			if st, err := unix.IoctlLoopGetStatus64(int(loop.Fd())); err == nil && st.Flags&unix.LO_FLAGS_DIRECT_IO == 0 {
				log.Printf("%s: the kernel did not enable direct I/O", loop.Name())
			}
			return loop, nil
		}
		loop.Close()
		if !errors.Is(last, unix.EBUSY) {
			break
		}
	}
	return nil, fmt.Errorf("attach a loop device: %w", last)
}

func openLoop(dev string) (*os.File, error) {
	for range 50 {
		f, err := os.OpenFile(dev, os.O_RDWR, 0)
		if !errors.Is(err, fs.ErrNotExist) {
			return f, err
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil, fmt.Errorf("%s did not appear", dev)
}

func (h linuxHost) unmount(target string) error {
	if err := unix.Unmount(target, unix.UMOUNT_NOFOLLOW); err != nil && !errors.Is(err, unix.EINVAL) && !errors.Is(err, unix.ENOENT) {
		return fmt.Errorf("unmount %s: %w", target, err)
	}
	return nil
}

func (h linuxHost) detach(image string) error {
	want, exists, err := idOf(image)
	if err != nil || !exists {
		return err
	}
	devs, err := loopsOf(image)
	if err != nil {
		return err
	}
	var errs []error
	for _, dev := range devs {
		errs = append(errs, clearIfBacking(dev, want))
	}
	return errors.Join(errs...)
}

func mountedAnywhere(dev string) (string, error) {
	f, err := mountinfo()
	if err != nil {
		return "", err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		for i, fld := range fields {
			if fld == "-" && i+2 < len(fields) && fields[i+2] == dev && len(fields) > 4 {
				return unescapeMountinfo(fields[4]), nil
			}
		}
	}
	return "", sc.Err()
}

func clearIfBacking(dev string, want fileID) error {
	if at, err := mountedAnywhere(dev); err != nil || at != "" {
		return errors.Join(err, errorIf(at != "", "%s still holds the image at %s", dev, at))
	}
	f, err := os.OpenFile(dev, os.O_RDWR, 0)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, unix.ENXIO) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := unix.IoctlLoopGetStatus64(int(f.Fd()))
	if errors.Is(err, unix.ENXIO) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("status of %s: %w", dev, err)
	}
	if (fileID{info.Device, info.Inode}) != want {
		return nil
	}
	if err := unix.IoctlSetInt(int(f.Fd()), unix.LOOP_CLR_FD, 0); err != nil && !errors.Is(err, unix.ENXIO) {
		return fmt.Errorf("detach %s: %w", dev, err)
	}
	return nil
}
