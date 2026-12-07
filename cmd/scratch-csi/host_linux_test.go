package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func mkfsOrSkip(t *testing.T) string {
	p, err := exec.LookPath("mkfs.ext4")
	if err != nil {
		t.Skip("mkfs.ext4 is not installed")
	}
	return p
}

func sparseImage(t *testing.T, h host, sizeMiB int) string {
	image := filepath.Join(t.TempDir(), "v.img")
	if err := os.WriteFile(image, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(image, int64(sizeMiB)*mib); err != nil {
		t.Fatal(err)
	}
	if err := h.mkfs(context.Background(), image); err != nil {
		t.Fatalf("mkfs: %v", err)
	}
	return image
}

func TestMkfsWritesAnExt4ImageOfTheSize(t *testing.T) {
	image := sparseImage(t, newHost(mkfsOrSkip(t)), 128)
	b, err := os.ReadFile(image)
	if err != nil || len(b) != 128*mib || b[1024+0x38] != 0x53 || b[1024+0x39] != 0xef {
		t.Fatalf("image: %d bytes, %v; want 128 MiB with the ext4 magic", len(b), err)
	}
}

func rootOrSkip(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("needs root for loop devices and mounts")
	}
}

func waitFree(t *testing.T, h host, image string) {
	deadline := time.Now().Add(5 * time.Second)
	for {
		busy, err := h.inUse(image)
		if err != nil {
			t.Fatalf("inUse: %v", err)
		}
		if !busy {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("a loop device still backs the image after 5s")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestHostMountGivesAFixedSizeAndUnmountFreesTheLoop(t *testing.T) {
	rootOrSkip(t)
	h := newHost(mkfsOrSkip(t))
	image := sparseImage(t, h, 128)
	target := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(target, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := h.mount(image, target); err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() { _ = h.unmount(target); _ = h.detach(image) })
	if mounted, ours, err := h.holds(target, image); !mounted || !ours || err != nil {
		t.Fatalf("holds = %v, %v, %v; want the image mounted at the target", mounted, ours, err)
	}
	var st unix.Statfs_t
	if err := unix.Statfs(target, &st); err != nil || st.Blocks*uint64(st.Bsize) > 128*mib || st.Blocks*uint64(st.Bsize) < 100*mib {
		t.Fatalf("statfs: %d blocks of %d, %v; want about 128 MiB", st.Blocks, st.Bsize, err)
	}
	if err := fill(filepath.Join(target, "fill"), 256); !errors.Is(err, unix.ENOSPC) {
		t.Fatalf("writing 256 MiB into 128 MiB: %v; want ENOSPC", err)
	}
	for range 2 {
		if err := h.unmount(target); err != nil {
			t.Fatalf("unmount: %v", err)
		}
	}
	waitFree(t, h, image)
	if err := h.detach(image); err != nil {
		t.Fatalf("detach of a free image: %v", err)
	}
}

func TestHostMountFailureAfterAttachLeavesNoLoop(t *testing.T) {
	rootOrSkip(t)
	h := newHost(mkfsOrSkip(t))
	image := sparseImage(t, h, 128)
	err := h.mount(image, filepath.Join(t.TempDir(), "absent"))
	if err == nil || !strings.HasPrefix(err.Error(), "mount /dev/loop") {
		t.Fatalf("mount at a missing target: %v; want the mount syscall to fail after the attach", err)
	}
	waitFree(t, h, image)
}

func TestHostKnowsItsMountAfterThePathItWasMadeThroughIsGone(t *testing.T) {
	rootOrSkip(t)
	h := newHost(mkfsOrSkip(t))
	image := sparseImage(t, h, 128)
	alias, target := t.TempDir(), filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(target, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount(filepath.Dir(image), alias, "", unix.MS_BIND, ""); err != nil {
		t.Fatalf("bind: %v", err)
	}
	if err := h.mount(filepath.Join(alias, filepath.Base(image)), target); err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() { _ = h.unmount(target); _ = h.detach(image) })
	if err := unix.Unmount(alias, unix.MNT_DETACH); err != nil {
		t.Fatal(err)
	}
	if mounted, ours, err := h.holds(target, image); !mounted || !ours || err != nil {
		t.Fatalf("holds = %v, %v, %v; want the image recognized by its inode", mounted, ours, err)
	}
	if err := h.detach(image); err == nil {
		t.Fatal("detach of a mounted image succeeded")
	}
	if err := h.unmount(target); err != nil {
		t.Fatal(err)
	}
	waitFree(t, h, image)
}

func fill(path string, sizeMiB int) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	buf := make([]byte, mib)
	for range sizeMiB {
		if _, err := f.Write(buf); err != nil {
			return err
		}
	}
	return f.Sync()
}
