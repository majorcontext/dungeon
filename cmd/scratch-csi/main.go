package main

import (
	"context"
	"errors"
	"flag"
	"io/fs"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
)

func main() {
	var cfg config
	var endpoint, namespaces, mkfs string
	flag.StringVar(&endpoint, "endpoint", "/csi/csi.sock", "unix socket of the CSI server")
	flag.StringVar(&cfg.driver, "driver", "", "CSI driver name")
	flag.StringVar(&cfg.nodeID, "node-id", "", "node name")
	flag.StringVar(&cfg.stateDir, "state-dir", "", "host directory of the volume images")
	flag.StringVar(&cfg.kubeletDir, "kubelet-dir", "/var/lib/kubelet", "kubelet root directory")
	flag.IntVar(&cfg.maxSizeMiB, "max-size-mib", 102400, "largest volume size in MiB")
	flag.IntVar(&cfg.budgetMiB, "budget-mib", 0, "total MiB of all volume images on the node")
	flag.IntVar(&cfg.formats, "formats", 2, "volumes formatted at once")
	flag.StringVar(&namespaces, "allowed-namespaces", "", "comma-separated namespaces whose pods may publish a volume")
	flag.StringVar(&mkfs, "mkfs", "mkfs.ext4", "mkfs.ext4 binary")
	flag.Parse()
	cfg.selfPodUID = os.Getenv("POD_UID")
	if namespaces != "" {
		cfg.allowedNamespaces = strings.Split(namespaces, ",")
	}
	if err := cfg.validate(); err != nil {
		log.Fatal(err)
	}
	if err := os.MkdirAll(cfg.stateDir, 0o700); err != nil {
		log.Fatal(err)
	}
	s := newServer(cfg, newHost(mkfs))
	if err := s.collect(); err != nil {
		log.Fatalf("collect images of gone pods: %v", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if err := serve(ctx, endpoint, s); err != nil {
		log.Fatal(err)
	}
}

func (c config) validate() error {
	switch {
	case c.driver == "" || c.nodeID == "":
		return errors.New("--driver and --node-id are required")
	case !filepath.IsAbs(c.stateDir) || filepath.Clean(c.stateDir) != c.stateDir || c.stateDir == "/":
		return errors.New("--state-dir must be a clean absolute directory")
	case !filepath.IsAbs(c.kubeletDir) || filepath.Clean(c.kubeletDir) != c.kubeletDir:
		return errors.New("--kubelet-dir must be a clean absolute directory")
	case c.maxSizeMiB < 64:
		return errors.New("--max-size-mib must be at least 64")
	case len(c.allowedNamespaces) == 0:
		return errors.New("--allowed-namespaces is required")
	case c.budgetMiB < c.maxSizeMiB:
		return errors.New("--budget-mib must be at least --max-size-mib")
	case c.formats < 1:
		return errors.New("--formats must be at least 1")
	case !podUIDPattern.MatchString(c.selfPodUID):
		return errors.New("POD_UID must hold the UID of this pod")
	}
	return nil
}

func serve(ctx context.Context, endpoint string, s *server) error {
	if err := os.Remove(endpoint); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	lis, err := net.Listen("unix", endpoint)
	if err != nil {
		return err
	}
	g := grpc.NewServer()
	csi.RegisterIdentityServer(g, s)
	csi.RegisterNodeServer(g, s)
	go func() {
		<-ctx.Done()
		g.GracefulStop()
	}()
	return g.Serve(lis)
}
