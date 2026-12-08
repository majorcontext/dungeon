package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/majorcontext/dungeon/sandbox/clock"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "host-exec" {
		if err := execHost(os.Args[2:]); err != nil {
			log.Fatal(err)
		}
		return
	}
	node := os.Getenv("NODE_NAME")
	if node == "" {
		log.Fatal("NODE_NAME is required")
	}
	labelDomain := os.Getenv("LABEL_DOMAIN")
	if labelDomain == "" {
		log.Fatal("LABEL_DOMAIN is required")
	}
	name := os.Getenv("INSTALL_NAME")
	if name == "" {
		log.Fatal("INSTALL_NAME is required")
	}
	if !installName.MatchString(name) {
		log.Fatalf("INSTALL_NAME %q must match %s", name, installName)
	}
	paths := newInstallPaths(name)
	build, err := buildIdentity()
	if err != nil {
		log.Fatalf("installer build identity: %v", err)
	}
	paths.build = build
	if len(os.Args) > 1 && os.Args[1] == "ready" {
		if err := paths.ready(dropIn); err != nil {
			log.Fatal(err)
		}
		return
	}
	client, err := newNodeClient(node, labelDomain, os.Getenv("CACHE_IDENTITY_FILE"))
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	run(ctx, client, paths, clock.Real())
}

func run(ctx context.Context, client *nodeClient, paths installPaths, clk clock.Clock) {
	cleared, installed, healthy, published := false, false, false, false
	var files fileSnapshot
	var version []byte
	delay := 2 * time.Second
	for ctx.Err() == nil {
		var err error
		if !cleared {
			err := client.clear(ctx)
			quarantined := recordQuarantine(paths, err)
			if err != nil {
				log.Printf("clear readiness: %v", err)
				wait := 2 * time.Second
				if quarantined {
					wait = 30 * time.Second
				}
				if clock.Wait(ctx, clk, wait) != nil {
					return
				}
				continue
			}
			cleared = true
		}
		if !installed {
			files, err = install(ctx, paths)
			installed = err == nil
		}
		if err == nil {
			err = checkHealth(ctx, paths, files)
		}
		if errors.Is(err, errDrift) {
			installed = false
		}
		if err == nil {
			if cleanupErr := cleanupStale(ctx, paths, clk.Now(), client.keys.smoke); cleanupErr != nil {
				log.Printf("cleanup smoke sandboxes: %v", cleanupErr)
			}
		}
		if err == nil && !healthy {
			version, err = verifyAndEnable(ctx, paths, files, client.keys.smoke)
			healthy = err == nil
		}
		if err != nil {
			healthy, published = false, false
			log.Printf("reconcile: %v", err)
			clearErr := client.clear(ctx)
			cleared = clearErr == nil
			recordQuarantine(paths, clearErr)
			if clearErr != nil {
				log.Printf("clear readiness: %v", clearErr)
			}
			if clock.Wait(ctx, clk, delay) != nil {
				return
			}
			delay = min(2*delay, 30*time.Second)
			continue
		}
		delay = 2 * time.Second
		quarantined := false
		if cleared && !published {
			err := client.ready(ctx, string(version))
			quarantined = recordQuarantine(paths, err)
			if err != nil {
				log.Printf("mark readiness: %v", err)
			} else {
				published = true
			}
		}
		wait := 30 * time.Second
		if !published && !quarantined {
			wait = 2 * time.Second
		}
		if clock.Wait(ctx, clk, wait) != nil {
			return
		}
	}
}

func verifyAndEnable(ctx context.Context, paths installPaths, files fileSnapshot, smokeLabel string) ([]byte, error) {
	version, err := os.ReadFile("/version")
	if err == nil {
		err = verify(ctx, paths, string(version), smokeLabel)
	}
	if err == nil {
		err = paths.setVerified(true, paths.reconcileHost(ctx))
	}
	if err == nil {
		err = checkHealth(ctx, paths, files)
	}
	if err != nil {
		return nil, errors.Join(err, paths.setVerified(false, paths.reconcileHost(ctx)))
	}
	return version, nil
}

func recordQuarantine(paths installPaths, err error) bool {
	var recordErr error
	switch {
	case errors.Is(err, errQuarantined):
		recordErr = paths.writeFile(paths.quarantinedMarker, []byte("quarantined\n"), 0644)
	case err == nil:
		if recordErr = os.Remove(paths.quarantinedMarker); errors.Is(recordErr, fs.ErrNotExist) {
			recordErr = nil
		}
	}
	if recordErr != nil {
		log.Printf("record the quarantine state: %v", recordErr)
	}
	return errors.Is(err, errQuarantined)
}

func buildIdentity() (string, error) {
	h := sha256.New()
	for _, f := range []string{"/proc/self/exe", "/version"} {
		data, err := os.ReadFile(f)
		if err != nil {
			return "", err
		}
		h.Write(data)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
