package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
)

type nodeClient struct {
	client    *http.Client
	url       string
	bootID    func() (string, error)
	cacheDisk func() (string, error)
	keys      nodeKeys
}

func newNodeClient(node, labelDomain, cacheIdentityFile string) (*nodeClient, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	client, err := rest.HTTPClientFor(config)
	if err != nil {
		return nil, err
	}
	return &nodeClient{
		client: client, url: config.Host + "/api/v1/nodes/" + url.PathEscape(node), bootID: readBootID,
		cacheDisk: cacheDiskReader(cacheIdentityFile), keys: newNodeKeys(labelDomain),
	}, nil
}

type nodeKeys struct {
	ready, version, preloaded, observedBoot, verifiedBoot, cacheDisk, quarantineTaint, smoke string
}

func newNodeKeys(domain string) nodeKeys {
	key := func(suffix string) string { return domain + "/" + suffix }
	return nodeKeys{
		ready:           key("runsc-ready"),
		version:         key("runsc-version"),
		preloaded:       key("runsc-preloaded"),
		observedBoot:    key("runsc-observed-boot"),
		verifiedBoot:    key("runsc-verified-boot"),
		cacheDisk:       key("runsc-cache-disk"),
		quarantineTaint: key("runsc-boot-mismatch"),
		smoke:           key("runsc-installer-smoke"),
	}
}

var errQuarantined = errors.New("preloaded node boot or cache identity mismatch")

const startupTaintKey = "startup-taint.cluster-autoscaler.kubernetes.io/runsc-not-ready"

func (n *nodeClient) patch(ctx context.Context, labels map[string]any, ready bool) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	node, err := n.get(ctx)
	if err != nil {
		return err
	}
	id, mismatch := n.bootIdentity(node)
	if mismatch {
		labels = map[string]any{n.keys.ready: nil, n.keys.version: nil}
		ready = false
	}
	taints := make([]corev1.Taint, 0, len(node.Spec.Taints)+1)
	found := false
	for _, taint := range node.Spec.Taints {
		if taint.Key == startupTaintKey && taint.Value == "true" && taint.Effect == corev1.TaintEffectNoSchedule {
			found = true
			if ready {
				continue
			}
		}
		taints = append(taints, taint)
	}
	if !ready && !found {
		taints = append(taints, corev1.Taint{Key: startupTaintKey, Value: "true", Effect: corev1.TaintEffectNoSchedule})
	}
	metadata := map[string]any{"resourceVersion": node.ResourceVersion, "labels": labels}
	spec := map[string]any{"taints": taints}
	if mismatch {
		for _, effect := range []corev1.TaintEffect{corev1.TaintEffectNoSchedule, corev1.TaintEffectNoExecute} {
			found := false
			for _, taint := range taints {
				if taint.Key == n.keys.quarantineTaint && taint.Effect == effect {
					found = true
				}
			}
			if !found {
				taints = append(taints, corev1.Taint{Key: n.keys.quarantineTaint, Value: "true", Effect: effect})
			}
		}
		spec["taints"] = taints
		spec["unschedulable"] = true
	} else if id.preloaded {
		marker := id.cache + "/" + id.boot
		if previous := node.Annotations[n.keys.observedBoot]; previous != "" && previous != marker {
			log.Printf("host boot changed from %s to %s; verifying the runtime again", previous, marker)
		}
		annotations := map[string]any{n.keys.observedBoot: marker}
		if ready {
			annotations[n.keys.verifiedBoot] = marker
		}
		if n.cacheDisk != nil {
			annotations[n.keys.cacheDisk] = id.disk
		}
		metadata["annotations"] = annotations
	}
	if err := n.update(ctx, metadata, spec); err != nil {
		return err
	}
	if mismatch {
		return errQuarantined
	}
	return nil
}

type nodeIdentity struct {
	cache, boot, disk string
	preloaded         bool
}

func (n *nodeClient) bootIdentity(node corev1.Node) (nodeIdentity, bool) {
	var id nodeIdentity
	id.cache, id.preloaded = node.Labels[n.keys.preloaded]
	observed, hasObserved := node.Annotations[n.keys.observedBoot]
	verified, hasVerified := node.Annotations[n.keys.verifiedBoot]
	disk, hasDisk := node.Annotations[n.keys.cacheDisk]
	mismatch := !id.preloaded && (hasObserved || hasVerified || hasDisk)
	for _, taint := range node.Spec.Taints {
		if taint.Key == n.keys.quarantineTaint {
			mismatch = true
		}
	}
	if !id.preloaded {
		return id, mismatch
	}
	var err error
	if id.boot, err = n.bootID(); err != nil || id.boot == "" {
		mismatch = true
	}
	if n.cacheDisk != nil {
		if id.disk, err = n.cacheDisk(); err != nil || id.disk == "" || (hasDisk && disk != id.disk) {
			mismatch = true
		}
	}
	return id, mismatch || id.cache == "" ||
		(hasObserved && !markerOf(observed, id.cache)) ||
		(hasVerified && !markerOf(verified, id.cache)) ||
		(!hasObserved && (hasVerified || node.Labels[n.keys.ready] == "true"))
}

func markerOf(marker, cache string) bool {
	parts := strings.Split(marker, "/")
	return len(parts) == 2 && parts[0] == cache && parts[0] != "" && parts[1] != ""
}

func (n *nodeClient) get(ctx context.Context) (corev1.Node, error) {
	var node corev1.Node
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, n.url, nil)
	if err != nil {
		return node, err
	}
	resp, err := n.client.Do(req)
	if err != nil {
		return node, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return node, fmt.Errorf("get node: HTTP %d", resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(&node); err != nil {
		return node, fmt.Errorf("decode node: %w", err)
	}
	if node.ResourceVersion == "" {
		return node, fmt.Errorf("node resourceVersion is empty")
	}
	return node, nil
}

func (n *nodeClient) update(ctx context.Context, metadata, spec map[string]any) error {
	body, err := json.Marshal(map[string]any{"metadata": metadata, "spec": spec})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, n.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/merge-patch+json")
	resp, err := n.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("patch node labels: HTTP %d", resp.StatusCode)
	}
	return nil
}

func (n *nodeClient) clear(ctx context.Context) error {
	return n.patch(ctx, map[string]any{n.keys.ready: nil, n.keys.version: nil}, false)
}
func (n *nodeClient) ready(ctx context.Context, version string) error {
	return n.patch(ctx, map[string]any{n.keys.ready: "true", n.keys.version: version}, true)
}

func readBootID() (string, error) {
	data, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(data))
	parsed, err := uuid.Parse(id)
	if err != nil || parsed.String() != id {
		return "", fmt.Errorf("invalid host boot ID")
	}
	return id, nil
}

func cacheDiskReader(pattern string) func() (string, error) {
	if pattern == "" {
		return nil
	}
	return func() (string, error) {
		matches, err := filepath.Glob("/host" + pattern)
		if err != nil {
			return "", err
		}
		if len(matches) != 1 {
			return "", fmt.Errorf("cache identity file %s matches %d files, want 1", pattern, len(matches))
		}
		data, err := os.ReadFile(matches[0])
		if err != nil {
			return "", err
		}
		sum := sha256.Sum256(data)
		return hex.EncodeToString(sum[:]), nil
	}
}
