package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
)

type nodeClient struct {
	client *http.Client
	url    string
	bootID func() (string, error)
	keys   nodeKeys
}

func newNodeClient(node, labelDomain string) (*nodeClient, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	client, err := rest.HTTPClientFor(config)
	if err != nil {
		return nil, err
	}
	return &nodeClient{client: client, url: config.Host + "/api/v1/nodes/" + url.PathEscape(node), bootID: readBootID, keys: newNodeKeys(labelDomain)}, nil
}

type nodeKeys struct {
	ready, version, preloaded, observedBoot, verifiedBoot, quarantineTaint, smoke string
}

func newNodeKeys(domain string) nodeKeys {
	key := func(suffix string) string { return domain + "/" + suffix }
	return nodeKeys{
		ready:           key("runsc-ready"),
		version:         key("runsc-version"),
		preloaded:       key("runsc-preloaded"),
		observedBoot:    key("runsc-observed-boot"),
		verifiedBoot:    key("runsc-verified-boot"),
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
	cache, boot, preloaded, mismatch := n.bootIdentity(node)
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
	} else if preloaded {
		annotations := map[string]any{n.keys.observedBoot: cache + "/" + boot}
		if ready {
			annotations[n.keys.verifiedBoot] = cache + "/" + boot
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

func (n *nodeClient) bootIdentity(node corev1.Node) (cache, boot string, preloaded, mismatch bool) {
	cache, preloaded = node.Labels[n.keys.preloaded]
	observed, hasObserved := node.Annotations[n.keys.observedBoot]
	verified, hasVerified := node.Annotations[n.keys.verifiedBoot]
	mismatch = !preloaded && (hasObserved || hasVerified)
	for _, taint := range node.Spec.Taints {
		if taint.Key == n.keys.quarantineTaint {
			mismatch = true
		}
	}
	if preloaded {
		var bootErr error
		boot, bootErr = n.bootID()
		if bootErr != nil || boot == "" {
			mismatch = true
		}
		identity := cache + "/" + boot
		mismatch = mismatch || cache == "" || (hasObserved && observed != identity) || (hasVerified && verified != identity) || (!hasObserved && (hasVerified || node.Labels[n.keys.ready] == "true"))
	}
	return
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
