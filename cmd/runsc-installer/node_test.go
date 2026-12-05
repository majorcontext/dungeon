package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func TestNodeReadinessAtomicTaintUpdate(t *testing.T) {
	startup := map[string]any{"key": startupTaintKey, "value": "true", "effect": "NoSchedule"}
	other := map[string]any{"key": "other", "effect": "NoSchedule"}
	for _, ready := range []bool{false, true} {
		gets, patches, patch := 0, 0, map[string]any{}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				gets++
				initial := append([][]any{{}, {other}}[gets-1], map[bool][]any{false: {}, true: {startup}}[ready]...)
				_ = json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{"resourceVersion": string(rune('0' + gets))}, "spec": map[string]any{"taints": initial}})
				return
			}
			patches++
			if patches == 1 {
				w.WriteHeader(http.StatusConflict)
				return
			}
			if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
				t.Error(err)
			}
		}))
		client := &nodeClient{client: server.Client(), url: server.URL, keys: newNodeKeys("example.com")}
		update := map[bool]func() error{false: func() error { return client.clear(context.Background()) }, true: func() error { return client.ready(context.Background(), "v1") }}[ready]
		first, second := update(), update()
		labels := map[string]any{"example.com/runsc-ready": map[bool]any{false: nil, true: "true"}[ready], "example.com/runsc-version": map[bool]any{false: nil, true: "v1"}[ready]}
		taints := append([]any{other}, map[bool][]any{false: {startup}, true: {}}[ready]...)
		want := map[string]any{"metadata": map[string]any{"resourceVersion": "2", "labels": labels}, "spec": map[string]any{"taints": taints}}
		if first == nil || second != nil || gets != 2 || patches != 2 || !reflect.DeepEqual(patch, want) {
			t.Errorf("ready=%v errors=%v,%v gets=%d patches=%d patch=%v, want %v", ready, first, second, gets, patches, patch, want)
		}
		server.Close()
	}
}

func TestPreloadedFirstObservationIsPersistedBeforeInstall(t *testing.T) {
	var patch map[string]any
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_ = json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{"resourceVersion": "1", "labels": map[string]string{newNodeKeys("example.com").preloaded: "cache-a"}}})
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&patch)
	}))
	defer s.Close()
	c := &nodeClient{client: s.Client(), url: s.URL, bootID: func() (string, error) { return "boot-a", nil }, keys: newNodeKeys("example.com")}
	if err := c.clear(context.Background()); err != nil {
		t.Fatal(err)
	}
	metadata := patch["metadata"].(map[string]any)
	annotations := metadata["annotations"].(map[string]any)
	if annotations[newNodeKeys("example.com").observedBoot] != "cache-a/boot-a" {
		t.Fatalf("observation not persisted: %v", patch)
	}
	if metadata["labels"].(map[string]any)["example.com/runsc-ready"] != nil {
		t.Fatalf("observation left readiness set: %v", patch)
	}
}

func TestPlainNodeDoesNotReadBootID(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_ = json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{"resourceVersion": "1"}})
		}
	}))
	defer s.Close()
	c := &nodeClient{client: s.Client(), url: s.URL, bootID: func() (string, error) { t.Fatal("plain node read boot ID"); return "", nil }, keys: newNodeKeys("example.com")}
	if err := c.clear(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.ready(context.Background(), "v1"); err != nil {
		t.Fatal(err)
	}
}

func TestPreloadedIdentityFailuresQuarantine(t *testing.T) {
	for _, tc := range []struct {
		name, cache, observed, verified, boot string
		bootErr, quarantined                  bool
	}{
		{name: "sticky quarantine", cache: "cache-a", observed: "cache-a/boot-a", verified: "cache-a/boot-a", boot: "boot-a", quarantined: true},
		{name: "verified mismatch", cache: "cache-a", observed: "cache-a/new-boot", verified: "cache-a/old-boot", boot: "new-boot"},
		{name: "changed cache", cache: "cache-b", observed: "cache-a/boot-a", boot: "boot-a"},
		{name: "changed boot before verification", cache: "cache-a", observed: "cache-a/boot-a", boot: "boot-b"},
		{name: "malformed marker", cache: "cache-a", observed: "invalid", boot: "boot-a"},
		{name: "empty cache", cache: "", boot: "boot-a"},
		{name: "unreadable boot", cache: "cache-a", observed: "cache-a/boot-a", bootErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var patch map[string]any
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					annotations := map[string]string{}
					if tc.observed != "" {
						annotations[newNodeKeys("example.com").observedBoot] = tc.observed
					}
					if tc.verified != "" {
						annotations[newNodeKeys("example.com").verifiedBoot] = tc.verified
					}
					taints := []any{}
					if tc.quarantined {
						taints = append(taints, map[string]any{"key": newNodeKeys("example.com").quarantineTaint, "value": "true", "effect": "NoSchedule"})
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{"resourceVersion": "1", "labels": map[string]string{newNodeKeys("example.com").preloaded: tc.cache, "example.com/runsc-ready": "true"}, "annotations": annotations}, "spec": map[string]any{"taints": taints}})
					return
				}
				_ = json.NewDecoder(r.Body).Decode(&patch)
			}))
			defer s.Close()
			c := &nodeClient{client: s.Client(), url: s.URL, bootID: func() (string, error) {
				if tc.bootErr {
					return "", fmt.Errorf("unavailable")
				}
				return tc.boot, nil
			}, keys: newNodeKeys("example.com")}
			if err := c.clear(context.Background()); err == nil {
				t.Fatal("invalid identity accepted")
			}
			spec := patch["spec"].(map[string]any)
			if spec["unschedulable"] != true {
				t.Fatalf("not cordoned: %v", patch)
			}
			found := map[string]int{}
			for _, v := range spec["taints"].([]any) {
				taint := v.(map[string]any)
				if taint["key"] == newNodeKeys("example.com").quarantineTaint && taint["value"] == "true" {
					found[taint["effect"].(string)]++
				}
			}
			if found["NoSchedule"] != 1 || found["NoExecute"] != 1 {
				t.Fatalf("missing quarantine taint: %v", patch)
			}
			metadata := patch["metadata"].(map[string]any)
			labels := metadata["labels"].(map[string]any)
			if value, ok := labels["example.com/runsc-ready"]; !ok || value != nil {
				t.Fatalf("readiness not cleared: %v", patch)
			}
		})
	}
}
