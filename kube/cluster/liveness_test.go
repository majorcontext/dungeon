package cluster

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestGetPlainPod_AbsentPodReturnsNotFound(t *testing.T) {
	c, _, _ := newTestClient(t, nil, nil)
	_, err := c.getPlainPod(context.Background(), "missing")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("getPlainPod: err = %v, want ErrNotFound", err)
	}
}

func TestPodIP(t *testing.T) {
	c, _, _ := newTestClient(t, nil, []runtime.Object{newPodObject("box1", "uid-1", corev1.PodRunning, "10.0.0.5")})
	ip, err := c.PodIP(context.Background(), "box1")
	if err != nil {
		t.Fatalf("PodIP: %v", err)
	}
	if ip != "10.0.0.5" {
		t.Errorf("PodIP = %q, want 10.0.0.5", ip)
	}
}

func TestPodIP_NoPodYet(t *testing.T) {
	c, _, _ := newTestClient(t, nil, nil)
	if _, err := c.PodIP(context.Background(), "box1"); err == nil {
		t.Fatalf("PodIP: err = nil, want non-nil (no pod yet)")
	}
}
