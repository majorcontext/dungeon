package cluster

import (
	"testing"

	"k8s.io/client-go/rest"
)

func TestNewSetsClientRateLimits(t *testing.T) {
	cfg := &rest.Config{Host: "https://example.invalid:6443"}

	c, err := New(cfg, "example", testNaming())
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if got, want := c.restConfig.QPS, float32(sandboxClientQPS); got != want {
		t.Errorf("restConfig.QPS = %v, want %v", got, want)
	}
	if got, want := c.restConfig.Burst, sandboxClientBurst; got != want {
		t.Errorf("restConfig.Burst = %v, want %v", got, want)
	}
}

func TestNewRespectsCallerRateLimits(t *testing.T) {
	cfg := &rest.Config{Host: "https://example.invalid:6443", QPS: 7, Burst: 9}

	c, err := New(cfg, "example", testNaming())
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if got, want := c.restConfig.QPS, float32(7); got != want {
		t.Errorf("restConfig.QPS = %v, want %v (caller value)", got, want)
	}
	if got, want := c.restConfig.Burst, 9; got != want {
		t.Errorf("restConfig.Burst = %v, want %v (caller value)", got, want)
	}
}
