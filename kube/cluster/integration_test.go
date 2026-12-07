//go:build integration

package cluster

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

const integrationNamespace = "example-dev"

var (
	integrationClient *Client
	integrationKube   kubernetes.Interface
	integrationCfg    *rest.Config
)

func TestMain(m *testing.M) {
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		clientcmd.NewDefaultClientConfigLoadingRules(),
		&clientcmd.ConfigOverrides{},
	).ClientConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "integration: load kubeconfig: %v\n", err)
		os.Exit(1)
	}
	integrationCfg = cfg

	kube, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "integration: build clientset: %v\n", err)
		os.Exit(1)
	}
	integrationKube = kube

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err = kube.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   integrationNamespace,
			Labels: map[string]string{"owner": "example-backend-tests"},
		},
	}, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		fmt.Fprintf(os.Stderr, "integration: create namespace %q: %v\n", integrationNamespace, err)
		os.Exit(1)
	}

	c, err := New(cfg, integrationNamespace, testNaming())
	if err != nil {
		fmt.Fprintf(os.Stderr, "integration: build sandbox client: %v\n", err)
		os.Exit(1)
	}
	c.Plain, c.NetworkPolicyEnforced = true, true
	integrationClient = c

	os.Exit(m.Run())
}

type timings struct {
	rows []string
}

func (t *timings) record(step string, d time.Duration) {
	t.rows = append(t.rows, fmt.Sprintf("%-32s %v", step, d))
}

func (t *timings) print(tb testing.TB) {
	tb.Helper()
	tb.Log("=== integration timings ===")
	for _, row := range t.rows {
		tb.Log(row)
	}
}

func timed[T any](tm *timings, step string, fn func() (T, error)) (T, error) {
	start := time.Now()
	v, err := fn()
	tm.record(step, time.Since(start))
	return v, err
}

func timedErr(tm *timings, step string, fn func() error) error {
	start := time.Now()
	err := fn()
	tm.record(step, time.Since(start))
	return err
}

func TestIntegrationFullCycle(t *testing.T) {
	tm := &timings{}
	defer tm.print(t)

	name := uniqueBoxName(t, "fullcycle")
	ctx := context.Background()

	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = integrationClient.DeleteSandbox(cleanupCtx, name, testFence())
		_ = integrationKube.CoreV1().PersistentVolumeClaims(integrationNamespace).Delete(cleanupCtx, name, metav1.DeleteOptions{})
	})

	diskRef, err := timed(tm, "EnsureDisk", func() (string, error) {
		return integrationClient.EnsureDisk(ctx, name, 1, "", testFence())
	})
	if err != nil {
		t.Fatalf("EnsureDisk: %v", err)
	}
	if diskRef != name {
		t.Fatalf("EnsureDisk diskRef = %q, want %q", diskRef, name)
	}

	spec := BoxSpec{
		Name:      name,
		Image:     integrationTestImage(t),
		Command:   integrationTestCommand(),
		CPUMillis: 250,
		MemoryMiB: 256,
		Ports:     []int{8080},
		DiskRef:   diskRef,
		MountPath: "/home/agent",
		Labels:    map[string]string{"owner": "example-backend-tests"},
	}

	if _, err := timed(tm, "CreateSandbox", func() (SandboxRef, error) {
		return integrationClient.CreateSandbox(ctx, spec)
	}); err != nil {
		t.Fatalf("CreateSandbox: %v", err)
	}

	if err := timedErr(tm, "WaitReady", func() error {
		return waitIntegrationReady(ctx, name)
	}); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}

	if ip, err := integrationClient.PodIP(ctx, name); err != nil || ip == "" {
		t.Fatalf("PodIP after WaitReady = (%q, %v), want an address", ip, err)
	}

	if err := timedErr(tm, "DeleteSandbox", func() error {
		return integrationClient.DeleteSandbox(ctx, name, testFence())
	}); err != nil {
		t.Fatalf("DeleteSandbox: %v", err)
	}

	if _, err := integrationClient.PodIP(ctx, name); !errors.Is(err, ErrNotFound) {
		t.Fatalf("PodIP after DeleteSandbox: err = %v, want ErrNotFound", err)
	}

	if _, err := timed(tm, "CreateSandbox (recreate)", func() (SandboxRef, error) {
		return integrationClient.CreateSandbox(ctx, spec)
	}); err != nil {
		t.Fatalf("CreateSandbox (recreate): %v", err)
	}
	if err := timedErr(tm, "WaitReady (recreate)", func() error {
		return waitIntegrationReady(ctx, name)
	}); err != nil {
		t.Fatalf("WaitReady (recreate): %v", err)
	}

	if err := timedErr(tm, "DeleteSandbox (final)", func() error {
		return integrationClient.DeleteSandbox(ctx, name, testFence())
	}); err != nil {
		t.Fatalf("DeleteSandbox (final): %v", err)
	}
}

func TestIntegrationCreateNameTaken(t *testing.T) {
	name := uniqueBoxName(t, "nametaken")
	ctx := context.Background()
	spec := BoxSpec{Name: name, Image: integrationTestImage(t), Command: integrationTestCommand(), CPUMillis: 250, MemoryMiB: 256}

	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = integrationClient.DeleteSandbox(cleanupCtx, name, testFence())
	})

	if _, err := integrationClient.CreateSandbox(ctx, spec); err != nil {
		t.Fatalf("first CreateSandbox: %v", err)
	}
	if _, err := integrationClient.CreateSandbox(ctx, spec); !errors.Is(err, ErrNameTaken) {
		t.Fatalf("second CreateSandbox: err = %v, want ErrNameTaken", err)
	}
}

func uniqueBoxName(t *testing.T, prefix string) string {
	t.Helper()
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

// integrationTestImage is a digest-pinned Chainguard busybox. It runs
// non-root, which buildPodSpec requires.
func integrationTestImage(t *testing.T) string {
	t.Helper()
	if img := os.Getenv("DUNGEON_TEST_IMAGE"); img != "" {
		return img
	}
	return "cgr.dev/chainguard/busybox@sha256:bcf8d89b5908ed5a4c32ffa24d6207b42b3198661dc508ef4e7512b0875b01c9"
}

// integrationTestCommand overrides the entrypoint because the image sets no default CMD.
func integrationTestCommand() []string {
	return []string{"/bin/sh", "-c", "while true; do sleep 3600; done"}
}

func waitIntegrationReady(ctx context.Context, name string) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for {
		pod, err := integrationClient.getPlainPod(ctx, name)
		if ready, _ := podReadyCondition(pod); err == nil && ready {
			return nil
		}
		tick := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			tick.Stop()
			return ctx.Err()
		case <-tick.C:
		}
	}
}
