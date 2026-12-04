package cluster

import (
	"context"
	"testing"
	"testing/synctest"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
)

func amd64NodeLabels() map[string]string {
	return map[string]string{
		archNodeSelectorKey: ArchAmd64,
	}
}

func amd64Node(name string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: amd64NodeLabels()}}
}

func nonMatchingNode(name string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{
		"kubernetes.io/os": "linux",
	}}}
}

func assertNoSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
		t.Fatal("received an unexpected signal on ch")
	default:
	}
}

func assertSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	default:
		t.Fatal("expected a pending signal on ch, got none")
	}
}

func TestWatchNodeJoins_SendsOnMatchingNodeAdd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, kube := newTestClient(t, nil, nil)
		ch := make(chan struct{}, 1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		done := make(chan error, 1)
		go func() {
			done <- c.WatchNodeJoins(ctx, NodePlacement{}, ch)
		}()

		synctest.Wait()
		assertNoSignal(t, ch)

		if _, err := kube.CoreV1().Nodes().Create(context.Background(), amd64Node("n1"), metav1.CreateOptions{}); err != nil {
			t.Fatalf("create node: %v", err)
		}
		synctest.Wait()

		assertSignal(t, ch)

		cancel()
		synctest.Wait()
		if err := <-done; err != nil {
			t.Fatalf("WatchNodeJoins: %v, want nil on ctx cancel", err)
		}
	})
}

func TestWatchNodeJoins_IgnoresPreexistingNodeAtStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, _ := newTestClient(t, nil, []runtime.Object{amd64Node("existing")})
		ch := make(chan struct{}, 1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		done := make(chan error, 1)
		go func() {
			done <- c.WatchNodeJoins(ctx, NodePlacement{}, ch)
		}()

		synctest.Wait()
		assertNoSignal(t, ch)

		cancel()
		synctest.Wait()
		<-done
	})
}

func TestWatchNodeJoins_IgnoresNonMatchingNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, kube := newTestClient(t, nil, nil)
		ch := make(chan struct{}, 1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		done := make(chan error, 1)
		go func() {
			done <- c.WatchNodeJoins(ctx, NodePlacement{}, ch)
		}()

		synctest.Wait()

		if _, err := kube.CoreV1().Nodes().Create(context.Background(), nonMatchingNode("system-node"), metav1.CreateOptions{}); err != nil {
			t.Fatalf("create node: %v", err)
		}
		synctest.Wait()

		assertNoSignal(t, ch)

		cancel()
		synctest.Wait()
		<-done
	})
}

func TestWatchNodeJoins_BurstOfAddsCoalescesInChannel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, kube := newTestClient(t, nil, nil)
		ch := make(chan struct{}, 1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		done := make(chan error, 1)
		go func() {
			done <- c.WatchNodeJoins(ctx, NodePlacement{}, ch)
		}()

		synctest.Wait()

		for i, name := range []string{"n1", "n2", "n3"} {
			if _, err := kube.CoreV1().Nodes().Create(context.Background(), amd64Node(name), metav1.CreateOptions{}); err != nil {
				t.Fatalf("create node %d: %v", i, err)
			}
		}
		synctest.Wait()

		assertSignal(t, ch)
		assertNoSignal(t, ch)

		cancel()
		synctest.Wait()
		<-done
	})
}

func TestWatchNodeJoins_ForbiddenListGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, kube := newTestClient(t, nil, nil)
		kube.PrependReactor("list", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, forbiddenErr("list", "nodes")
		})

		ch := make(chan struct{}, 1)
		err := c.WatchNodeJoins(context.Background(), NodePlacement{}, ch)
		if err == nil {
			t.Fatal("WatchNodeJoins: nil error, want non-nil (forbidden)")
		}
	})
}

func c4aNodeLabels() map[string]string {
	return map[string]string{
		archNodeSelectorKey: ArchArm64,
	}
}

func c4aNode(name string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: c4aNodeLabels()}}
}

func TestWatchNodeJoins_OverridePlacementWinsOverFleet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c4a := NodePlacement{ComputeClass: computeClassPerformance, MachineFamily: MachineFamilyC4A}
		c, _, kube := newTestClient(t, nil, nil)
		ch := make(chan struct{}, 1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		done := make(chan error, 1)
		go func() {
			done <- c.WatchNodeJoins(ctx, c4a, ch)
		}()

		synctest.Wait()
		assertNoSignal(t, ch)

		if _, err := kube.CoreV1().Nodes().Create(context.Background(), c4aNode("c4a-1"), metav1.CreateOptions{}); err != nil {
			t.Fatalf("create node: %v", err)
		}
		synctest.Wait()

		assertSignal(t, ch)

		cancel()
		synctest.Wait()
		if err := <-done; err != nil {
			t.Fatalf("WatchNodeJoins: %v, want nil on ctx cancel", err)
		}
	})
}

func TestWatchNodeJoins_OverrideUnsetFallsBackToFleet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c4a := NodePlacement{ComputeClass: computeClassPerformance, MachineFamily: MachineFamilyC4A}
		c, _, kube := newTestClient(t, nil, nil)
		c.Placement = c4a
		ch := make(chan struct{}, 1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		done := make(chan error, 1)
		go func() {
			done <- c.WatchNodeJoins(ctx, NodePlacement{}, ch)
		}()

		synctest.Wait()

		if _, err := kube.CoreV1().Nodes().Create(context.Background(), c4aNode("c4a-1"), metav1.CreateOptions{}); err != nil {
			t.Fatalf("create node: %v", err)
		}
		synctest.Wait()

		assertSignal(t, ch)

		cancel()
		synctest.Wait()
		if err := <-done; err != nil {
			t.Fatalf("WatchNodeJoins: %v, want nil on ctx cancel", err)
		}
	})
}
