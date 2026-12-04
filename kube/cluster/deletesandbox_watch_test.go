package cluster

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/majorcontext/dungeon/sandbox"
)

func TestDeleteSandbox_PodWatchErrorTriggersRefreshInsteadOfHanging(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pod := newPodObject("box1", "uid-1", corev1.PodRunning, "10.0.0.1")
		c, _, kube := newTestClient(t, nil, []runtime.Object{pod})
		keepFirstPodDelete(kube)

		fw := watch.NewFake()
		var watchCalls int32
		kube.PrependWatchReactor("pods", func(ktesting.Action) (bool, watch.Interface, error) {
			if atomic.AddInt32(&watchCalls, 1) == 1 {
				return true, fw, nil
			}
			return false, nil, nil
		})

		done := make(chan error, 1)
		go func() {
			done <- c.DeleteSandbox(context.Background(), "box1", testFence())
		}()

		synctest.Wait()

		fw.Error(&metav1.Status{
			Status:  metav1.StatusFailure,
			Reason:  metav1.StatusReasonExpired,
			Code:    410,
			Message: "resourceVersion too old",
		})

		if err := kube.CoreV1().Pods(testNamespace).Delete(context.Background(), "box1", metav1.DeleteOptions{}); err != nil {
			t.Fatalf("delete pod: %v", err)
		}

		start := time.Now()
		err := <-done
		elapsed := time.Since(start)

		if err != nil {
			t.Fatalf("DeleteSandbox: %v (a watch.Error must trigger a refresh-and-reconnect, not a silent hang to the deadline)", err)
		}
		if elapsed >= defaultDeleteTimeout {
			t.Errorf("DeleteSandbox took %v of fake time; want well under the %v deadline", elapsed, defaultDeleteTimeout)
		}
	})
}

func keepFirstPodDelete(kube *kubefake.Clientset) {
	n := 0
	kube.PrependReactor("delete", "pods", func(ktesting.Action) (bool, runtime.Object, error) {
		n++
		return n == 1, nil, nil
	})
}

func testFence() sandbox.Fence { return sandbox.OperatorFence(1) }
