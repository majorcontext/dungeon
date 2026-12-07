package kube

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/kube/kubetest"
	"github.com/majorcontext/dungeon/sandbox"
)

func TestStatusOf_CarriesRestartsAndTerminations(t *testing.T) {
	at := time.Date(2026, 12, 7, 13, 43, 24, 0, time.UTC)
	st := cluster.SandboxState{Found: true, Ready: true, Restarts: 3,
		LastTerminated: &cluster.Termination{Code: 137, Reason: "OOMKilled", At: at},
		LastEnded:      &cluster.Termination{Reason: "Evicted", Message: "m", At: at},
	}

	got := statusOf(st)

	if got.Restarts != 3 || got.LastTerminated == nil || got.LastTerminated.Reason != "OOMKilled" || got.LastTerminated.Code != 137 || !got.LastTerminated.At.Equal(at) {
		t.Errorf("status = %+v; want 3 restarts and the OOMKilled termination", got)
	}
	if got.LastEnded == nil || got.LastEnded.Reason != "Evicted" || got.LastEnded.Message != "m" {
		t.Errorf("LastEnded = %+v; want the Evicted ending", got.LastEnded)
	}
}

func TestDriverInspect_ExitCarriesTheTimeThePodEnded(t *testing.T) {
	finished := time.Date(2026, 12, 7, 4, 15, 37, 0, time.UTC)
	c := kubetest.New(t)
	d := &Driver{Client: c.Client, Site: "s"}
	const key = sandbox.Key("box_01h455vb4pex5vsknk084sn02q")
	c.Plant(sandbox.Object{Kind: sandbox.KindSandbox, Box: key, Fence: sandbox.Fence{Epoch: 1, Token: "t"}})
	name, _ := c.Client.Naming().SandboxName(key)
	pod, err := c.Kube.CoreV1().Pods(kubetest.Namespace).Get(t.Context(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pod.Status.Phase = corev1.PodFailed
	pod.Status.Reason = "Evicted"
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, FinishedAt: metav1.NewTime(finished)}}}}
	if _, err := c.Kube.CoreV1().Pods(kubetest.Namespace).UpdateStatus(t.Context(), pod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	st, err := d.Inspect(t.Context(), key)

	if err != nil || st.Exit == nil || !st.Exit.At.Equal(finished) {
		t.Fatalf("Inspect = %+v, %v; want Exit.At %s", st.Exit, err, finished)
	}
}
