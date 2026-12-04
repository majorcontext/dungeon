package cluster

import (
	"context"
	"fmt"
	"io"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// jobNameLabel is stamped by the Job controller on its pods; unit tests seed it by hand.
const jobNameLabel = "job-name"

// jobDone reports a Complete or Failed condition; jobSucceeded tells them apart.
func jobDone(job *batchv1.Job) bool {
	for _, cond := range job.Status.Conditions {
		if (cond.Type == batchv1.JobComplete || cond.Type == batchv1.JobFailed) && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// jobSucceeded reports whether a done job completed successfully.
func jobSucceeded(job *batchv1.Job) bool {
	for _, cond := range job.Status.Conditions {
		if cond.Type == batchv1.JobComplete && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// jobLogs takes the container name from the caller: a real apiserver rejects GetLogs for a
// container the pod lacks, and the fake clientset hides that.
// A Job's BackoffLimit is 0, so at most one pod exists; if several do, the newest wins.
func (c *Client) jobLogs(ctx context.Context, jobName, container string) (string, error) {
	pods, err := c.kubeClient.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: jobNameLabel + "=" + jobName,
	})
	if err != nil {
		return "", fmt.Errorf("list pods for job %q: %w", jobName, err)
	}
	if len(pods.Items) == 0 {
		return "", nil
	}
	pod := pods.Items[0]
	for _, p := range pods.Items[1:] {
		if p.CreationTimestamp.After(pod.CreationTimestamp.Time) {
			pod = p
		}
	}

	return c.podContainerLogs(ctx, pod.Name, container)
}

func (c *Client) podContainerLogs(ctx context.Context, podName, container string) (string, error) {
	req := c.kubeClient.CoreV1().Pods(c.namespace).GetLogs(podName, &corev1.PodLogOptions{Container: container})
	stream, err := req.Stream(ctx)
	if err != nil {
		return "", fmt.Errorf("stream logs for pod %q container %q: %w", podName, container, err)
	}
	defer stream.Close()
	data, err := io.ReadAll(stream)
	if err != nil {
		return "", fmt.Errorf("read logs for pod %q container %q: %w", podName, container, err)
	}
	return string(data), nil
}
