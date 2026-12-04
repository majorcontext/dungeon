package cluster

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"

	"github.com/majorcontext/dungeon/sandbox"
)

// defaultDeleteTimeout bounds the wait for the backing pod to end when ctx has no
// deadline.
const defaultDeleteTimeout = 2 * time.Minute

// DeleteSandbox deletes a box's pod and waits for it to end. It deletes only
// the version it read, and only a pod that fence owns or an earlier holder
// left. A later or unprovable holder returns sandbox.ErrFenced with nothing
// deleted.
func (c *Client) DeleteSandbox(ctx context.Context, name string, fence sandbox.Fence) error {
	if fence.Token == "" {
		return fmt.Errorf("%w: delete %q: fence has no token", sandbox.ErrFenced, name)
	}
	return c.deletePlain(ctx, name, fence)
}

// DeleteSandboxIfOwned is DeleteSandbox for a failed attempt's cleanup. An
// absent box is success.
func (c *Client) DeleteSandboxIfOwned(ctx context.Context, name string, fence sandbox.Fence) error {
	if err := c.DeleteSandbox(ctx, name, fence); err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	return nil
}

// waitPodsGoneBySelector waits until no pod matching selector remains. A
// non-nil keep limits the wait to the pods it accepts: a replacement pod reuses
// the name, so it matches the same selector and never goes.
func (c *Client) waitPodsGoneBySelector(ctx context.Context, name, selector string, keep func(*corev1.Pod) bool) error {
	podClient := c.kubeClient.CoreV1().Pods(c.namespace)

	remaining, resourceVersion, err := listRemainingPods(ctx, podClient, selector, keep)
	if err != nil {
		return fmt.Errorf("sandbox: list pods for %q: %w", name, err)
	}
	if len(remaining) == 0 {
		return nil
	}

	for attempt := 1; ; attempt++ {
		if resourceVersion == "" {
			remaining, resourceVersion, err = listRemainingPods(ctx, podClient, selector, keep)
			if err != nil {
				return fmt.Errorf("sandbox: delete %q: %w", name, err)
			}
			if len(remaining) == 0 {
				return nil
			}
		}

		outcome, err := watchPodsOnce(ctx, podClient, selector, resourceVersion, remaining)
		if err != nil {
			return fmt.Errorf("sandbox: delete %q: %w", name, err)
		}
		if outcome.done {
			return nil
		}
		resourceVersion = outcome.resumeResourceVersion
		if err := backoffSleep(ctx, attempt); err != nil {
			return fmt.Errorf("sandbox: delete %q: %w", name, err)
		}
	}
}

// listRemainingPods lists every pod matching selector that keep accepts.
func listRemainingPods(ctx context.Context, podClient corev1client.PodInterface, selector string, keep func(*corev1.Pod) bool) (map[string]struct{}, string, error) {
	pods, err := podClient.List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, "", err
	}
	remaining := make(map[string]struct{}, len(pods.Items))
	for i := range pods.Items {
		if keep != nil && !keep(&pods.Items[i]) {
			continue
		}
		remaining[pods.Items[i].Name] = struct{}{}
	}
	return remaining, pods.ResourceVersion, nil
}

// podWatchOutcome is what one pass over a pod watch discovered.
type podWatchOutcome struct {
	done bool
	// resumeResourceVersion is where the next watch resumes; empty means re-List.
	resumeResourceVersion string
}

// watchPodsOnce watches selector from resourceVersion and drains it, removing
// deleted pods from remaining. A failed Watch call counts as a watch that closed
// immediately.
func watchPodsOnce(ctx context.Context, podClient corev1client.PodInterface, selector, resourceVersion string, remaining map[string]struct{}) (podWatchOutcome, error) {
	w, err := podClient.Watch(ctx, metav1.ListOptions{LabelSelector: selector, ResourceVersion: resourceVersion})
	if err != nil {
		return podWatchOutcome{}, nil
	}
	defer w.Stop()
	return drainPodWatch(ctx, w, remaining)
}

// drainPodWatch consumes w until remaining is empty, ctx ends, or the channel
// closes or yields watch.Error. The last two return an empty
// resumeResourceVersion so the caller re-Lists.
func drainPodWatch(ctx context.Context, w watch.Interface, remaining map[string]struct{}) (podWatchOutcome, error) {
	var lastResourceVersion string
	for {
		select {
		case <-ctx.Done():
			return podWatchOutcome{}, ctx.Err()
		case event, ok := <-w.ResultChan():
			if !ok {
				return podWatchOutcome{resumeResourceVersion: lastResourceVersion}, nil
			}
			if event.Type == watch.Error {
				return podWatchOutcome{}, nil
			}
			pod, ok := event.Object.(*corev1.Pod)
			if !ok {
				continue
			}
			lastResourceVersion = pod.ResourceVersion
			if event.Type == watch.Deleted {
				delete(remaining, pod.Name)
				if len(remaining) == 0 {
					return podWatchOutcome{done: true}, nil
				}
			}
		}
	}
}
