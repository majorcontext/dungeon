package cluster

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"

	"github.com/majorcontext/dungeon/sandbox/vocab"
)

// WatchNodeJoins signals ch once per node added after the watch starts; nodes
// that exist at start are not joins. Pass the placement the pre-pull targets
// as override, not c.Placement, or the watch sees the wrong node set. ch
// should be buffered: a full channel drops the signal. A Forbidden error
// returns, because retrying a missing grant is churn; other errors retry.
func (c *Client) WatchNodeJoins(ctx context.Context, override NodePlacement, ch chan<- struct{}) error {
	if !c.RunscProfile() || len(c.RunscSmallNodeLabels) == 0 {
		return c.watchNodeJoins(ctx, override, "", ch)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make(chan error, 2)
	for _, class := range []vocab.SizeClass{"", vocab.SizeClassSmall} {
		go func() { errs <- c.watchNodeJoins(ctx, override, class, ch) }()
	}
	err := <-errs
	cancel()
	return errors.Join(err, <-errs)
}

func (c *Client) watchNodeJoins(ctx context.Context, override NodePlacement, class vocab.SizeClass, ch chan<- struct{}) error {
	placement := resolvePlacement(override, c.Placement)
	nodeClient := c.kubeClient.CoreV1().Nodes()
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return nil
		}

		resourceVersion, err := listNodeResourceVersion(ctx, nodeClient, c.nodeLabelSelector(placement, class))
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if apierrors.IsForbidden(err) {
				return fmt.Errorf("sandbox: node join watch: list nodes: %w", err)
			}
			if backoffSleep(ctx, attempt+1) != nil {
				return nil
			}
			continue
		}

		reconnect, err := c.watchNodeJoinsOnce(ctx, nodeClient, placement, class, resourceVersion, ch)
		if err != nil {
			return err
		}
		if !reconnect {
			return nil
		}
		if backoffSleep(ctx, attempt+1) != nil {
			return nil
		}
	}
}

// listNodeResourceVersion only seeds the watch; the listed nodes are ignored.
func listNodeResourceVersion(ctx context.Context, nodeClient corev1client.NodeInterface, labelSelector string) (string, error) {
	list, err := nodeClient.List(ctx, metav1.ListOptions{LabelSelector: labelSelector})
	if err != nil {
		return "", err
	}
	return list.ResourceVersion, nil
}

// watchNodeJoinsOnce drains one watch. reconnect=true means the watch ended and
// the caller should back off. A non-nil err (Forbidden) means give up.
func (c *Client) watchNodeJoinsOnce(ctx context.Context, nodeClient corev1client.NodeInterface, placement NodePlacement, class vocab.SizeClass, resourceVersion string, ch chan<- struct{}) (reconnect bool, err error) {
	w, err := nodeClient.Watch(ctx, metav1.ListOptions{LabelSelector: c.nodeLabelSelector(placement, class), ResourceVersion: resourceVersion})
	if err != nil {
		if ctx.Err() != nil {
			return false, nil
		}
		if apierrors.IsForbidden(err) {
			return false, fmt.Errorf("sandbox: node join watch: watch nodes: %w", err)
		}
		return true, nil
	}
	defer w.Stop()

	for {
		select {
		case <-ctx.Done():
			return false, nil
		case event, ok := <-w.ResultChan():
			if !ok {
				return true, nil
			}
			if event.Type == watch.Error {
				return true, nil
			}
			if event.Type != watch.Added {
				continue
			}
			node, ok := event.Object.(*corev1.Node)
			// Re-check labels client-side; do not trust server filtering alone.
			if !ok || !c.matchesNode(placement, class, node.Labels) {
				continue
			}
			select {
			case ch <- struct{}{}:
			default:
			}
		}
	}
}
