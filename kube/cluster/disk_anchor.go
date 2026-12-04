package cluster

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// An anchor ConfigMap is a second owner of an adopted PVC. The package reads
// and sweeps anchors only.
const (
	// Derive the name from the claim name so reclaim needs no lookup.
	boxDiskAnchorSuffix = "-anchor"
)

// boxDiskAnchorName returns the anchor ConfigMap name for claimName.
func boxDiskAnchorName(claimName string) string {
	return claimName + boxDiskAnchorSuffix
}

// DeleteBoxDiskAnchor deletes claimName's anchor; an absent anchor is success.
// It must run only after the PVC is gone or deleted by the same caller. An
// anchor deleted under a live PVC leaves a dangling owner that the garbage
// collector collects unordered. Keep default propagation; Orphan would hide a
// caller that breaks this rule.
func (c *Client) DeleteBoxDiskAnchor(ctx context.Context, claimName string) error {
	if claimName == "" {
		return nil
	}
	name := boxDiskAnchorName(claimName)
	err := c.kubeClient.CoreV1().ConfigMaps(c.namespace).Delete(ctx, name, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("sandbox: delete disk anchor %q: %w", name, err)
	}
	return nil
}

// ListOrphanedBoxDiskAnchors returns the claim name of every anchor that no PVC
// references. That is only the cluster half of garbage: an adoption in flight
// looks the same, so the caller must also check that the box row is gone.
// Ownership matches on name and UID, as the garbage collector does, so a PVC that
// names a deleted anchor does not count as owned.
func (c *Client) ListOrphanedBoxDiskAnchors(ctx context.Context) ([]string, error) {
	anchors, err := c.kubeClient.CoreV1().ConfigMaps(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.BoxDiskAnchorLabel})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list disk anchors: %w", err)
	}
	if len(anchors.Items) == 0 {
		return nil, nil
	}
	pvcs, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list pvcs to find orphaned disk anchors: %w", err)
	}
	owned := make(map[types.UID]bool, len(pvcs.Items))
	for _, pvc := range pvcs.Items {
		for _, ref := range pvc.OwnerReferences {
			if ref.Kind == "ConfigMap" {
				owned[ref.UID] = true
			}
		}
	}
	var orphaned []string
	for _, anchor := range anchors.Items {
		if owned[anchor.UID] {
			continue
		}
		claimName := anchor.Labels[c.labels.BoxDiskAnchorLabel]
		if claimName == "" {
			continue
		}
		orphaned = append(orphaned, claimName)
	}
	return orphaned, nil
}
