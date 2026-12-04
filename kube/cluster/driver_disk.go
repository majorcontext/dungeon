package cluster

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	"github.com/majorcontext/dungeon/sandbox"
)

// DiskClaim is one box PVC with the claim that stamped it.
type DiskClaim struct {
	Name string
	// BoxID is empty for a PVC that no box owns, such as a pool replica's.
	BoxID    string
	Fence    sandbox.Fence
	Created  time.Time
	Anchored bool
}

// ListDiskClaims lists the box PVCs. The box is the one the name derives, else
// the one whose anchor owns the PVC.
func (c *Client) ListDiskClaims(ctx context.Context) ([]DiskClaim, error) {
	pvcs, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list disks: %w", err)
	}
	anchors, err := c.kubeClient.CoreV1().ConfigMaps(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: c.labels.BoxDiskAnchorLabel})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list disk anchors: %w", err)
	}
	live := make(map[types.UID]bool, len(anchors.Items))
	for _, a := range anchors.Items {
		live[a.UID] = true
	}
	var out []DiskClaim
	for i := range pvcs.Items {
		p := &pvcs.Items[i]
		anchor := anchorOf(p)
		if !strings.HasPrefix(p.Name, c.naming.SandboxPrefix) && anchor.claim == "" && p.Labels[c.labels.AdoptedLabel] != "true" {
			continue
		}
		claim := DiskClaim{Name: p.Name, Fence: c.labels.diskFence(p), Created: p.CreationTimestamp.Time}
		if id, err := c.boxIDFromSandboxName(p.Name); err == nil {
			claim.BoxID = id
		} else if anchor.claim != "" {
			claim.BoxID, _ = c.boxIDFromSandboxName(anchor.claim)
		}
		claim.Anchored = live[anchor.uid] && p.Name != anchor.claim && p.DeletionTimestamp == nil
		if id := p.Labels[c.labels.BoxIDLabel]; p.Labels[c.labels.AdoptedLabel] == "true" && id != "" {
			claim.BoxID, claim.Anchored = id, p.DeletionTimestamp == nil
		}
		out = append(out, claim)
	}
	return out, nil
}

// diskAnchor is the anchor ConfigMap that owns a PVC, as the PVC records it.
type diskAnchor struct {
	claim string
	uid   types.UID
}

func anchorOf(pvc *corev1.PersistentVolumeClaim) diskAnchor {
	for _, ref := range pvc.OwnerReferences {
		if ref.Kind == "ConfigMap" && strings.HasSuffix(ref.Name, boxDiskAnchorSuffix) {
			return diskAnchor{claim: strings.TrimSuffix(ref.Name, boxDiskAnchorSuffix), uid: ref.UID}
		}
	}
	return diskAnchor{}
}

// IsColdDisk reports whether name is a cold restore disk.
func IsColdDisk(name string) bool { return strings.HasPrefix(name, coldPrefix) }

// MarkDiskMounted records a mount of the PVC name. A missing PVC is not an error.
func (c *Client) MarkDiskMounted(ctx context.Context, name string) error {
	pvcs := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		pvc, err := pvcs.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		n, _ := strconv.ParseUint(pvc.Annotations[c.labels.MountSeqAnnotation], 10, 64)
		if pvc.Annotations == nil {
			pvc.Annotations = map[string]string{}
		}
		pvc.Annotations[c.labels.MountSeqAnnotation] = strconv.FormatUint(n+1, 10)
		_, err = pvcs.Update(ctx, pvc, metav1.UpdateOptions{})
		return err
	})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("sandbox: record a mount of pvc %q: %w", name, err)
	}
	return nil
}
