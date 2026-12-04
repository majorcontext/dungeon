package cluster

import (
	"context"
	"fmt"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// nodeLeaseNamespace holds kubelet Node Leases. A live kubelet renews its Lease every
// few seconds; a torn-down node's Lease goes stale and never recovers. The reaper
// reads it, because a GCE compute lookup is meaningless on Autopilot.
const nodeLeaseNamespace = "kube-node-lease"

// DiskAttachment is one box disk's live VolumeAttachment, paired with whether its
// node still exists and when that node's kubelet last renewed its Lease.
type DiskAttachment struct {
	// DiskName is the bx- PersistentVolumeClaim name the attachment's
	// PersistentVolume is bound to.
	DiskName string
	// NodeName is the node the VolumeAttachment pins the disk to.
	NodeName string
	// NodePresent reports whether NodeName still exists as a Node object.
	NodePresent bool
	// LeaseRenewedAt is when the kubelet last renewed its Lease; zero when no
	// Lease was found.
	LeaseRenewedAt time.Time
}

// ListDiskAttachments returns box disks (PVCs prefixed c.naming.SandboxPrefix) that have
// a VolumeAttachment. A non-box PV is never returned. A VolumeAttachment
// references a PV, so each PV resolves to its bound PVC through Spec.ClaimRef.
// Node facts are cached per node, so N attachments on one dead node cost one Node
// Get and one Lease Get.
func (c *Client) ListDiskAttachments(ctx context.Context) ([]DiskAttachment, error) {
	vas, err := c.kubeClient.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list volumeattachments: %w", err)
	}

	nodeCache := map[string]nodeLiveness{}
	out := make([]DiskAttachment, 0, len(vas.Items))
	for i := range vas.Items {
		va := &vas.Items[i]
		pvName := va.Spec.Source.PersistentVolumeName
		if pvName == nil || *pvName == "" {
			continue
		}
		diskName, ok, err := c.boxDiskNameForPV(ctx, *pvName)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}

		node := va.Spec.NodeName
		live, cached := nodeCache[node]
		if !cached {
			live, err = c.nodeLivenessFacts(ctx, node)
			if err != nil {
				return nil, err
			}
			nodeCache[node] = live
		}

		out = append(out, DiskAttachment{
			DiskName:       diskName,
			NodeName:       node,
			NodePresent:    live.present,
			LeaseRenewedAt: live.leaseRenewedAt,
		})
	}
	return out, nil
}

// DiskAttachmentNode returns the node a VolumeAttachment pins pvcName's volume to,
// or "" when none does or the claim is gone or unbound. It takes any claim name,
// so it sees an adopted golden-pool disk.
func (c *Client) DiskAttachmentNode(ctx context.Context, pvcName string) (string, error) {
	pvc, err := c.kubeClient.CoreV1().PersistentVolumeClaims(c.namespace).Get(ctx, pvcName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("sandbox: get pvc %q: %w", pvcName, err)
	}
	if pvc.Spec.VolumeName == "" {
		return "", nil
	}
	vas, err := c.kubeClient.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", fmt.Errorf("sandbox: list volumeattachments: %w", err)
	}
	for _, va := range vas.Items {
		if pv := va.Spec.Source.PersistentVolumeName; pv != nil && *pv == pvc.Spec.VolumeName {
			return va.Spec.NodeName, nil
		}
	}
	return "", nil
}

// boxDiskNameForPV resolves a PV to the bx- PVC it is bound to. It reports
// ok=false for a PV that is not a box disk or is gone.
func (c *Client) boxDiskNameForPV(ctx context.Context, pvName string) (string, bool, error) {
	pv, err := c.kubeClient.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("sandbox: get pv %q: %w", pvName, err)
	}
	claim := pv.Spec.ClaimRef
	if claim == nil || claim.Namespace != c.namespace {
		return "", false, nil
	}
	if !strings.HasPrefix(claim.Name, c.naming.SandboxPrefix) {
		return "", false, nil
	}
	return claim.Name, true, nil
}

// nodeLiveness bundles the two API facts nodeLivenessFacts reads.
type nodeLiveness struct {
	present        bool
	leaseRenewedAt time.Time
}

// nodeLivenessFacts reports whether the Node exists and when its kubelet last
// renewed its Lease. An absent Node or Lease is a fact, not an error. Any other
// API error returns, so a transient failure never reads as "node gone" and
// triggers a false detach.
func (c *Client) nodeLivenessFacts(ctx context.Context, node string) (nodeLiveness, error) {
	_, err := c.kubeClient.CoreV1().Nodes().Get(ctx, node, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return nodeLiveness{present: false}, nil
	case err != nil:
		return nodeLiveness{}, fmt.Errorf("sandbox: get node %q: %w", node, err)
	}

	lease, err := c.kubeClient.CoordinationV1().Leases(nodeLeaseNamespace).Get(ctx, node, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nodeLiveness{present: true}, nil
		}
		return nodeLiveness{}, fmt.Errorf("sandbox: get node lease %q: %w", node, err)
	}
	var renewed time.Time
	if lease.Spec.RenewTime != nil {
		renewed = lease.Spec.RenewTime.Time
	}
	return nodeLiveness{present: true, leaseRenewedAt: renewed}, nil
}
