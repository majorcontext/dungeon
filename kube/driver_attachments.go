package kube

import (
	"context"
	"iter"

	"github.com/majorcontext/dungeon/sandbox"
)

// listAttachments lists the box volumes that a VolumeAttachment pins to a node, with the facts that tell whether the node is gone. A volume whose name maps to no box is left out.
func (d *Driver) listAttachments(ctx context.Context) iter.Seq2[sandbox.Object, error] {
	return func(yield func(sandbox.Object, error) bool) {
		atts, err := d.Client.ListDiskAttachments(ctx)
		if err != nil {
			yield(sandbox.Object{}, err)
			return
		}
		for _, a := range atts {
			id, err := d.boxIDFromSandboxName(a.DiskName)
			if err != nil {
				continue
			}
			o := sandbox.Object{Kind: sandbox.KindAttachment, Box: sandbox.Key(id), Volume: sandbox.NewVolume(d.Site, a.DiskName), Node: a.NodeName, NodePresent: a.NodePresent, NodeSeen: a.LeaseRenewedAt}
			if !yield(o, nil) {
				return
			}
		}
	}
}

// volumeHolder reads the node that a provider attachment pins spec.Existing to. It does not confirm the volume.
func (d *Driver) volumeHolder(ctx context.Context, spec sandbox.VolumeSpec) (sandbox.Ensured, error) {
	ref, err := d.volumeRef(spec.Existing)
	if err != nil {
		return sandbox.Ensured{}, err
	}
	node, err := d.Client.DiskAttachmentNode(ctx, ref)
	return sandbox.Ensured{Volume: spec.Existing, Node: node}, err
}
