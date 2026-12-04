package sandbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
)

// BoxVolumes lists the volumes of one box and deletes a volume by value. A
// caller that deletes the volume of a box reclaims its siblings through it.
type BoxVolumes interface {
	// BoxVolumes lists the volumes of box: each replica volume that an anchor
	// owns (Object.Adopted) and, when cold is set, each restore volume
	// (Object.Source set). It may list the box volume itself.
	BoxVolumes(ctx context.Context, box Key, cold bool) ([]Object, error)
	DeleteVolume(ctx context.Context, v Volume, f Fence) error
}

// DeleteSiblings deletes the volumes of box other than own under f. A replica
// volume that fails to delete fails the call; a restore volume that fails or is
// held is logged and left to the reapers.
func DeleteSiblings(ctx context.Context, d BoxVolumes, box Key, own Volume, f Fence, cold bool) error {
	objs, err := d.BoxVolumes(ctx, box, cold)
	if err != nil {
		return fmt.Errorf("list the volumes of %s: %w", box, err)
	}
	var errs []error
	for _, o := range objs {
		if o.Volume == own {
			continue
		}
		err := d.DeleteVolume(ctx, o.Volume, f)
		switch {
		case err == nil:
		case !o.Source.IsZero() && !o.Adopted:
			if !errors.Is(err, ErrInUse) {
				slog.Default().WarnContext(ctx, "delete restore volume", "box_id", box, "volume", o.Volume.Ref(), "error", err.Error())
			}
		default:
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// DeleteBoxVolumes deletes own, then the other volumes of box. A node that still holds own (ErrInUse) leaves it to the reaper and does not stop the sibling delete.
func DeleteBoxVolumes(ctx context.Context, d BoxVolumes, box Key, own Volume, f Fence, cold bool) error {
	ownErr := d.DeleteVolume(ctx, own, f)
	if ownErr != nil && !errors.Is(ownErr, ErrInUse) {
		return ownErr
	}
	return errors.Join(ownErr, DeleteSiblings(ctx, d, box, own, f, cold))
}
