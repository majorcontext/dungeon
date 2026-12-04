package kube

import (
	"context"
	"fmt"

	"github.com/majorcontext/dungeon/sandbox"
)

// checkAttach refuses a volume that a pod of another box or task holds: ErrHolderGoing
// when every such pod is terminating, ErrInUse when any is live. Pods of this box
// are the earlier sandbox that Create replaces.
func (d *Driver) checkAttach(ctx context.Context, b sandbox.Key, disk string) error {
	users, err := d.Client.DiskUsers(ctx, disk)
	if err != nil {
		return err
	}
	var going string
	for _, u := range users {
		switch {
		case u.BoxID == string(b):
		case !u.Terminating:
			return fmt.Errorf("%w: %s is mounted by pod %s", sandbox.ErrInUse, disk, u.Pod)
		default:
			going = u.Pod
		}
	}
	if going != "" {
		return fmt.Errorf("%w: %s is mounted by terminating pod %s", sandbox.ErrHolderGoing, disk, going)
	}
	return nil
}
