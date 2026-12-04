package cluster

import (
	"errors"
	"fmt"
)

var (
	// ErrNameTaken means a live resource already uses the sandbox resource name.
	ErrNameTaken = errors.New("sandbox: name already taken")

	// ErrNotFound means the named sandbox does not exist.
	ErrNotFound = errors.New("sandbox: not found")

	// ErrNotDigest means an image reference is not pinned to a digest. A floating tag
	// can change under a running box.
	ErrNotDigest = errors.New("sandbox: image is not digest-pinned")

	// ErrDiskTooSmall means EnsureDisk asked for more than an existing PVC holds.
	// EnsureDisk never resizes a disk in place.
	ErrDiskTooSmall = errors.New("sandbox: existing disk is smaller than requested")

	ErrDiskNotReady = errors.New("sandbox: disk did not become ready before the wait timed out")

	ErrSnapshotNotReady = errors.New("sandbox: snapshot did not become ready before the wait timed out")

	// ErrExistingMismatch means an object already holds a name a cold-tier
	// operation would create, with a different immutable spec.
	ErrExistingMismatch = errors.New("sandbox: existing object does not match the requested spec")
)

func nameTakenError(name string) error {
	return fmt.Errorf("%w: %q", ErrNameTaken, name)
}

func notFoundError(name string) error {
	return fmt.Errorf("%w: %q", ErrNotFound, name)
}

func notDigestError(image string) error {
	return fmt.Errorf("%w: %q", ErrNotDigest, image)
}

func diskTooSmallError(name string, wantGiB, haveGiB int64) error {
	return fmt.Errorf("%w: %q wants %dGi, existing disk is %dGi", ErrDiskTooSmall, name, wantGiB, haveGiB)
}
