package sandbox

import (
	"errors"
	"fmt"
)

// Unsupported operations return errors.ErrUnsupported.
var (
	ErrSuperseded        = errors.New("sandbox: owned by a later or unprovable holder")
	ErrFenced            = errors.New("sandbox: object changed or belongs to a later holder")
	ErrInUse             = errors.New("sandbox: volume is attached")
	ErrVolumeMissing     = errors.New("sandbox: volume is missing")
	ErrVolumeTerminating = errors.New("sandbox: volume is terminating")
	ErrSnapshotNotReady  = errors.New("sandbox: snapshot is missing or not ready")
	ErrNotRelocatable    = errors.New("sandbox: volume is not a never-attached restore that another zone can take")
	ErrNoZone            = fmt.Errorf("%w: no zone has room", ErrNotRelocatable)
	ErrExistingMismatch  = errors.New("sandbox: existing volume does not match the restore source")
	ErrUnreachable       = errors.New("sandbox: unreachable")
	ErrUnknownLabel      = errors.New("sandbox: host label is not a box label")
	// ErrRestrictedUnavailable means a restricted companion mode was asked for where the driver cannot run it.
	ErrRestrictedUnavailable = errors.New("sandbox: this driver cannot run the restricted companion mode")
	// ErrAdoptionBound means the adoption claim of the box may be bound, so the caller must not create a cold sandbox; ErrAdoptionOwn means this attempt holds it.
	ErrAdoptionBound = errors.New("sandbox: adoption claim already bound or unverifiable")
	ErrAdoptionOwn   = fmt.Errorf("%w: the claim is held by this attempt", ErrAdoptionBound)
	ErrHolderGoing   = fmt.Errorf("%w: every holder is ending", ErrInUse)
)
