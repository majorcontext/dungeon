package kube

import (
	"context"
	"errors"
	"fmt"

	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/sandbox"
)

func (d *Driver) exportVolume(ctx context.Context, spec sandbox.VolumeSpec) (sandbox.Ensured, error) {
	ref, err := d.volumeRef(spec.Existing)
	if err != nil {
		return sandbox.Ensured{}, err
	}
	m, err := d.Client.ExportDisk(ctx, ref)
	if err != nil {
		return sandbox.Ensured{}, moveErr(ref, err)
	}
	return sandbox.Ensured{Volume: spec.Existing, Handle: m.Handle, Zones: m.Zones}, nil
}

func (d *Driver) importVolume(ctx context.Context, spec sandbox.VolumeSpec, handle string) (sandbox.Ensured, error) {
	ref, err := d.volumeRef(spec.Existing)
	if err != nil {
		return sandbox.Ensured{}, err
	}
	m, err := d.Client.ImportDisk(ctx, ref, handle, spec.StorageClass, spec.Fence)
	if err != nil {
		return sandbox.Ensured{}, moveErr(ref, err)
	}
	return sandbox.Ensured{Volume: spec.Existing, Bound: m.Bound, Handle: m.Handle, Zones: m.Zones}, nil
}

func moveErr(ref string, err error) error {
	switch {
	case errors.Is(err, cluster.ErrNotFound):
		return fmt.Errorf("%w: %s: %w", sandbox.ErrVolumeMissing, ref, err)
	case errors.Is(err, cluster.ErrExistingMismatch):
		return fmt.Errorf("%w: %w", sandbox.ErrExistingMismatch, err)
	case errors.Is(err, cluster.ErrDiskAttached):
		return fmt.Errorf("%w: %w", sandbox.ErrInUse, err)
	case errors.Is(err, cluster.ErrComputeNotConfigured):
		return fmt.Errorf("%w: %w", errors.ErrUnsupported, err)
	}
	return err
}
