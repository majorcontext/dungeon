package kube

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"

	"github.com/majorcontext/dungeon/sandbox"
)

type driverPublicURL struct{ d *Driver }

func (p driverPublicURL) PublicURL(_ context.Context, b sandbox.Key, port int) (*url.URL, error) {
	if port <= 0 || port > 65535 || slices.Contains(p.d.ReservedPorts, port) {
		return nil, fmt.Errorf("kube: port %d has no public URL", port)
	}
	name, err := p.d.name(b)
	if err != nil {
		return nil, err
	}
	return url.Parse(p.d.PublicScheme.URL(name, port))
}

func (p driverPublicURL) PublicURLTemplate(_ context.Context, b sandbox.Key, placeholder string) (string, error) {
	name, err := p.d.name(b)
	if err != nil {
		return "", err
	}
	t, ok := p.d.PublicScheme.(interface {
		ValidURLTemplate(sandboxName, placeholder string) (string, error)
	})
	if !ok {
		return "", errors.ErrUnsupported
	}
	return t.ValidURLTemplate(name, placeholder)
}

func (p driverPublicURL) BoxFromLabel(label string) (sandbox.Key, error) {
	id, err := p.d.boxIDFromSandboxName(label)
	if err != nil {
		return "", fmt.Errorf("%w: %w", sandbox.ErrUnknownLabel, err)
	}
	return sandbox.Key(id), nil
}
