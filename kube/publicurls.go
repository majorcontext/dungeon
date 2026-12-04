package kube

import (
	"context"
	"errors"
	"net/url"

	"github.com/majorcontext/dungeon/sandbox"
)

// PublicURLs reads the public URLs of one site through its driver. A driver
// without Caps().PublicURL answers errors.ErrUnsupported.
type PublicURLs struct{ Driver sandbox.Driver }

func (p PublicURLs) PublicURL(ctx context.Context, b sandbox.Key, port int) (*url.URL, error) {
	pub := p.Driver.Caps().PublicURL
	if pub == nil {
		return nil, errors.ErrUnsupported
	}
	return pub.PublicURL(ctx, b, port)
}

func (p PublicURLs) PublicURLTemplate(ctx context.Context, b sandbox.Key, placeholder string) (string, error) {
	pub := p.Driver.Caps().PublicURL
	if pub == nil {
		return "", errors.ErrUnsupported
	}
	return pub.PublicURLTemplate(ctx, b, placeholder)
}

// BoxLabels reverses a host label through the drivers of the sites in Order
// and takes the first answer that is not an error.
type BoxLabels struct {
	Drivers map[string]sandbox.Driver
	Order   []string
}

func (l BoxLabels) BoxFromLabel(label string) (sandbox.Key, error) {
	err := errors.ErrUnsupported
	for _, site := range l.Order {
		pub := l.Drivers[site].Caps().PublicURL
		if pub == nil {
			continue
		}
		b, e := pub.BoxFromLabel(label)
		if e == nil {
			return b, nil
		}
		err = e
	}
	return "", err
}
