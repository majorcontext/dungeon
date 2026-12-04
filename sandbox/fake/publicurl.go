package fake

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"

	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/keyid"
)

func (d *Driver) PublicURL(_ context.Context, b sandbox.Key, port int) (*url.URL, error) {
	if port <= 0 || port > 65535 || slices.Contains(d.ReservedPorts, port) {
		return nil, fmt.Errorf("fake: port %d has no public URL", port)
	}
	return &url.URL{Scheme: "https", Host: string(b) + "-" + strconv.Itoa(port) + ".fake.invalid"}, nil
}

func (d *Driver) PublicURLTemplate(_ context.Context, b sandbox.Key, placeholder string) (string, error) {
	if placeholder == "" {
		return "", errors.New("fake: empty placeholder")
	}
	return "https://" + string(b) + "-" + placeholder + ".fake.invalid", nil
}

func (d *Driver) BoxFromLabel(label string) (sandbox.Key, error) {
	if !keyid.Valid(d.Naming.KeyPrefix, label) {
		return "", fmt.Errorf("%w: %q", sandbox.ErrUnknownLabel, label)
	}
	return sandbox.Key(label), nil
}
