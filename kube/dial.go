package kube

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"time"

	oteltrace "go.opentelemetry.io/otel/trace"

	"github.com/majorcontext/dungeon/sandbox"
)

const defaultDialTimeout = 5 * time.Second

// PodAddresser resolves the primary pod IP of a sandbox in one region.
type PodAddresser interface {
	PodIP(ctx context.Context, name string) (string, error)
	Naming() sandbox.Naming
}

// Dialer connects to a port of a box pod through the client of the region of
// the box. Its Dial has the signature of sandbox.Driver.Dial.
type Dialer struct {
	Regions  map[string]PodAddresser
	RegionOf func(ctx context.Context, boxID string) (string, error)
	// Timeout bounds the TCP connect. Zero selects five seconds.
	Timeout time.Duration
}

// Dial connects to port of the pod of box. Timeout bounds the whole call,
// because http.Transport detaches a dial from its request.
// Every failure wraps sandbox.ErrUnreachable.
func (d *Dialer) Dial(ctx context.Context, box sandbox.Key, port int) (net.Conn, error) {
	timeout := d.Timeout
	if timeout <= 0 {
		timeout = defaultDialTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	// Keeps the lookups out of the HTTP trace of the request.
	lookupCtx, stop := lookupContext(ctx)
	defer stop()
	region, err := d.RegionOf(lookupCtx, string(box))
	if err != nil {
		return nil, fmt.Errorf("%w: region of %s: %w", sandbox.ErrUnreachable, box, err)
	}
	client, ok := d.Regions[region]
	if !ok {
		return nil, fmt.Errorf("%w: no sandbox client for region %q", sandbox.ErrUnreachable, region)
	}
	name, err := client.Naming().SandboxName(box)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", sandbox.ErrUnreachable, err)
	}
	host, err := client.PodIP(lookupCtx, name)
	if err != nil {
		return nil, fmt.Errorf("%w: address of %s: %w", sandbox.ErrUnreachable, box, err)
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", sandbox.ErrUnreachable, err)
	}
	return conn, nil
}

// lookupContext ends with ctx and keeps its trace span and no other value.
func lookupContext(ctx context.Context) (context.Context, func()) {
	base, cancel := context.WithCancel(oteltrace.ContextWithSpan(context.Background(), oteltrace.SpanFromContext(ctx)))
	stop := context.AfterFunc(ctx, cancel)
	return base, func() { stop(); cancel() }
}
