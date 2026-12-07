// Package egressmem is an in-memory kube.EgressProvider.
package egressmem

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/majorcontext/dungeon/kube"
	"github.com/majorcontext/dungeon/kube/cluster"
	"github.com/majorcontext/dungeon/sandbox"
)

// Provider keeps one companion per box in memory. A companion is ready as soon as it exists.
type Provider struct {
	mu   sync.Mutex
	subs map[string]*companion
	next int
}

type companion struct {
	fence sandbox.Fence
	addr  string
	mode  string
}

var _ kube.EgressProvider = (*Provider)(nil)

// New returns a Provider with no companion.
func New() *Provider { return &Provider{subs: map[string]*companion{}} }

func (p *Provider) EnsureGatekeeperTemplate(_ context.Context, boxID string, tmpl sandbox.CompanionTemplate, _ map[string]string, f sandbox.Fence) (string, error) {
	return p.ensure(boxID, restrictedMode(tmpl), f)
}

func restrictedMode(t sandbox.CompanionTemplate) string {
	if t.Restricted() {
		return string(t)
	}
	return ""
}

// EnsureGatekeeper creates the companion of boxID, or raises the claim of an existing one to f.
func (p *Provider) EnsureGatekeeper(_ context.Context, boxID string, _ map[string]string, f sandbox.Fence) (string, error) {
	return p.ensure(boxID, "", f)
}

// ensure replaces a companion of the other mode with a new one.
func (p *Provider) ensure(boxID string, mode string, f sandbox.Fence) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	cur := p.subs[boxID]
	if cur != nil && cur.mode != mode {
		if !sandbox.Acts(cur.fence, f, sandbox.ForDelete) {
			return "", fmt.Errorf("%w: companion of %s belongs to a later or unprovable holder", sandbox.ErrFenced, boxID)
		}
		cur = nil
	}
	if cur == nil {
		p.next++
		cur = &companion{fence: f, addr: fmt.Sprintf("10.96.0.%d", p.next), mode: mode}
		p.subs[boxID] = cur
		return cur.addr, nil
	}
	if f.Token == "" {
		return cur.addr, nil
	}
	if !sandbox.Acts(cur.fence, f, sandbox.ForDelete) {
		return "", fmt.Errorf("%w: companion of %s belongs to a later or unprovable holder", sandbox.ErrFenced, boxID)
	}
	if cur.fence.Token == "" || cur.fence.Epoch < f.Epoch {
		cur.fence = f
	}
	return cur.addr, nil
}

// GatekeeperReady reports whether the companion of boxID exists in the mode of tmpl.
func (p *Provider) GatekeeperReady(_ context.Context, boxID string, tmpl sandbox.CompanionTemplate) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	cur := p.subs[boxID]
	return cur != nil && cur.mode == restrictedMode(tmpl), nil
}

// DeleteGatekeeper removes the companion of boxID when f may act on it.
func (p *Provider) DeleteGatekeeper(_ context.Context, boxID string, f sandbox.Fence) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	cur := p.subs[boxID]
	if cur == nil {
		return nil
	}
	if !sandbox.Acts(cur.fence, f, sandbox.ForDelete) {
		return fmt.Errorf("%w: companion of %s belongs to a later or unprovable holder", sandbox.ErrFenced, boxID)
	}
	delete(p.subs, boxID)
	return nil
}

// ListGatekeeperClaims lists the companions with their fences, sorted by box ID.
func (p *Provider) ListGatekeeperClaims(context.Context) ([]cluster.GatekeeperClaim, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]cluster.GatekeeperClaim, 0, len(p.subs))
	for id, c := range p.subs {
		out = append(out, cluster.GatekeeperClaim{BoxID: id, Fence: c.fence})
	}
	slices.SortFunc(out, func(a, b cluster.GatekeeperClaim) int { return strings.Compare(a.BoxID, b.BoxID) })
	return out, nil
}
