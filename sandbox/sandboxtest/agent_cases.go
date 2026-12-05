package sandboxtest

import (
	"context"
	"errors"
	"testing"

	"github.com/majorcontext/dungeon/sandbox"
)

var (
	ErrAgentRefused     = errors.New("sandboxtest: agent refused")
	ErrAgentPinMismatch = errors.New("sandboxtest: agent key does not match the pin")
)

// AgentAccess is what a caller presents to the agent of a sandbox.
type AgentAccess struct {
	Box   sandbox.Key
	Epoch uint64
	Pin   [32]byte
	Token sandbox.Secret
}

// AgentCaller is the pinned client of the control plane over Driver.Dial. It
// maps a refusal to ErrAgentRefused and a foreign server key to
// ErrAgentPinMismatch.
type AgentCaller interface {
	// Health sends GET /health, which needs no token.
	Health(ctx context.Context, a AgentAccess) (harnessUp bool, err error)
	// Authorized sends an authenticated request that changes nothing.
	Authorized(ctx context.Context, a AgentAccess) error
	// Material derives the agent identity of seed byte b.
	Material(b byte) (AgentMaterial, error)
}

// AgentMaterial is the pin and token of one agent identity, and the boot file that names it.
type AgentMaterial struct {
	Pin   [32]byte
	Token sandbox.Secret
	// Boot encodes the boot file of a sandbox that serves this agent for bootBox at epoch.
	Boot func(bootBox sandbox.Key, epoch uint64) (sandbox.Secret, error)
}

func agentMaterial(t *testing.T, s Subject, b byte) AgentMaterial {
	t.Helper()
	m, err := s.Agent.Material(b)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func hasAgent(s Subject) bool { return s.Agent != nil }

// agentSandbox creates a sandbox whose boot file names bootBox and carries m.
func agentSandbox(t *testing.T, s Subject, b, bootBox sandbox.Key, epoch uint64, m AgentMaterial) {
	t.Helper()
	boot, err := m.Boot(bootBox, epoch)
	if err != nil {
		t.Fatal(err)
	}
	sp := spec(b, fence(epoch, "a"), sandbox.Volume{})
	sp.Boot = boot
	if _, err := s.Driver.Create(t.Context(), sp); err != nil {
		t.Fatalf("Create: %v", err)
	}
}

var agentCases = []testCase{
	{name: "Agent answers health with no token while the harness is down", needs: hasAgent, run: func(t *testing.T, s Subject) {
		m := agentMaterial(t, s, 1)
		agentSandbox(t, s, s.box1(), s.box1(), 5, m)
		up, err := s.Agent.Health(t.Context(), AgentAccess{Box: s.box1(), Epoch: 5, Pin: m.Pin})
		if err != nil || up {
			t.Fatalf("Health = %v, %v; want the agent up and the harness down", up, err)
		}
	}},
	{name: "Agent refuses a missing or foreign token, another box ID and an older epoch", needs: hasAgent, run: func(t *testing.T, s Subject) {
		m, other := agentMaterial(t, s, 1), agentMaterial(t, s, 2)
		agentSandbox(t, s, s.box1(), s.box1(), 5, m)
		agentSandbox(t, s, s.box2(), s.box1(), 5, m)
		for _, tc := range []struct {
			name    string
			access  AgentAccess
			refused bool
		}{
			{"right token and equal epoch", AgentAccess{Box: s.box1(), Epoch: 5, Pin: m.Pin, Token: m.Token}, false},
			{"right token and newer epoch", AgentAccess{Box: s.box1(), Epoch: 6, Pin: m.Pin, Token: m.Token}, false},
			{"older epoch", AgentAccess{Box: s.box1(), Epoch: 4, Pin: m.Pin, Token: m.Token}, true},
			{"a sandbox that names another box", AgentAccess{Box: s.box2(), Epoch: 5, Pin: m.Pin, Token: m.Token}, true},
			{"another box's token", AgentAccess{Box: s.box1(), Epoch: 5, Pin: m.Pin, Token: other.Token}, true},
			{"no token", AgentAccess{Box: s.box1(), Epoch: 5, Pin: m.Pin}, true},
		} {
			err := s.Agent.Authorized(t.Context(), tc.access)
			if refused := errors.Is(err, ErrAgentRefused); refused != tc.refused || (!tc.refused && err != nil) {
				t.Errorf("%s: err = %v, want refused = %v", tc.name, err, tc.refused)
			}
		}
	}},
	{name: "Agent caller refuses a server key that does not match the pin", needs: hasAgent, run: func(t *testing.T, s Subject) {
		m, other := agentMaterial(t, s, 1), agentMaterial(t, s, 2)
		agentSandbox(t, s, s.box1(), s.box1(), 5, m)
		_, err := s.Agent.Health(t.Context(), AgentAccess{Box: s.box1(), Epoch: 5, Pin: other.Pin})
		wantErr(t, "Health with a foreign pin", err, ErrAgentPinMismatch)
	}},
}
